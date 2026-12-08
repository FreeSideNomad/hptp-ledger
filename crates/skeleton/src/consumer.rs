//! The bare consumer: reads `events` (contract 2), applies contract 1's table to each event,
//! and repairs a diverged account with contract 3's read.
use crate::Error;
use crate::chain::{AccountChain, Decision};
use jiff::civil::Date;
use rdkafka::ClientConfig;
use rdkafka::consumer::{Consumer as _, StreamConsumer};
use rdkafka::message::Message;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tokio_postgres::Client;
use transaction_rules::AccountType;

/// Reads of a repair, at most (contract 3).
const REPAIR_READS: u32 = 10;
const REPAIR_PAUSE: Duration = Duration::from_millis(100);
/// How often a failed account's repair is tried again.
const RETRY_FAILED: Duration = Duration::from_secs(60);

/// What handling one event did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Applied,
    Duplicate,
    /// The account diverged and was replaced from the ledger after `reads` reads.
    Repaired {
        reads: u32,
    },
    /// The ledger has no such account: the consumer dropped it.
    Dropped,
    /// The repair did not bring the account back in line after `reads` reads (0: not tried,
    /// because the account's last failed repair was less than a minute ago); it stays failed.
    Failed {
        reads: u32,
    },
}

/// What the consumer holds for one account.
#[derive(Debug, Clone, Default)]
pub struct Account {
    pub chain: AccountChain,
    /// When a repair last failed: none of the account's events are applied until a repair
    /// succeeds, and a repair is tried at most once a minute.
    pub failed: Option<Instant>,
}

pub struct Consumer {
    product: AccountType,
    /// The ledger, as the read-only repair role.
    ledger: Client,
    kafka: StreamConsumer,
    pub accounts: HashMap<i64, Account>,
    pub applied: u64,
    pub duplicates: u64,
    pub repairs: u64,
}

impl Consumer {
    /// A consumer of `events` on `brokers`, from the earliest offset, in a group of its own,
    /// repairing with `repair_url` (the read-only role). Every account has `product`.
    pub async fn new(product: AccountType, repair_url: &str, brokers: &str) -> Result<Self, Error> {
        let ledger = ledger::db::connect(repair_url).await?;
        let kafka: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", uuid::Uuid::now_v7().to_string())
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "false")
            .create()?;
        kafka.subscribe(&["events"])?;
        Ok(Consumer {
            product,
            ledger,
            kafka,
            accounts: HashMap::new(),
            applied: 0,
            duplicates: 0,
            repairs: 0,
        })
    }

    /// The version last applied for `account`, if the consumer holds it.
    pub fn last(&self, account: i64) -> Option<i64> {
        self.accounts.get(&account).map(|a| a.chain.last)
    }

    pub fn is_failed(&self, account: i64) -> bool {
        self.accounts
            .get(&account)
            .is_some_and(|a| a.failed.is_some())
    }

    /// Handle one message: `key` the account id, `value` the event's bytes.
    pub async fn handle(&mut self, key: &str, value: &[u8]) -> Result<Outcome, Error> {
        let account: i64 = key.parse()?;
        let event: serde_json::Value = serde_json::from_slice(value)?;
        let version = event["version"]
            .as_i64()
            .ok_or_else(|| Error(format!("event of account {account} without a version")))?;
        let prev_hash = event["prev_hash"].as_str();
        let hash = ledger::events::hash(value);
        let state = self.accounts.entry(account).or_default();
        if let Some(at) = state.failed {
            if at.elapsed() < RETRY_FAILED {
                return Ok(Outcome::Failed { reads: 0 });
            }
            return self.repair(account, version, prev_hash, &hash).await;
        }
        match state.chain.decide(version, prev_hash, &hash) {
            Decision::Apply => {
                state.chain.apply(version, &hash);
                self.applied += 1;
                Ok(Outcome::Applied)
            }
            Decision::Duplicate => {
                self.duplicates += 1;
                Ok(Outcome::Duplicate)
            }
            Decision::DuplicateLearnHash => {
                state.chain.learn(version, &hash);
                self.duplicates += 1;
                Ok(Outcome::Duplicate)
            }
            Decision::Diverged => self.repair(account, version, prev_hash, &hash).await,
        }
    }

    /// Contract 3's resume: replace the account from the ledger's read, then put the trigger
    /// through the table again. A snapshot older than the trigger is read again, up to
    /// `REPAIR_READS` times, `REPAIR_PAUSE` apart.
    async fn repair(
        &mut self,
        account: i64,
        version: i64,
        prev_hash: Option<&str>,
        hash: &str,
    ) -> Result<Outcome, Error> {
        for reads in 1..=REPAIR_READS {
            // the skeleton keeps no postings, so it asks for none
            let snapshot =
                ledger::repair::read_account(&mut self.ledger, &self.product, account, Date::MAX)
                    .await?;
            let Some(s) = snapshot else {
                tracing::warn!(account, "the ledger has no such account: dropped");
                self.accounts.remove(&account);
                return Ok(Outcome::Dropped);
            };
            let state = self.accounts.entry(account).or_default();
            state.chain = AccountChain::from_snapshot(s.version, s.last_hash);
            if s.version < version - 1 {
                if reads < REPAIR_READS {
                    tokio::time::sleep(REPAIR_PAUSE).await;
                }
                continue;
            }
            match state.chain.decide(version, prev_hash, hash) {
                Decision::Apply => {
                    state.chain.apply(version, hash);
                    self.applied += 1;
                }
                Decision::DuplicateLearnHash => state.chain.learn(version, hash),
                Decision::Duplicate => {}
                Decision::Diverged => {
                    tracing::error!(account, version, "still diverged after a repair");
                    state.failed = Some(Instant::now());
                    return Ok(Outcome::Failed { reads });
                }
            }
            state.failed = None;
            self.repairs += 1;
            return Ok(Outcome::Repaired { reads });
        }
        tracing::error!(account, version, "the ledger never reached the event");
        self.accounts.entry(account).or_default().failed = Some(Instant::now());
        Ok(Outcome::Failed {
            reads: REPAIR_READS,
        })
    }

    /// Read `events` and handle each message until `until` holds.
    pub async fn run(&mut self, until: impl Fn(&Consumer) -> bool) -> Result<(), Error> {
        while !until(self) {
            let m = match tokio::time::timeout(Duration::from_millis(200), self.kafka.recv()).await
            {
                Err(_) => continue,
                Ok(Ok(m)) => m,
                // Kafka Connect creates the topic with the first event
                Ok(Err(rdkafka::error::KafkaError::MessageConsumption(
                    rdkafka::types::RDKafkaErrorCode::UnknownTopicOrPartition,
                ))) => continue,
                Ok(Err(e)) => return Err(e.into()),
            };
            let key = String::from_utf8_lossy(m.key().unwrap_or_default()).into_owned();
            let value = m.payload().unwrap_or_default().to_vec();
            drop(m);
            self.handle(&key, &value).await?;
        }
        Ok(())
    }
}
