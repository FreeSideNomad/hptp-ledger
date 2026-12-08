//! The bare consumer: reads `events` (contract 2), decides on each event with the completeness
//! library (contract 4), and repairs a diverged account with contract 3's read.
use crate::Error;
use completeness::{
    AccountProgress, Decision, Diverged, Event, REPAIR_PAUSE, REPAIR_READS, Resume, Tracker, Why,
    resume,
};
use jiff::Timestamp;
use jiff::civil::Date;
use rdkafka::ClientConfig;
use rdkafka::consumer::{Consumer as _, StreamConsumer};
use rdkafka::message::Message;
use std::time::{Duration, Instant};
use tokio_postgres::Client;
use transaction_rules::AccountType;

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
    /// because the account's last failed repair is not due yet); it stays diverged.
    Failed {
        reads: u32,
    },
}

pub struct Consumer {
    product: AccountType,
    /// The ledger, as the read-only repair role.
    ledger: Client,
    kafka: StreamConsumer,
    /// The progress of every account held.
    pub tracker: Tracker,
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
            tracker: Tracker::default(),
            applied: 0,
            duplicates: 0,
            repairs: 0,
        })
    }

    /// The version last applied for `account`, if the consumer holds it.
    pub fn last(&self, account: i64) -> Option<i64> {
        self.tracker.get(account).map(|p| p.last)
    }

    /// Whether `account` is diverged.
    pub fn is_failed(&self, account: i64) -> bool {
        self.tracker
            .get(account)
            .is_some_and(|p| p.diverged.is_some())
    }

    fn held(&self, account: i64) -> AccountProgress {
        self.tracker
            .get(account)
            .cloned()
            .unwrap_or_else(|| AccountProgress::new(account))
    }

    /// Handle one message: `key` the account id, `value` the event's bytes, `seen` the
    /// message's Kafka timestamp, `now` the time a failed repair is marked with.
    pub async fn handle(
        &mut self,
        key: &str,
        value: &[u8],
        seen: Timestamp,
        now: Timestamp,
    ) -> Result<Outcome, Error> {
        let account: i64 = key.parse()?;
        let mut p = self.held(account);
        let e = match Event::parse(value) {
            Ok(e) if e.account_id == account => e,
            other => {
                tracing::error!(
                    account,
                    ?other,
                    "an event the consumer cannot read: repairing"
                );
                let wanted = p.diverged.map_or(p.last, |d| d.wanted);
                p.diverged = Some(Diverged::due_now(wanted));
                self.tracker.upsert(p);
                return self.repair(account, None, seen, now).await;
            }
        };
        match p.decide(&e) {
            Decision::Diverged(Why::StillDiverged) => {
                p.saw(e.version);
                let due = p.diverged.is_some_and(|d| d.due(now));
                self.tracker.upsert(p);
                if due {
                    return self.repair(account, Some(&e), seen, now).await;
                }
                Ok(Outcome::Failed { reads: 0 })
            }
            Decision::Apply => {
                p.apply(&e, seen);
                self.tracker.upsert(p);
                self.applied += 1;
                Ok(Outcome::Applied)
            }
            Decision::Duplicate => {
                p.touch(e.version, seen);
                self.tracker.upsert(p);
                self.duplicates += 1;
                Ok(Outcome::Duplicate)
            }
            Decision::DuplicateLearnHash => {
                p.learn(&e, seen);
                self.tracker.upsert(p);
                self.duplicates += 1;
                Ok(Outcome::Duplicate)
            }
            Decision::Diverged(why) => {
                tracing::warn!(account, version = e.version, ?why, "diverged: repairing");
                self.repair(account, Some(&e), seen, now).await
            }
        }
    }

    /// Contract 3's resume through `completeness::resume`: read the account, up to
    /// `REPAIR_READS` times `REPAIR_PAUSE` apart while the ledger lags, and act on the
    /// trigger's decision.
    async fn repair(
        &mut self,
        account: i64,
        trigger: Option<&Event>,
        seen: Timestamp,
        now: Timestamp,
    ) -> Result<Outcome, Error> {
        let held = self.held(account);
        for reads in 1..=REPAIR_READS {
            // the skeleton keeps no postings, so it asks for none
            let snapshot =
                ledger::repair::read_account(&mut self.ledger, &self.product, account, Date::MAX)
                    .await?;
            match resume(snapshot.as_ref(), &held, trigger, seen) {
                Resume::Gone => {
                    tracing::error!(account, "the ledger has no such account: dropped");
                    self.tracker.remove(account);
                    return Ok(Outcome::Dropped);
                }
                Resume::Lagging => {
                    if reads < REPAIR_READS {
                        tokio::time::sleep(REPAIR_PAUSE).await;
                    }
                }
                Resume::Resumed {
                    mut progress,
                    decision,
                    identity_changed,
                } => {
                    if identity_changed {
                        tracing::error!(account, "the id names another account now");
                    }
                    match (decision, trigger) {
                        (Some(Decision::Apply), Some(t)) => {
                            progress.apply(t, seen);
                            self.applied += 1;
                        }
                        (Some(Decision::DuplicateLearnHash), Some(t)) => progress.learn(t, seen),
                        (Some(Decision::Diverged(why)), Some(t)) => {
                            tracing::error!(account, version = t.version, ?why, "still diverged");
                            progress.fail_repair(now, t.version);
                            self.tracker.upsert(progress);
                            return Ok(Outcome::Failed { reads });
                        }
                        _ => {}
                    }
                    self.tracker.upsert(progress);
                    self.repairs += 1;
                    return Ok(Outcome::Repaired { reads });
                }
            }
        }
        let mut p = held;
        let wanted = trigger.map_or(p.last, |t| t.version);
        tracing::error!(
            account,
            wanted,
            "the ledger never reached the version wanted"
        );
        p.fail_repair(now, wanted);
        self.tracker.upsert(p);
        Ok(Outcome::Failed {
            reads: REPAIR_READS,
        })
    }

    /// Repair, with no trigger, every diverged account whose repair is due at `now`.
    pub async fn retry_due(&mut self, now: Timestamp) -> Result<Vec<(i64, Outcome)>, Error> {
        let mut done = Vec::new();
        for account in self.tracker.retry_due(now) {
            done.push((account, self.repair(account, None, now, now).await?));
        }
        Ok(done)
    }

    /// Read `events` and handle each message until `until` holds, retrying due repairs at
    /// most once a second between messages.
    pub async fn run(&mut self, until: impl Fn(&Consumer) -> bool) -> Result<(), Error> {
        let mut retried = Instant::now();
        while !until(self) {
            if retried.elapsed() >= Duration::from_secs(1) {
                self.retry_due(Timestamp::now()).await?;
                retried = Instant::now();
            }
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
            let now = Timestamp::now();
            let seen = m
                .timestamp()
                .to_millis()
                .and_then(|ms| Timestamp::from_millisecond(ms).ok())
                .unwrap_or(now);
            drop(m);
            self.handle(&key, &value, seen, now).await?;
        }
        Ok(())
    }
}
