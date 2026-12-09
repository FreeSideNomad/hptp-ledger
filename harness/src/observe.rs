//! The harness's own consumer of `events` (spec, "observe"): the chain check (V1), the run's
//! event record bucketed by booking day, the outcome events and closed days the barrier waits
//! on, and each outcome's broker timestamp.
//!
//! [`Record`] is the pure part, fed message bytes; [`Observer`] reads Kafka into one. It reads
//! every partition of `events` from the beginning, with no consumer group and nothing committed.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use harness_model::Expected;
use jiff::civil::Date;
use rdkafka::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::{Offset, TopicPartitionList};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::verify::{self, Check, Finding};

/// The topic the connector publishes to (contract 2).
pub const TOPIC: &str = "events";

/// One original copy of an event, as V2 reads it.
#[derive(Clone, Debug)]
pub struct Seen {
    pub account: i64,
    pub transit: i32,
    pub version: i64,
    pub booking_date: Date,
    pub event_type: String,
    /// The event as V2 compares it, or why it could not be read.
    pub event: Result<Expected, String>,
    /// The broker's timestamp (`LogAppendTime`), in milliseconds.
    pub timestamp: Option<i64>,
}

#[derive(Deserialize)]
struct Envelope {
    event_type: String,
    account_id: i64,
    transit_id: i32,
    version: i64,
    booking_date: Date,
    prev_hash: Option<String>,
    #[serde(default)]
    txn_id: Option<Uuid>,
    #[serde(default)]
    day: Option<Date>,
}

/// One account's chain as far as it has been read.
struct Track {
    /// The highest version read.
    last: i64,
    /// The hash of `last`'s original bytes.
    last_hash: String,
    /// Recent versions: their original hash and booking day, for comparing copies.
    recent: BTreeMap<i64, (String, Date)>,
}

fn hash(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Is this event type a command's outcome (spec, the barrier): the opening, the posting, or the
/// rejection?
fn is_outcome(event_type: &str) -> bool {
    matches!(
        event_type,
        "account_opened" | "deposited" | "withdrawn" | "transaction_rejected"
    )
}

/// What has been read: the chain state per account and the run's events.
#[derive(Default)]
pub struct Record {
    accounts: HashMap<i64, Track>,
    ids: HashMap<Uuid, i64>,
    days: BTreeMap<Date, Vec<Seen>>,
    outcomes: BTreeMap<Date, BTreeSet<Uuid>>,
    outcome_counts: HashMap<Uuid, u32>,
    closed: BTreeMap<Date, BTreeSet<i64>>,
    published: HashMap<Uuid, i64>,
    findings: Vec<Finding>,
    rewrites: HashSet<(i64, i64)>,
    messages: u64,
}

impl Record {
    pub fn new() -> Record {
        Record::default()
    }

    /// One message's value, with its broker timestamp in milliseconds.
    pub fn ingest(&mut self, bytes: &[u8], timestamp: Option<i64>) {
        self.messages += 1;
        let env: Envelope = match serde_json::from_slice(bytes) {
            Ok(e) => e,
            Err(e) => {
                self.findings.push(Finding::new(
                    Check::V1,
                    format!(
                        "a message that is not an event ({e}): {}",
                        String::from_utf8_lossy(&bytes[..bytes.len().min(200)])
                    ),
                ));
                return;
            }
        };
        let h = hash(bytes);
        let account = env.account_id;
        let finding = |detail: String| {
            Finding::new(Check::V1, detail)
                .account(account)
                .transit(env.transit_id)
                .day(env.booking_date)
        };

        let track = self.accounts.get_mut(&account);
        let last = track.as_ref().map_or(0, |t| t.last);
        if env.version <= last {
            // a copy of a version already read: compare it byte for byte when it is recent
            let t = track.expect("a version at or below last has a track");
            let differs = t
                .recent
                .get(&env.version)
                .is_some_and(|(original, _)| *original != h);
            if differs && !self.rewrites.contains(&(account, env.version)) {
                self.findings.push(finding(format!(
                    "a copy of version {} differs from the original",
                    env.version
                )));
            }
            return;
        }

        if env.version > last + 1 {
            self.findings.push(finding(format!(
                "gap: versions {}..={} missing before version {}",
                last + 1,
                env.version - 1,
                env.version
            )));
        } else {
            let want = track.as_ref().map(|t| t.last_hash.clone());
            if env.prev_hash != want {
                self.findings.push(finding(format!(
                    "version {}: prev_hash {:?}, the previous version's hash is {:?}",
                    env.version, env.prev_hash, want
                )));
            }
        }

        let t = self.accounts.entry(account).or_insert_with(|| Track {
            last: 0,
            last_hash: String::new(),
            recent: BTreeMap::new(),
        });
        t.last = env.version;
        t.last_hash = h.clone();
        t.recent.insert(env.version, (h, env.booking_date));

        let value: serde_json::Value =
            serde_json::from_slice(bytes).expect("parsed as an envelope above");
        if let Some(txn) = env.txn_id.filter(|_| is_outcome(&env.event_type)) {
            self.outcomes
                .entry(env.booking_date)
                .or_default()
                .insert(txn);
            *self.outcome_counts.entry(txn).or_insert(0) += 1;
            if let Some(ts) = timestamp {
                self.published.entry(txn).or_insert(ts);
            }
            if env.event_type == "account_opened" {
                self.ids.insert(txn, account);
            }
        }
        if let Some(day) = env
            .day
            .filter(|_| matches!(env.event_type.as_str(), "day_closed" | "day_end_failed"))
        {
            self.closed.entry(day).or_default().insert(account);
        }
        self.days.entry(env.booking_date).or_default().push(Seen {
            account,
            transit: env.transit_id,
            version: env.version,
            booking_date: env.booking_date,
            event_type: env.event_type,
            event: verify::expected_of(&value),
            timestamp,
        });
    }

    /// The `txn_id`s with an outcome event booked on `day`.
    pub fn outcomes(&self, day: Date) -> BTreeSet<Uuid> {
        self.outcomes.get(&day).cloned().unwrap_or_default()
    }

    /// How many outcome events each `txn_id` has.
    pub fn outcome_counts(&self) -> &HashMap<Uuid, u32> {
        &self.outcome_counts
    }

    /// The accounts with a `day_closed` or `day_end_failed` for `day`.
    pub fn closed(&self, day: Date) -> BTreeSet<i64> {
        self.closed.get(&day).cloned().unwrap_or_default()
    }

    /// The ledger's id of the account opened by `opening_txn`.
    pub fn account_id(&self, opening_txn: Uuid) -> Option<i64> {
        self.ids.get(&opening_txn).copied()
    }

    /// Every account id read, by opening `txn_id`.
    pub fn ids(&self) -> BTreeMap<Uuid, i64> {
        self.ids.iter().map(|(k, v)| (*k, *v)).collect()
    }

    /// The events booked on `day`, removed from the record. Versions booked before the day
    /// before are no longer kept for comparing copies (spec, V1: two simulated days).
    pub fn take_day(&mut self, day: Date) -> Vec<Seen> {
        let keep_from = day.yesterday().unwrap_or(day);
        for t in self.accounts.values_mut() {
            let last = t.last;
            t.recent.retain(|v, (_, d)| *v == last || *d >= keep_from);
        }
        self.days.remove(&day).unwrap_or_default()
    }

    /// The highest version read for `account`.
    pub fn last(&self, account: i64) -> Option<i64> {
        self.accounts.get(&account).map(|t| t.last)
    }

    /// The broker timestamp of `txn_id`'s outcome event.
    pub fn published(&self, txn_id: Uuid) -> Option<i64> {
        self.published.get(&txn_id).copied()
    }

    /// The fault schedule's rewrite: a differing copy of this version is not a finding.
    pub fn allow_rewrite(&mut self, account: i64, version: i64) {
        self.rewrites.insert((account, version));
    }

    pub fn findings(&self) -> &[Finding] {
        &self.findings
    }

    /// Messages read, copies included.
    pub fn messages(&self) -> u64 {
        self.messages
    }
}

/// A [`Record`] fed by a Kafka consumer task.
pub struct Observer {
    record: Arc<Mutex<Record>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Observer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Observer {
    /// Starts reading `events` on `brokers` from the beginning of every partition. The topic
    /// is created by the connector with the first event, so the task waits for it.
    pub async fn start(brokers: &str) -> Result<Observer, String> {
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", format!("harness-observer-{}", Uuid::now_v7()))
            .set("enable.auto.commit", "false")
            .set("enable.partition.eof", "false")
            .create()
            .map_err(|e| format!("observer: {e}"))?;
        let record = Arc::new(Mutex::new(Record::new()));
        let task = tokio::spawn(read(consumer, record.clone()));
        Ok(Observer { record, task })
    }

    /// The record, locked.
    pub fn record(&self) -> MutexGuard<'_, Record> {
        self.record.lock().expect("the observer's record")
    }

    pub fn outcomes(&self, day: Date) -> BTreeSet<Uuid> {
        self.record().outcomes(day)
    }

    pub fn closed(&self, day: Date) -> BTreeSet<i64> {
        self.record().closed(day)
    }

    pub fn account_id(&self, opening_txn: Uuid) -> Option<i64> {
        self.record().account_id(opening_txn)
    }

    pub fn take_day(&self, day: Date) -> Vec<Seen> {
        self.record().take_day(day)
    }

    pub fn findings(&self) -> Vec<Finding> {
        self.record().findings().to_vec()
    }

    pub fn outcome_count(&self, txn_id: Uuid) -> u32 {
        self.record()
            .outcome_counts()
            .get(&txn_id)
            .copied()
            .unwrap_or(0)
    }
}

async fn read(consumer: StreamConsumer, record: Arc<Mutex<Record>>) {
    // wait for the topic, then assign every partition from the beginning
    let partitions = loop {
        match consumer.fetch_metadata(None, Duration::from_secs(5)) {
            Ok(m) => {
                let n = m
                    .topics()
                    .iter()
                    .find(|t| t.name() == TOPIC)
                    .map_or(0, |t| t.partitions().len());
                if n > 0 {
                    break n as i32;
                }
            }
            Err(e) => tracing::warn!("observer: metadata: {e}"),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let mut tpl = TopicPartitionList::new();
    for p in 0..partitions {
        tpl.add_partition_offset(TOPIC, p, Offset::Beginning)
            .expect("a new partition list");
    }
    if let Err(e) = consumer.assign(&tpl) {
        tracing::error!("observer: assign: {e}");
        return;
    }
    loop {
        match consumer.recv().await {
            Ok(m) => {
                let ts = m.timestamp().to_millis();
                let mut r = record.lock().expect("the observer's record");
                match m.payload() {
                    Some(bytes) => r.ingest(bytes, ts),
                    None => r.findings.push(Finding::new(
                        Check::V1,
                        format!("a message with no value at offset {}", m.offset()),
                    )),
                }
            }
            Err(e) => {
                tracing::warn!("observer: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}
