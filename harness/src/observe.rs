//! The harness's own consumer of `events` (spec, "observe"): the chain check (V1), the run's
//! event record bucketed by booking day, the outcome events and closed days the barrier waits
//! on, and each outcome's broker timestamp.
//!
//! [`Record`] is the pure part, fed message bytes; [`Observer`] reads Kafka into one. It reads
//! every partition of `events` from the beginning, with no consumer group and nothing committed.
//!
//! With its legs on ([`Observer::start_with`]), the record also keeps each stamped event's legs
//! up to the moment the observer reads it (profiling spec, "The event legs"), in HDR histograms
//! ([`ObserverLegs`]). They are off in host mode: the observer's clock is then the host's, not
//! the Docker VM's ([`crate::stack::Stack::observer_legs`]).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use harness_model::Expected;
use jiff::civil::Date;
use rdkafka::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::{Header, Headers, Message};
use rdkafka::{Offset, Timestamp, TopicPartitionList};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use stages::EventStamps;
use uuid::Uuid;

use crate::measure::Latency;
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
    #[serde(default)]
    late: Option<bool>,
    /// A rejection's reason.
    #[serde(default)]
    reason: Option<String>,
}

/// A message of a watched account, as read: for the fault schedule's rewrite, which produces an
/// altered copy of one with the same key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Raw {
    pub key: Option<Vec<u8>>,
    pub value: Vec<u8>,
    pub version: i64,
    pub event_type: String,
    pub booking_date: Date,
}

/// The watched account's messages kept: the most recent ones.
const WATCHED_KEPT: usize = 64;

/// One account's chain as far as it has been read.
struct Track {
    /// The highest version read.
    last: i64,
    /// The hash of `last`'s original bytes.
    last_hash: String,
    /// Recent versions: their original hash and booking day, for comparing copies.
    recent: BTreeMap<i64, (String, Date)>,
}

/// A SHA-256 as contract 1 writes it: lowercase hex.
pub fn hex(digest: &[u8]) -> String {
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

/// One copy of an event as V5 compares it: (account, version, SHA-256 of its bytes).
pub type Copy = (i64, i64, [u8; 32]);

/// Is this event type a command's outcome (spec, the barrier): the opening, the posting, or the
/// rejection?
fn is_outcome(event_type: &str) -> bool {
    matches!(
        event_type,
        "account_opened" | "deposited" | "withdrawn" | "transaction_rejected"
    )
}

/// The stamps `m` carries: the two headers Debezium adds, and the broker's timestamp (the topic's
/// `LogAppendTime`) in milliseconds. (The consumers' own `stamps.rs` read them the same way.)
pub fn stamps<M: Message>(m: &M) -> EventStamps {
    let ms = match m.timestamp() {
        Timestamp::CreateTime(ms) | Timestamp::LogAppendTime(ms) => ms,
        Timestamp::NotAvailable => 0,
    };
    let headers: Vec<(&str, Option<&[u8]>)> = m
        .headers()
        .map(|h| h.iter().map(|Header { key, value }| (key, value)).collect())
        .unwrap_or_default();
    EventStamps::from_headers(&headers, ms)
}

/// The observer's legs of the stamped events it read, in microseconds: the consumers' legs
/// (`hptp_event_stage_seconds`) less `receive_to_durable`, each up to the moment it read the
/// event. The four are recorded together, so they cover the same events, and their means add up:
/// `accept_to_applied` is the other three's sum.
#[derive(Clone, Debug, Default)]
pub struct ObserverLegs {
    pub queue_wait: Latency,
    pub ledger_to_kafka: Latency,
    pub kafka_to_consumer: Latency,
    pub accept_to_applied: Latency,
}

impl ObserverLegs {
    /// The legs of an event read at `observed_us` (microseconds since the epoch). An event without
    /// all three stamps (a sweep's roll, a day-end event, an operator's cancel) records nothing; a
    /// negative leg (clock skew) records as the histogram's least value.
    pub fn record(&mut self, stamps: &EventStamps, observed_us: i64) {
        let Some(l) = stamps.legs(observed_us, observed_us) else {
            return;
        };
        let d = |us: i64| Duration::from_micros(us.max(0) as u64);
        self.queue_wait.record(d(l.queue_wait));
        self.ledger_to_kafka.record(d(l.ledger_to_kafka));
        self.kafka_to_consumer.record(d(l.kafka_to_consumer));
        self.accept_to_applied.record(d(l.accept_to_applied));
    }

    /// `(stage, histogram)` for each leg, in the spec's order.
    pub fn all(&self) -> [(&'static str, &Latency); 4] {
        [
            ("queue_wait", &self.queue_wait),
            ("ledger_to_kafka", &self.ledger_to_kafka),
            ("kafka_to_consumer", &self.kafka_to_consumer),
            ("accept_to_applied", &self.accept_to_applied),
        ]
    }
}

/// A `txn_id`'s outcome events on one booking day.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Outcome {
    pub count: u32,
    /// The first one's broker timestamp, in milliseconds.
    pub published: Option<i64>,
    /// Each one's event type and reason (a rejection's), as read: what V3 holds the answer to.
    pub kinds: Vec<verify::OutcomeKind>,
}

/// What has been read: the chain state per account (its last version, that version's hash and
/// the recent versions' hashes) and the days not yet checked. Each day's events, outcomes and
/// closes are dropped once the driver has used them, so memory holds about two days.
#[derive(Default)]
pub struct Record {
    accounts: HashMap<i64, Track>,
    ids: HashMap<Uuid, i64>,
    days: BTreeMap<Date, Vec<Seen>>,
    /// Booking day -> txn_id -> its outcome events.
    outcomes: BTreeMap<Date, HashMap<Uuid, Outcome>>,
    closed: BTreeMap<Date, BTreeSet<i64>>,
    findings: Vec<Finding>,
    rewrites: HashSet<(i64, i64)>,
    messages: u64,
    /// Every distinct copy read, the rewritten one included (V5). Grows with the run: about
    /// 60 bytes an event.
    copies: HashSet<Copy>,
    /// (account, day) of every `day_end_failed` read: the fault schedule waits on them. Only
    /// failed accounts have any.
    failed: BTreeSet<(i64, Date)>,
    /// (account, day) of every `day_closed` with `late: true` read: a repair's late closes.
    late: BTreeSet<(i64, Date)>,
    /// What the measurements read ([`crate::measure::Observed`]): outcome events per second of
    /// broker time and by type (originals only), and the last close per (transit, day).
    observed: crate::measure::Observed,
    /// The account whose messages are kept as read ([`Record::watch`]), and those messages.
    watched: Option<i64>,
    raw: Vec<Raw>,
    /// The observer's legs, when kept ([`Record::with_legs`]).
    legs: Option<ObserverLegs>,
    /// When set, the legs are kept only while it says the profiled window is open
    /// ([`Record::with_legs_in`]).
    legs_window: Option<LegsWindow>,
}

/// Whether the profiled window is open now: the signal the samplers use
/// (`profiling::window_signal`), so the observer's legs cover the same window as the report's
/// other sections.
pub type LegsWindow = Arc<dyn Fn() -> bool + Send + Sync>;

impl Record {
    /// A record without the observer's legs (host mode, the local stack).
    pub fn new() -> Record {
        Record::default()
    }

    /// A record that keeps the observer's legs ([`ObserverLegs`]).
    pub fn with_legs() -> Record {
        Record {
            legs: Some(ObserverLegs::default()),
            ..Record::default()
        }
    }

    /// A record that keeps the observer's legs of the events read while `window` says the
    /// profiled window is open, and of no other.
    pub fn with_legs_in(window: LegsWindow) -> Record {
        Record {
            legs_window: Some(window),
            ..Record::with_legs()
        }
    }

    /// Whether the observer's legs are kept.
    pub fn legs_on(&self) -> bool {
        self.legs.is_some()
    }

    /// An event's stamps, read at `observed_us` (microseconds since the epoch): its legs, when
    /// they are kept (and the window, when there is one, is open).
    pub fn stamped(&mut self, stamps: &EventStamps, observed_us: i64) {
        if self.legs_window.as_ref().is_some_and(|open| !open()) {
            return;
        }
        if let Some(l) = &mut self.legs {
            l.record(stamps, observed_us);
        }
    }

    /// The observer's legs so far; `None` when they are not kept.
    pub fn legs(&self) -> Option<&ObserverLegs> {
        self.legs.as_ref()
    }

    /// One message's value, with its broker timestamp in milliseconds.
    pub fn ingest(&mut self, bytes: &[u8], timestamp: Option<i64>) {
        self.ingest_message(None, bytes, timestamp);
    }

    /// One message: its key, its value and its broker timestamp in milliseconds.
    pub fn ingest_message(&mut self, key: Option<&[u8]>, bytes: &[u8], timestamp: Option<i64>) {
        self.messages += 1;
        let parsed = serde_json::from_slice::<serde_json::Value>(bytes).and_then(|v| {
            let env = Envelope::deserialize(&v)?;
            Ok((v, env))
        });
        let (value, env) = match parsed {
            Ok(p) => p,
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
        let digest: [u8; 32] = Sha256::digest(bytes).into();
        let h = hex(&digest);
        let account = env.account_id;
        if self.watched == Some(account) {
            if self.raw.len() == WATCHED_KEPT {
                self.raw.remove(0);
            }
            self.raw.push(Raw {
                key: key.map(<[u8]>::to_vec),
                value: bytes.to_vec(),
                version: env.version,
                event_type: env.event_type.clone(),
                booking_date: env.booking_date,
            });
        }
        let finding = |detail: String| {
            Finding::new(Check::V1, detail)
                .account(account)
                .transit(env.transit_id)
                .day(env.booking_date)
        };

        if env.version < 1 {
            self.findings
                .push(finding(format!("version {} is not a version", env.version)));
            return;
        }
        self.copies.insert((account, env.version, digest));
        let track = self.accounts.get_mut(&account);
        let last = track.as_ref().map_or(0, |t| t.last);
        if env.version <= last {
            // a copy of a version already read: compare it byte for byte when it is recent
            let differs = track
                .and_then(|t| t.recent.get(&env.version))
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

        if let Some(txn) = env.txn_id.filter(|_| is_outcome(&env.event_type)) {
            let o = self
                .outcomes
                .entry(env.booking_date)
                .or_default()
                .entry(txn)
                .or_default();
            o.count += 1;
            o.published = o.published.or(timestamp);
            o.kinds.push((env.event_type.clone(), env.reason.clone()));
            if let Some(ts) = timestamp {
                *self
                    .observed
                    .published
                    .entry(ts.div_euclid(1000))
                    .or_default() += 1;
            }
            *self
                .observed
                .by_type
                .entry(env.event_type.clone())
                .or_default() += 1;
            if env.event_type == "account_opened" {
                self.ids.insert(txn, account);
            }
        }
        if let Some(day) = env
            .day
            .filter(|_| matches!(env.event_type.as_str(), "day_closed" | "day_end_failed"))
        {
            self.closed.entry(day).or_default().insert(account);
            if let Some(ts) = timestamp.filter(|_| env.late != Some(true)) {
                let last = self
                    .observed
                    .closes
                    .entry((env.transit_id, day))
                    .or_insert(ts);
                *last = (*last).max(ts);
            }
            if env.event_type == "day_end_failed" {
                self.failed.insert((account, day));
            } else if env.late == Some(true) {
                self.late.insert((account, day));
            }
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
        self.outcomes
            .get(&day)
            .map(|m| m.keys().copied().collect())
            .unwrap_or_default()
    }

    /// Those of `want` with no outcome event booked on `day` yet.
    pub fn missing_outcomes<'a>(
        &self,
        day: Date,
        want: impl IntoIterator<Item = &'a Uuid>,
    ) -> Vec<Uuid> {
        let got = self.outcomes.get(&day);
        want.into_iter()
            .filter(|t| !got.is_some_and(|m| m.contains_key(*t)))
            .copied()
            .collect()
    }

    /// The booking days `txn_id`'s outcome events were read on, with how many on each.
    pub fn outcome_days(&self, txn_id: Uuid) -> Vec<(Date, u32)> {
        self.outcomes
            .iter()
            .filter_map(|(d, m)| m.get(&txn_id).map(|o| (*d, o.count)))
            .collect()
    }

    /// Whether `txn_id` has an outcome event booked on `day`.
    pub fn has_outcome(&self, day: Date, txn_id: Uuid) -> bool {
        self.outcomes
            .get(&day)
            .is_some_and(|m| m.contains_key(&txn_id))
    }

    /// `txn_id`'s outcome events booked on `day`, if any were read.
    pub fn outcome(&self, day: Date, txn_id: Uuid) -> Option<&Outcome> {
        self.outcomes.get(&day).and_then(|m| m.get(&txn_id))
    }

    /// The outcome events booked on `day`, removed from the record (V3 for the day).
    pub fn take_outcomes(&mut self, day: Date) -> HashMap<Uuid, Outcome> {
        self.outcomes.remove(&day).unwrap_or_default()
    }

    /// How many outcome events `txn_id` has on the days still held.
    pub fn outcome_count(&self, txn_id: Uuid) -> u32 {
        self.outcomes
            .values()
            .filter_map(|m| m.get(&txn_id))
            .map(|o| o.count)
            .sum()
    }

    /// The accounts with a `day_closed` or `day_end_failed` for `day`.
    pub fn closed(&self, day: Date) -> BTreeSet<i64> {
        self.closed.get(&day).cloned().unwrap_or_default()
    }

    /// Those of `want` with no `day_closed` or `day_end_failed` for `day` yet.
    pub fn missing_closed<'a>(
        &self,
        day: Date,
        want: impl IntoIterator<Item = &'a i64>,
    ) -> Vec<i64> {
        let got = self.closed.get(&day);
        want.into_iter()
            .filter(|a| !got.is_some_and(|s| s.contains(*a)))
            .copied()
            .collect()
    }

    /// The ledger's id of the account opened by `opening_txn`.
    pub fn account_id(&self, opening_txn: Uuid) -> Option<i64> {
        self.ids.get(&opening_txn).copied()
    }

    /// Every account id read, by opening `txn_id`.
    pub fn ids(&self) -> BTreeMap<Uuid, i64> {
        self.ids.iter().map(|(k, v)| (*k, *v)).collect()
    }

    /// The events booked on `day`, removed from the record with the closes of `day` and before
    /// (the barrier of the next day has used them). Versions booked before the day before are no
    /// longer kept for comparing copies (spec, V1: two simulated days); each account's last
    /// version's hash always is.
    pub fn take_day(&mut self, day: Date) -> Vec<Seen> {
        let keep_from = day.yesterday().unwrap_or(day);
        for t in self.accounts.values_mut() {
            let last = t.last;
            t.recent.retain(|v, (_, d)| *v == last || *d >= keep_from);
        }
        self.closed = self.closed.split_off(&day.tomorrow().unwrap_or(day));
        self.days.remove(&day).unwrap_or_default()
    }

    /// The highest version read for `account`.
    pub fn last(&self, account: i64) -> Option<i64> {
        self.accounts.get(&account).map(|t| t.last)
    }

    /// Each account's last version read and the hash of its original bytes (V4).
    pub fn chain_ends(&self) -> BTreeMap<i64, (i64, String)> {
        self.accounts
            .iter()
            .map(|(a, t)| (*a, (t.last, t.last_hash.clone())))
            .collect()
    }

    /// Every distinct copy read (V5).
    pub fn copies(&self) -> &HashSet<Copy> {
        &self.copies
    }

    /// Whether `account`'s `day_end_failed` for `day` has been read.
    pub fn announced(&self, account: i64, day: Date) -> bool {
        self.failed.contains(&(account, day))
    }

    /// Whether `account`'s late `day_closed` for `day` has been read.
    pub fn closed_late(&self, account: i64, day: Date) -> bool {
        self.late.contains(&(account, day))
    }

    /// Keep `account`'s messages as read from now on (the most recent [`WATCHED_KEPT`]).
    pub fn watch(&mut self, account: i64) {
        if self.watched != Some(account) {
            self.watched = Some(account);
            self.raw.clear();
        }
    }

    /// The watched account's messages kept, oldest first.
    pub fn watched(&self) -> &[Raw] {
        &self.raw
    }

    /// The fault schedule's rewrite: a differing copy of this version is not a finding.
    pub fn allow_rewrite(&mut self, account: i64, version: i64) {
        self.rewrites.insert((account, version));
    }

    pub fn findings(&self) -> &[Finding] {
        &self.findings
    }

    /// The findings so far, removed from the record.
    pub fn take_findings(&mut self) -> Vec<Finding> {
        std::mem::take(&mut self.findings)
    }

    /// Messages read, copies included.
    pub fn messages(&self) -> u64 {
        self.messages
    }

    /// What the measurements read so far, copied.
    pub fn observed(&self) -> crate::measure::Observed {
        self.observed.clone()
    }
}

/// A [`Record`] fed by a Kafka consumer task.
pub struct Observer {
    record: Arc<Mutex<Record>>,
    failure: Arc<Mutex<Option<String>>>,
    /// The Kafka reader; none for a detached observer.
    task: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for Observer {
    fn drop(&mut self) {
        if let Some(t) = &self.task {
            t.abort();
        }
    }
}

impl Observer {
    /// An observer that reads nothing: its record is fed by hand ([`Record::ingest`]), for tests
    /// of the driver against a fake command API.
    pub fn detached() -> Observer {
        Observer {
            record: Arc::new(Mutex::new(Record::new())),
            failure: Arc::new(Mutex::new(None)),
            task: None,
        }
    }

    /// Starts reading `events` on `brokers` from the beginning of every partition, without the
    /// observer's legs. The topic is created by the connector with the first event, so the task
    /// waits for it.
    pub async fn start(brokers: &str) -> Result<Observer, String> {
        Observer::start_with(brokers, None).await
    }

    /// [`Observer::start`], keeping the observer's legs when `legs` is given
    /// ([`crate::stack::Stack::observer_legs`]), of the events read while it says the profiled
    /// window is open.
    pub async fn start_with(brokers: &str, legs: Option<LegsWindow>) -> Result<Observer, String> {
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", format!("harness-observer-{}", Uuid::now_v7()))
            .set("enable.auto.commit", "false")
            .set("enable.partition.eof", "false")
            // The partitions are assigned at Offset::Beginning before the new topic is
            // ready; a failed fetch then resets them by this policy, and the default,
            // latest, skipped the first events.
            .set("auto.offset.reset", "earliest")
            .create()
            .map_err(|e| format!("observer: {e}"))?;
        let record = Arc::new(Mutex::new(match legs {
            Some(window) => Record::with_legs_in(window),
            None => Record::new(),
        }));
        let failure = Arc::new(Mutex::new(None));
        let task = tokio::spawn(read(consumer, record.clone(), failure.clone()));
        Ok(Observer {
            record,
            failure,
            task: Some(task),
        })
    }

    /// The record, locked.
    pub fn record(&self) -> MutexGuard<'_, Record> {
        self.record.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Why the observer stopped reading, if it did: the driver fails with it rather than wait.
    pub fn failure(&self) -> Option<String> {
        if let Some(f) = self
            .failure
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        {
            return Some(f);
        }
        self.task
            .as_ref()
            .is_some_and(|t| t.is_finished())
            .then(|| "the observer's task ended".to_string())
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

    /// The V1 findings so far, removed.
    pub fn take_findings(&self) -> Vec<Finding> {
        self.record().take_findings()
    }

    pub fn outcome_count(&self, txn_id: Uuid) -> u32 {
        self.record().outcome_count(txn_id)
    }

    /// The observer's legs so far, copied; `None` when they are not kept.
    pub fn legs(&self) -> Option<ObserverLegs> {
        self.record().legs().cloned()
    }
}

async fn read(
    consumer: StreamConsumer,
    record: Arc<Mutex<Record>>,
    failure: Arc<Mutex<Option<String>>>,
) {
    let fail = |why: String| {
        tracing::error!("observer: {why}");
        *failure.lock().unwrap_or_else(|p| p.into_inner()) = Some(why);
    };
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
        if let Err(e) = tpl.add_partition_offset(TOPIC, p, Offset::Beginning) {
            fail(format!("partition {p}: {e}"));
            return;
        }
    }
    if let Err(e) = consumer.assign(&tpl) {
        fail(format!("assign: {e}"));
        return;
    }
    loop {
        match consumer.recv().await {
            Ok(m) => {
                let observed = stages::now_us();
                let ts = m.timestamp().to_millis();
                let mut r = record.lock().unwrap_or_else(|p| p.into_inner());
                if r.legs_on() {
                    r.stamped(&stamps(&m), observed);
                }
                match m.payload() {
                    Some(bytes) => r.ingest_message(m.key(), bytes, ts),
                    None => r.findings.push(Finding::new(
                        Check::V1,
                        format!("a message with no value at offset {}", m.offset()),
                    )),
                }
            }
            // transient (a broker restart): librdkafka reconnects
            Err(e) => {
                tracing::warn!("observer: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}
