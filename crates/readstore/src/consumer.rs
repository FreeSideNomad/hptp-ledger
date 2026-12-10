//! The Kafka loop: batches of messages, gathered for up to `GATHER` and handled with
//! `Handler::handle_batch`. The offsets of the prefix a batch handled are stored, and
//! committed by librdkafka every 5 s, on a rebalance, and synchronously on the way out; the
//! rest is kept for the next batch.
use crate::config::Config;
use crate::handler::{Batch, Handler, Msg, is_repair, stage};
use crate::store;
use completeness::REPAIR_RETRY;
use jiff::Timestamp;
use rdkafka::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::{BorrowedMessage, Message};
use rdkafka::{Offset, TopicPartitionList};
use std::collections::BTreeMap;
use std::fmt;
use std::time::{Duration, Instant};
use tokio::sync::watch;

/// An error that stops the process.
#[derive(Debug)]
pub enum Error {
    Kafka(KafkaError),
    Store(store::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Kafka(e) => write!(f, "Kafka: {e}"),
            Error::Store(e) => write!(f, "store: {e}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<KafkaError> for Error {
    fn from(e: KafkaError) -> Self {
        Error::Kafka(e)
    }
}

impl From<store::Error> for Error {
    fn from(e: store::Error) -> Self {
        Error::Store(e)
    }
}

/// Wait until `topic` exists with a leader for every partition (Debezium creates `events` with
/// the first event), as the archiver does: a consumer that subscribes before then may find the
/// topic only at librdkafka's next metadata refresh. False if `stop` turns true (or its sender is gone) first.
async fn topic_exists(
    kafka: &StreamConsumer,
    topic: &str,
    stop: &mut watch::Receiver<bool>,
) -> bool {
    loop {
        if *stop.borrow() {
            return false;
        }
        match kafka.fetch_metadata(Some(topic), Duration::from_secs(5)) {
            Ok(m) => match m.topics().first() {
                Some(t)
                    if t.error().is_none()
                        && !t.partitions().is_empty()
                        && t.partitions()
                            .iter()
                            .all(|p| p.error().is_none() && p.leader() >= 0) =>
                {
                    return true;
                }
                _ => tracing::info!("waiting for the topic {topic}"),
            },
            Err(e) => tracing::warn!(error = %e, "Kafka metadata"),
        }
        tokio::select! {
            changed = stop.changed() => {
                if changed.is_err() {
                    return false;
                }
            }
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
        }
    }
}

/// How long the consumer may hold no partitions before it leaves the group and joins again. A
/// single read store is the group's only member, so it should hold every partition.
const UNASSIGNED_LIMIT: Duration = Duration::from_secs(30);

fn consumer(config: &Config) -> Result<StreamConsumer, KafkaError> {
    let mut c = ClientConfig::new();
    // librdkafka's debug contexts, such as cgrp,topic,metadata; off unless set
    if let Some(d) = std::env::var("KAFKA_DEBUG").ok().filter(|d| !d.is_empty()) {
        c.set("debug", d);
    }
    c.set("bootstrap.servers", &config.brokers)
        .set("group.id", &config.group_id)
        .set("auto.offset.reset", "earliest")
        // if the subscribe still saw the topic without its partitions, the group would get none
        // until the next metadata refresh: 5 minutes by default
        .set("topic.metadata.refresh.interval.ms", "5000")
        .set("enable.auto.commit", "true")
        .set("enable.auto.offset.store", "false")
        .create()
}

/// The group's state and each member's id and assignment size in bytes, as the coordinator
/// has them, for a warning.
fn group_state(kafka: &StreamConsumer, group: &str) -> String {
    match kafka.fetch_group_list(Some(group), Duration::from_secs(5)) {
        Ok(list) => list
            .groups()
            .iter()
            .map(|g| {
                let members: Vec<String> = g
                    .members()
                    .iter()
                    .map(|m| {
                        format!(
                            "{} ({} bytes)",
                            m.id(),
                            m.assignment().map_or(0, |a| a.len())
                        )
                    })
                    .collect();
                format!("{} {}: [{}]", g.name(), g.state(), members.join(", "))
            })
            .collect::<Vec<_>>()
            .join("; "),
        Err(e) => format!("unknown: {e}"),
    }
}

/// How long a gather waits for messages, from its start.
pub const GATHER: Duration = Duration::from_millis(100);

/// What one gather did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Gathered {
    /// A full-length gather received at least one message.
    Some,
    /// A full-length gather timed out with nothing: the loop is idle.
    Nothing,
    /// The carried-over remainder already filled the batch, so `recv` was only polled, with
    /// no wait; whatever it found, this is never idle.
    Polled,
    /// `recv` failed: logged, and waited out.
    Failed,
}

/// How long an idle loop waits between `retry_due` calls, as the 1 s `recv` timeout did
/// before batches.
const IDLE_RETRY: Duration = Duration::from_secs(1);

/// Whether `retry_due` (and the rejoin check) runs after this turn: every `retry_every`, or,
/// when the gather was idle, once `IDLE_RETRY` has passed. A turn whose batch made any repair
/// never runs it: two worst-case repairs take about 202 s of the 300 s `max.poll.interval.ms`,
/// so the next turn polls first. (A batch cut short by its second repair is a repaired turn.)
fn retry_is_due(
    since_retry: Duration,
    retry_every: Duration,
    gathered: Gathered,
    repaired: bool,
) -> bool {
    !repaired
        && (since_retry >= retry_every
            || (gathered == Gathered::Nothing && since_retry >= IDLE_RETRY))
}

/// The parts of a Kafka message a batch needs, copied out of it, with its stamps and the time
/// it was received (`received_us`, microseconds since the epoch).
fn copy(m: &BorrowedMessage<'_>, received_us: i64) -> Msg {
    let seen = m
        .timestamp()
        .to_millis()
        .and_then(|ms| Timestamp::from_millisecond(ms).ok())
        .unwrap_or_else(Timestamp::now);
    Msg {
        key: String::from_utf8_lossy(m.key().unwrap_or_default()).into_owned(),
        value: m.payload().unwrap_or_default().to_vec(),
        seen,
        partition: m.partition(),
        offset: m.offset(),
        stamps: crate::stamps::stamps(m),
        received_us,
    }
}

/// The stages of one gather that ended at `end`: `wait` from its start (`began`) to its first
/// record (`first`), when the batch had none carried over, and `gather` from the batch's first
/// record (the start, when records were carried over) to the end. A gather that received no
/// record and carried none over records nothing.
fn gather_stages(
    began: Instant,
    first: Option<Instant>,
    carried: bool,
    end: Instant,
) -> Vec<(&'static str, Duration)> {
    if carried {
        return vec![("gather", end - began)];
    }
    match first {
        Some(at) => vec![("wait", at - began), ("gather", end - at)],
        None => Vec::new(),
    }
}

/// Add to `pending` until it holds `batch` messages or `GATHER` has passed since the start.
/// `recv` is awaited at least once, with no wait when `pending` is already full, so that
/// librdkafka is polled between batches however long they take; that gather is `Polled`.
async fn gather(kafka: &StreamConsumer, pending: &mut Vec<Msg>, batch: usize) -> Gathered {
    let began = Instant::now();
    let carried = !pending.is_empty();
    let mut first = None;
    let got = gather_into(kafka, pending, batch, &mut first).await;
    for (s, d) in gather_stages(began, first, carried, Instant::now()) {
        stage(s, d);
    }
    got
}

/// [`gather`]'s loop; `first` is set to when the first record was received.
async fn gather_into(
    kafka: &StreamConsumer,
    pending: &mut Vec<Msg>,
    batch: usize,
    first: &mut Option<Instant>,
) -> Gathered {
    let start = tokio::time::Instant::now();
    let (deadline, mut got) = if pending.len() >= batch {
        (start, Gathered::Polled)
    } else {
        (start + GATHER, Gathered::Nothing)
    };
    loop {
        match tokio::time::timeout_at(deadline, kafka.recv()).await {
            Err(_) => return got,
            Ok(Err(e)) => {
                // librdkafka reconnects; a topic that does not exist yet is such an error
                tracing::warn!(error = %e, "Kafka: going on in a second");
                tokio::time::sleep(Duration::from_secs(1)).await;
                return Gathered::Failed;
            }
            Ok(Ok(m)) => {
                let received_us = stages::now_us();
                first.get_or_insert_with(Instant::now);
                pending.push(copy(&m, received_us));
                if got == Gathered::Nothing {
                    got = Gathered::Some;
                }
            }
        }
        if pending.len() >= batch {
            return got;
        }
    }
}

/// Store, for each partition of `handled`, its highest offset + 1, for librdkafka to commit.
fn store_offsets(kafka: &StreamConsumer, topic: &str, handled: &[Msg]) -> Result<(), KafkaError> {
    let mut next: BTreeMap<i32, i64> = BTreeMap::new();
    for m in handled {
        let o = next.entry(m.partition).or_insert(m.offset + 1);
        *o = (*o).max(m.offset + 1);
    }
    if next.is_empty() {
        return Ok(());
    }
    let mut list = TopicPartitionList::new();
    for (p, o) in next {
        list.add_partition_offset(topic, p, Offset::Offset(o))?;
    }
    kafka.store_offsets(&list)
}

/// Read `config.topic` in `config.group_id` until `stop` turns true (or its sender is gone),
/// handling batches of up to `config.batch` messages with `handler`. A store error stops it,
/// after the offsets stored so far are committed.
pub async fn run(
    handler: &mut Handler,
    config: &Config,
    stop: watch::Receiver<bool>,
) -> Result<(), Error> {
    run_with(handler, config, stop, |_, _| false).await
}

/// [`run`], with a test hook: `after_batch` is called after each batch's offsets are stored,
/// with the messages handed to `handle_batch` and what it did; true stops the loop.
#[doc(hidden)]
pub async fn run_with(
    handler: &mut Handler,
    config: &Config,
    mut stop: watch::Receiver<bool>,
    mut after_batch: impl FnMut(&[Msg], &Batch) -> bool + Send,
) -> Result<(), Error> {
    let mut kafka = consumer(config)?;
    if !topic_exists(&kafka, &config.topic, &mut stop).await {
        return Ok(());
    }
    kafka.subscribe(&[&config.topic])?;
    // when no partitions have been assigned since then
    let mut unassigned = Some(Instant::now());
    let retry_every = Duration::from_secs(REPAIR_RETRY.as_secs() as u64);
    let mut retried = Instant::now();
    // received and not yet handled: what a batch left over, then the next messages
    let mut pending: Vec<Msg> = Vec::new();
    let result = loop {
        // checked between batches: a stop waits for at most one
        if *stop.borrow() || stop.has_changed().is_err() {
            break Ok(());
        }
        let gathered = gather(&kafka, &mut pending, config.batch).await;
        let mut repaired = false;
        if !pending.is_empty() {
            let msgs = &pending[..pending.len().min(config.batch)];
            let batch = match handler.handle_batch(msgs, Timestamp::now()).await {
                Ok(b) => b,
                Err(e) => break Err(e.into()),
            };
            let storing = Instant::now();
            let stored = store_offsets(&kafka, &config.topic, &msgs[..batch.handled]);
            if batch.handled > 0 {
                stage("store_offset", storing.elapsed());
            }
            if let Err(e) = stored {
                break Err(e.into());
            }
            let stop_now = after_batch(msgs, &batch);
            repaired = batch.handled < msgs.len() || batch.outcomes.iter().any(|o| is_repair(*o));
            pending.drain(..batch.handled);
            if stop_now {
                break Ok(());
            }
        }
        if retry_is_due(retried.elapsed(), retry_every, gathered, repaired) {
            match kafka.assignment() {
                Ok(a) if a.count() > 0 => unassigned = None,
                _ => {
                    let since = *unassigned.get_or_insert_with(Instant::now);
                    if since.elapsed() >= UNASSIGNED_LIMIT {
                        // A fresh stack has left the read store's one member with no partitions
                        // for minutes, with or without a metadata refresh; a new consumer joined
                        // and got them all, as a restart of the process did.
                        tracing::warn!(
                            group = %group_state(&kafka, &config.group_id),
                            subscription = ?kafka.subscription().ok().map(|s| s.count()),
                            "no partitions assigned for {UNASSIGNED_LIMIT:?}: joining again"
                        );
                        drop(kafka);
                        kafka = consumer(config)?;
                        kafka.subscribe(&[&config.topic])?;
                        // the new consumer reads from the committed offsets again
                        pending.clear();
                        unassigned = Some(Instant::now());
                    }
                }
            }
            let retrying = Instant::now();
            match handler.retry_due(Timestamp::now()).await {
                // a retry that repaired something is the per-event slow path's time too
                Ok(done) if !done.is_empty() => stage("repair", retrying.elapsed()),
                Ok(_) => {}
                Err(e) => break Err(e.into()),
            }
            retried = Instant::now();
        }
    };
    match kafka.commit_consumer_state(CommitMode::Sync) {
        Ok(()) => {}
        // nothing stored since the last commit
        Err(KafkaError::ConsumerCommit(rdkafka::types::RDKafkaErrorCode::NoOffset)) => {}
        Err(e) => tracing::warn!(error = %e, "the last offsets were not committed"),
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    const EVERY: Duration = Duration::from_secs(30);

    #[test]
    fn retry_is_due_every_repair_retry_whatever_the_gather() {
        for g in [
            Gathered::Some,
            Gathered::Nothing,
            Gathered::Polled,
            Gathered::Failed,
        ] {
            assert!(retry_is_due(EVERY, EVERY, g, false), "{g:?}");
            assert!(
                !retry_is_due(Duration::from_millis(500), EVERY, g, false),
                "{g:?}"
            );
        }
    }

    #[test]
    fn a_repaired_turn_never_retries() {
        for g in [
            Gathered::Some,
            Gathered::Nothing,
            Gathered::Polled,
            Gathered::Failed,
        ] {
            // the REPAIR_RETRY path
            assert!(!retry_is_due(EVERY, EVERY, g, true), "{g:?}");
            assert!(!retry_is_due(EVERY * 10, EVERY, g, true), "{g:?}");
            // the idle path
            assert!(
                !retry_is_due(Duration::from_secs(5), EVERY, g, true),
                "{g:?}"
            );
        }
    }

    #[test]
    fn an_idle_gather_makes_it_due_after_a_second() {
        let s = Duration::from_secs(1);
        assert!(retry_is_due(s, EVERY, Gathered::Nothing, false));
        assert!(!retry_is_due(
            s - Duration::from_millis(1),
            EVERY,
            Gathered::Nothing,
            false
        ));
    }

    #[test]
    fn a_gather_records_wait_to_the_first_record_and_gather_from_it_to_the_end() {
        let began = Instant::now();
        let first = began + Duration::from_millis(40);
        let end = began + Duration::from_millis(100);
        assert_eq!(
            gather_stages(began, Some(first), false, end),
            [
                ("wait", Duration::from_millis(40)),
                ("gather", Duration::from_millis(60))
            ]
        );
    }

    #[test]
    fn a_gather_with_records_carried_over_has_no_wait() {
        let began = Instant::now();
        let end = began + Duration::from_millis(100);
        let first = Some(began + Duration::from_millis(40));
        for f in [None, first] {
            assert_eq!(
                gather_stages(began, f, true, end),
                [("gather", Duration::from_millis(100))]
            );
        }
    }

    #[test]
    fn an_empty_gather_records_nothing() {
        let began = Instant::now();
        assert!(gather_stages(began, None, false, began + GATHER).is_empty());
    }

    #[test]
    fn only_a_full_length_empty_gather_is_idle() {
        let s = Duration::from_secs(5);
        assert!(!retry_is_due(s, EVERY, Gathered::Some, false));
        assert!(!retry_is_due(s, EVERY, Gathered::Polled, false));
        assert!(!retry_is_due(s, EVERY, Gathered::Failed, false));
    }
}
