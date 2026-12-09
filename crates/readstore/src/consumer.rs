//! The Kafka loop: one message at a time, its offset stored after `handle` returns and
//! committed by librdkafka every 5 s, on a rebalance, and synchronously on the way out.
use crate::config::Config;
use crate::handler::Handler;
use crate::store;
use completeness::REPAIR_RETRY;
use jiff::Timestamp;
use rdkafka::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::Message;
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

/// Read `config.topic` in `config.group_id` until `stop` turns true (or its sender is gone),
/// handling each message with `handler`. A store error stops it, after the offsets stored so
/// far are committed.
pub async fn run(
    handler: &mut Handler,
    config: &Config,
    mut stop: watch::Receiver<bool>,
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
    let result = loop {
        if *stop.borrow() {
            break Ok(());
        }
        let mut due = retried.elapsed() >= retry_every;
        tokio::select! {
            changed = stop.changed() => {
                if changed.is_err() {
                    break Ok(());
                }
                continue;
            }
            r = tokio::time::timeout(Duration::from_secs(1), kafka.recv()) => match r {
                Err(_) => due = true,
                Ok(Err(e)) => {
                    // librdkafka reconnects; a topic that does not exist yet is such an error
                    tracing::warn!(error = %e, "Kafka: going on in a second");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Ok(Ok(m)) => {
                    let key = String::from_utf8_lossy(m.key().unwrap_or_default()).into_owned();
                    let now = Timestamp::now();
                    let seen = m
                        .timestamp()
                        .to_millis()
                        .and_then(|ms| Timestamp::from_millisecond(ms).ok())
                        .unwrap_or(now);
                    let value = m.payload().unwrap_or_default();
                    if let Err(e) = handler.handle(&key, value, seen, now).await {
                        break Err(e.into());
                    }
                    if let Err(e) = kafka.store_offset_from_message(&m) {
                        break Err(e.into());
                    }
                }
            }
        }
        if due {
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
                        unassigned = Some(Instant::now());
                    }
                }
            }
            if let Err(e) = handler.retry_due(Timestamp::now()).await {
                break Err(e.into());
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
