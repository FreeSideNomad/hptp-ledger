//! The loop: read every partition of `events`, batch, write each batch with one `PUT`, and
//! commit a partition's offset only after its file is stored.
use crate::batch::{Batch, Batches};
use crate::config::Config;
use crate::{event, file};
use jiff::Timestamp;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::Message;
use rdkafka::types::RDKafkaErrorCode;
use rdkafka::{Offset, TopicPartitionList};
use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::time::{Duration, Instant};

/// What a consumed message's event keeps until its batch is stored: its stamps and when it
/// was received (microseconds since the epoch), by partition and offset.
type Pending = BTreeMap<(i32, i64), (stages::EventStamps, i64)>;

/// The topic, fixed by contract 2.
pub const TOPIC: &str = "events";

/// Why the archiver stopped.
#[derive(Debug)]
pub enum ArchiveError {
    /// A message that is not an account event (contract 2 publishes nothing else).
    Malformed {
        partition: i32,
        offset: i64,
        reason: String,
    },
    /// Building a file failed.
    File(parquet::errors::ParquetError),
    /// Listing or writing to the object store failed, after object_store's retries.
    Store(object_store::Error),
    /// Kafka deleted events of `partition` that the archive never wrote: the committed offset
    /// is below the earliest offset Kafka still has.
    Lost {
        partition: i32,
        committed: i64,
        earliest: i64,
    },
    /// `partition` has no committed offset but the archive is not empty: the commit expired,
    /// and where to resume is unknown.
    NoOffset { partition: i32 },
    /// A Kafka error the archiver cannot go on after.
    Kafka(KafkaError),
}

impl fmt::Display for ArchiveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ArchiveError::Malformed {
                partition,
                offset,
                reason,
            } => write!(
                f,
                "partition {partition}, offset {offset} is not an account event: {reason}"
            ),
            ArchiveError::File(e) => write!(f, "building a file: {e}"),
            ArchiveError::Store(e) => write!(f, "object store: {e}"),
            ArchiveError::Lost {
                partition,
                committed,
                earliest,
            } => write!(
                f,
                "partition {partition}: Kafka deleted offsets {committed} to {} before they were archived",
                earliest - 1
            ),
            ArchiveError::NoOffset { partition } => write!(
                f,
                "partition {partition} has no committed offset but the archive has files: \
                 set the group's offsets, accepting any gap"
            ),
            ArchiveError::Kafka(e) => write!(f, "Kafka: {e}"),
        }
    }
}

impl std::error::Error for ArchiveError {}

/// Where to start reading a partition, and whether to commit that offset at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Start {
    pub offset: i64,
    pub commit_now: bool,
}

/// A partition's start, from its committed offset, the earliest offset Kafka still has (`low`)
/// and whether the archive holds any file.
pub fn start_offset(
    partition: i32,
    committed: Option<i64>,
    low: i64,
    archive_empty: bool,
) -> Result<Start, ArchiveError> {
    match committed {
        Some(c) if c >= low => Ok(Start {
            offset: c,
            commit_now: false,
        }),
        Some(c) => Err(ArchiveError::Lost {
            partition,
            committed: c,
            earliest: low,
        }),
        None if archive_empty => Ok(Start {
            offset: low,
            commit_now: true,
        }),
        None => Err(ArchiveError::NoOffset { partition }),
    }
}

/// Whether a consumer error ends `run`. librdkafka reports an offset below the earliest one
/// Kafka has as `AutoOffsetReset` (`auto.offset.reset=error`) and stops fetching that
/// partition without naming it; `run` then checks every partition again.
pub fn classify(e: &KafkaError) -> bool {
    matches!(
        e,
        KafkaError::MessageConsumption(RDKafkaErrorCode::AutoOffsetReset)
            | KafkaError::MessageConsumptionFatal(_)
    )
}

/// How long a metadata, offset or commit request to Kafka may take.
const KAFKA_TIMEOUT: Duration = Duration::from_secs(10);
/// How often every partition's offset is committed again, so a quiet partition's commit never
/// expires while the archiver runs.
const RECOMMIT: Duration = Duration::from_secs(3600);

/// Archive `events` until `shutdown` completes (`Ok`) or an error stops it. Open batches are
/// dropped on shutdown: they are uncommitted, so the next start reads them again.
///
/// The consumer must not commit or store offsets by itself and must have
/// `auto.offset.reset=error` ([`crate::connect::consumer`]). It is assigned every partition;
/// nothing else may subscribe it.
pub async fn run(
    config: &Config,
    consumer: &StreamConsumer,
    store: &dyn ObjectStore,
    shutdown: impl Future<Output = ()>,
) -> Result<(), ArchiveError> {
    tokio::pin!(shutdown);
    let (partitions, committed) = tokio::select! {
        r = ready(consumer) => r,
        () = &mut shutdown => return Ok(()),
    };
    let mut committed = start(consumer, store, committed).await?;
    tracing::info!(partitions, ?committed, "archiving");

    let mut batches = Batches::new(config.max_events, config.max_age);
    let mut pending = Pending::new();
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut recommit = tokio::time::interval_at(tokio::time::Instant::now() + RECOMMIT, RECOMMIT);
    loop {
        tokio::select! {
            () = &mut shutdown => return Ok(()),
            m = consumer.recv() => {
                let row = match m {
                    Ok(m) => {
                        let received_us = stages::now_us();
                        let (partition, offset) = (m.partition(), m.offset());
                        pending.insert((partition, offset), (crate::stamps::stamps(&m), received_us));
                        let at = m
                            .timestamp()
                            .to_millis()
                            .and_then(|ms| Timestamp::from_millisecond(ms).ok());
                        event::parse(partition, offset, at, m.payload()).map_err(|reason| {
                            ArchiveError::Malformed { partition, offset, reason }
                        })?
                    }
                    Err(e) if classify(&e) => return Err(stopped(consumer, partitions, e)),
                    Err(e) => {
                        tracing::warn!(error = %e, "Kafka");
                        continue;
                    }
                };
                let now = Instant::now();
                if let Some(b) = batches.push(row, now) {
                    write(consumer, store, b, now, &mut committed, &mut pending).await?;
                }
            }
            _ = tick.tick() => {
                let now = Instant::now();
                for b in batches.due(now) {
                    write(consumer, store, b, now, &mut committed, &mut pending).await?;
                }
            }
            _ = recommit.tick() => commit(consumer, &committed),
        }
    }
}

/// The partition count of `events` and each partition's committed offset, waiting while the
/// topic does not exist (Debezium creates it with the first event) or Kafka cannot answer yet
/// (a broker starting, or the group's coordinator moving).
async fn ready(consumer: &StreamConsumer) -> (i32, BTreeMap<i32, Option<i64>>) {
    loop {
        match consumer.fetch_metadata(Some(TOPIC), KAFKA_TIMEOUT) {
            Ok(m) => match m.topics().first() {
                Some(t) if t.error().is_none() && !t.partitions().is_empty() => {
                    let partitions = t.partitions().len() as i32;
                    match committed_offsets(consumer, partitions) {
                        Ok(c) => return (partitions, c),
                        Err(e) => tracing::warn!(error = %e, "Kafka committed offsets"),
                    }
                }
                _ => tracing::info!("waiting for the topic {TOPIC}"),
            },
            Err(e) => tracing::warn!(error = %e, "Kafka metadata"),
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Each partition's committed offset, or `None`.
fn committed_offsets(
    consumer: &StreamConsumer,
    partitions: i32,
) -> Result<BTreeMap<i32, Option<i64>>, ArchiveError> {
    let mut tpl = TopicPartitionList::new();
    for p in 0..partitions {
        tpl.add_partition(TOPIC, p);
    }
    let got = consumer
        .committed_offsets(tpl, KAFKA_TIMEOUT)
        .map_err(ArchiveError::Kafka)?;
    Ok((0..partitions)
        .map(|p| {
            let o = got.find_partition(TOPIC, p).map(|e| e.offset());
            (
                p,
                match o {
                    Some(Offset::Offset(n)) => Some(n),
                    _ => None,
                },
            )
        })
        .collect())
}

fn low_watermark(consumer: &StreamConsumer, partition: i32) -> Result<i64, ArchiveError> {
    consumer
        .fetch_watermarks(TOPIC, partition, KAFKA_TIMEOUT)
        .map(|(low, _)| low)
        .map_err(ArchiveError::Kafka)
}

/// Decide every partition's start, assign them all, and commit the first start's offsets.
/// Returns each partition's committed offset.
async fn start(
    consumer: &StreamConsumer,
    store: &dyn ObjectStore,
    committed: BTreeMap<i32, Option<i64>>,
) -> Result<BTreeMap<i32, i64>, ArchiveError> {
    let archive_empty = if committed.values().any(Option::is_none) {
        let l = store
            .list_with_delimiter(Some(&Path::from(file::PREFIX)))
            .await
            .map_err(ArchiveError::Store)?;
        l.objects.is_empty() && l.common_prefixes.is_empty()
    } else {
        false
    };
    let mut assignment = TopicPartitionList::new();
    let mut offsets = BTreeMap::new();
    let mut first = BTreeMap::new();
    for (p, c) in committed {
        let s = start_offset(p, c, low_watermark(consumer, p)?, archive_empty)?;
        assignment
            .add_partition_offset(TOPIC, p, Offset::Offset(s.offset))
            .map_err(ArchiveError::Kafka)?;
        offsets.insert(p, s.offset);
        if s.commit_now {
            first.insert(p, s.offset);
        }
    }
    consumer.assign(&assignment).map_err(ArchiveError::Kafka)?;
    if !first.is_empty() {
        commit(consumer, &first);
    }
    Ok(offsets)
}

/// Record `d` under `stage` in `hptp_archiver_stage_seconds`.
fn stage(stage: &'static str, d: Duration) {
    stages::record(stages::ARCHIVER_STAGE, stage, d);
}

/// Write `b`, which closed at `closed`, as one file with one `PUT`; only then commit the offset
/// after it. The batch's events are durable once the `PUT` has succeeded (the offset commit only
/// lets Kafka forget them): their legs are recorded then.
async fn write(
    consumer: &StreamConsumer,
    store: &dyn ObjectStore,
    b: Batch,
    closed: Instant,
    committed: &mut BTreeMap<i32, i64>,
    pending: &mut Pending,
) -> Result<(), ArchiveError> {
    stage("batch_open", closed.saturating_duration_since(b.opened));
    let bytes = file::write(&b.rows).map_err(ArchiveError::File)?;
    let path = b.path();
    let size = bytes.len() as u64;
    let putting = Instant::now();
    store
        .put(&path, bytes.into())
        .await
        .map_err(ArchiveError::Store)?;
    stage("put", putting.elapsed());
    let durable_us = stages::now_us();
    let (from, to) = ((b.partition, i64::MIN), (b.partition, b.last));
    let keys: Vec<_> = pending.range(from..=to).map(|(k, _)| *k).collect();
    for k in keys {
        if let Some((stamps, received_us)) = pending.remove(&k) {
            // an event that an earlier batch's re-read left behind is dropped with the rest
            if k.1 >= b.first {
                stages::record_durable(&stamps, received_us, durable_us);
            }
        }
    }
    // puts made: a batch re-put after an offset-commit failure is counted again, so this errs high
    metrics::counter!("hptp_archiver_objects_total").increment(1);
    metrics::counter!("hptp_archiver_bytes_total").increment(size);
    tracing::debug!(%path, rows = b.rows.len(), "written");
    let next = BTreeMap::from([(b.partition, b.last + 1)]);
    let committing = Instant::now();
    commit(consumer, &next);
    stage("commit", committing.elapsed());
    committed.extend(next);

    metrics::counter!("hptp_archiver_events_total").increment(b.rows.len() as u64);
    Ok(())
}

/// Commit `offsets` synchronously. A failure is only logged: the files are written, and at
/// worst their events are written again.
fn commit(consumer: &StreamConsumer, offsets: &BTreeMap<i32, i64>) {
    let mut tpl = TopicPartitionList::new();
    for (&p, &o) in offsets {
        if let Err(e) = tpl.add_partition_offset(TOPIC, p, Offset::Offset(o)) {
            tracing::warn!(partition = p, error = %e, "commit");
            return;
        }
    }
    if let Err(e) = consumer.commit(&tpl, CommitMode::Sync) {
        tracing::warn!(?offsets, error = %e, "commit failed");
    }
}

/// After an error that ends the run: `Lost` for the first partition whose committed offset is
/// below what Kafka still has, or else the error itself.
fn stopped(consumer: &StreamConsumer, partitions: i32, e: KafkaError) -> ArchiveError {
    let Ok(committed) = committed_offsets(consumer, partitions) else {
        return ArchiveError::Kafka(e);
    };
    for (p, c) in committed {
        if let (Some(c), Ok(low)) = (c, low_watermark(consumer, p))
            && c < low
        {
            return ArchiveError::Lost {
                partition: p,
                committed: c,
                earliest: low,
            };
        }
    }
    ArchiveError::Kafka(e)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_commit_at_or_above_the_earliest_offset_starts_there() {
        for (c, low) in [(10, 10), (10, 3), (0, 0)] {
            assert_eq!(
                start_offset(1, Some(c), low, false).unwrap(),
                Start {
                    offset: c,
                    commit_now: false
                }
            );
        }
    }

    #[test]
    fn a_commit_below_the_earliest_offset_is_lost() {
        let e = start_offset(2, Some(4), 9, false).unwrap_err();
        assert!(matches!(
            e,
            ArchiveError::Lost {
                partition: 2,
                committed: 4,
                earliest: 9
            }
        ));
        assert!(e.to_string().contains("offsets 4 to 8"), "{e}");
    }

    #[test]
    fn the_first_start_begins_at_the_earliest_offset_and_commits_it() {
        assert_eq!(
            start_offset(0, None, 7, true).unwrap(),
            Start {
                offset: 7,
                commit_now: true
            }
        );
    }

    #[test]
    fn no_commit_with_files_in_the_archive_is_no_offset() {
        assert!(matches!(
            start_offset(1, None, 0, false),
            Err(ArchiveError::NoOffset { partition: 1 })
        ));
    }

    #[test]
    fn only_a_reset_and_fatal_errors_end_the_run() {
        use RDKafkaErrorCode::*;
        assert!(classify(&KafkaError::MessageConsumption(AutoOffsetReset)));
        assert!(classify(&KafkaError::MessageConsumptionFatal(Fatal)));
        assert!(!classify(&KafkaError::MessageConsumption(AllBrokersDown)));
        assert!(!classify(&KafkaError::PartitionEOF(0)));
    }
}
