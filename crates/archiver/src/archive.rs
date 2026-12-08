//! The loop: read every partition of `events`, batch, write each batch with one `PUT`, and
//! commit a partition's offset only after its file is stored.
use rdkafka::error::KafkaError;
use rdkafka::types::RDKafkaErrorCode;
use std::fmt;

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
