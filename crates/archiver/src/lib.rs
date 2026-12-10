//! The event archiver (plan 6): every message of the Kafka topic `events`, written to object
//! storage as Parquet, the envelope as typed columns and the payload byte for byte.
//!
//! # Reading the archive
//!
//! The archive is a copy of the topic, not of the ledger. Readers apply three rules, which
//! [`audit::resolve`] implements:
//! - rows with the same `(kafka_partition, kafka_offset)` are one Kafka record archived twice
//!   (a re-read after a crash): keep one;
//! - rows with the same `(event_id, hash)` are one event Kafka holds twice (contract 2's
//!   duplicates): keep one;
//! - a row of version v whose `hash` differs from an earlier-offset row of the same account and
//!   version is a rewrite: it supersedes every earlier-offset row of that account at version v
//!   or above. Both copies stay in the archive, each identified by its `hash`.
//!
//! A rewrite that is still an account's last event cannot be seen here: only the ledger's read
//! (contract 3) or the account's next event shows it. [`audit::check`] finds gaps, rewrites and
//! broken links.
pub mod archive;
pub mod audit;
pub mod batch;
pub mod config;
pub mod connect;
pub mod event;
pub mod file;
pub mod stamps;
#[cfg(feature = "testing")]
pub mod testing;
