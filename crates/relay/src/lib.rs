//! The outbox relay: publishes the ledger's outbox rows to Kafka, keyed by account id.
pub mod config;
pub mod db;
pub mod kafka;
pub mod outbox;
