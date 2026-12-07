//! The outbox relay: publishes the ledger's outbox rows to Kafka, keyed by account id.
//! Plan: docs/superpowers/plans/2026-12-07-05-outbox-relay.md in the research repository.
pub mod config;
pub mod db;
pub mod kafka;
pub mod outbox;
pub mod worker;
