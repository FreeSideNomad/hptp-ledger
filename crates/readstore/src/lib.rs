//! The MongoDB read store (plan 7): a consumer of `events` (contract 2) that keeps the read
//! model of the index's item 10 and repairs a diverged account from the ledger (contract 3).
pub mod body;
pub mod config;
pub mod consumer;
pub mod handler;
pub mod repair;
pub mod stamps;
pub mod store;
