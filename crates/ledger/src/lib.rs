//! The ledger core: accounts, transactions, the pending day-end and the roll, on PostgreSQL.
//! Plan: docs/superpowers/plans/2026-12-06-02-ledger-core.md in the research repository.
pub mod catch_up;
pub mod clock;
pub mod commands;
pub mod dayend;
pub mod db;
pub mod error;
pub mod events;
pub mod faults;
pub mod forecast;
mod laps;
pub mod open;
pub mod prepared;
pub mod preview;
pub mod product;
pub mod query;
pub mod repair;
pub mod store;
pub mod testing;
pub mod view;

pub use error::LedgerError;
