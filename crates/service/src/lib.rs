//! The ledger service: the command API, the operator API, the batch workers and the roll-in
//! sweep, run in one process (`all`, `app::serve`) or split by role (`roles`).
pub mod app;
pub mod batch;
pub mod config;
pub mod db;
pub mod health;
pub mod metrics;
pub mod operator;
pub mod roles;
pub mod schema;
pub mod shutdown;
pub mod sweep;
pub mod workers;
