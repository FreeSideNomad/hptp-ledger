//! Reconciliation (plan 9): every account's positions recomputed from its postings, each transit
//! day totalled and compared with the ledger's read, and the day-end report written once.
pub mod adapters;
pub mod audit;
pub mod check;
pub mod config;
pub mod error;
pub mod posting;
pub mod profile;
pub mod reader;
pub mod report;
pub mod rules;
pub mod runner;
pub mod stamps;
pub mod state;
pub mod store;
