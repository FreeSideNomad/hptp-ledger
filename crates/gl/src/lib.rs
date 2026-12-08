//! The GL consumer (plan 8): reads the ledger's events, keeps each account's completeness with
//! the `completeness` library, maps postings to debit and credit GL accounts with versioned
//! rules, and writes each transit's complete days as Parquet files and a manifest.
pub mod days;
pub mod error;
pub mod files;
pub mod line;
pub mod rules;

pub use error::GlError;
