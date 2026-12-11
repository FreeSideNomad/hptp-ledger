//! Reconciliation's errors.
use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReconError {
    /// The account's product is not among those reconciliation runs.
    UnknownProduct(String),
    /// A posting type the account's product has no non-internal type for.
    UnknownPostingType(String),
    /// An event's payload is missing a field reconciliation reads, or has one of the wrong type.
    Malformed(String),
    Ledger(String),
    /// A read-store document or a GL file that recon cannot read as the stores write them.
    Data(String),
    Kafka(String),
    Store(String),
    /// A setting missing or not readable.
    Config(String),
    /// Another recon holds the single-writer lock.
    Busy,
    /// The lock's connection is gone: another recon may take the lock, so this one stops.
    LockLost(String),
}

impl fmt::Display for ReconError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReconError::UnknownProduct(s) => write!(f, "unknown product {s}"),
            ReconError::UnknownPostingType(s) => write!(f, "unknown posting type {s}"),
            ReconError::Malformed(s) => write!(f, "malformed event: {s}"),
            ReconError::Ledger(s) => write!(f, "ledger: {s}"),
            ReconError::Data(s) => write!(f, "data: {s}"),
            ReconError::Kafka(s) => write!(f, "kafka: {s}"),
            ReconError::Store(s) => write!(f, "store: {s}"),
            ReconError::Config(s) => write!(f, "config: {s}"),
            ReconError::Busy => write!(f, "another recon holds the lock"),
            ReconError::LockLost(s) => write!(f, "the lock's connection is lost: {s}"),
        }
    }
}

impl std::error::Error for ReconError {}
