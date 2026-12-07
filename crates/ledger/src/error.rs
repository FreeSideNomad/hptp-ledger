//! The one error type of the ledger.
use std::fmt;

#[derive(Debug)]
pub enum LedgerError {
    /// A database error; the transaction is rolled back.
    Db(tokio_postgres::Error),
    /// The engine failed, or stored state doesn't decode.
    Engine(String),
    /// The platform clock is unset or would move backwards.
    Clock(String),
    /// A time zone is unknown to the time-zone database.
    TimeZone(String),
    /// No such account or transit.
    NotFound(String),
    /// A command id already used for a different command.
    Conflict(String),
}

impl fmt::Display for LedgerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LedgerError::Db(e) => write!(f, "database: {e}"),
            LedgerError::Engine(m) => write!(f, "engine: {m}"),
            LedgerError::Clock(m) => write!(f, "clock: {m}"),
            LedgerError::TimeZone(m) => write!(f, "time zone: {m}"),
            LedgerError::NotFound(m) => write!(f, "not found: {m}"),
            LedgerError::Conflict(m) => write!(f, "conflict: {m}"),
        }
    }
}

impl std::error::Error for LedgerError {}

impl From<tokio_postgres::Error> for LedgerError {
    fn from(e: tokio_postgres::Error) -> Self {
        LedgerError::Db(e)
    }
}

impl From<transaction_rules::Error> for LedgerError {
    fn from(e: transaction_rules::Error) -> Self {
        LedgerError::Engine(e.message().to_string())
    }
}

impl From<serde_json::Error> for LedgerError {
    fn from(e: serde_json::Error) -> Self {
        LedgerError::Engine(e.to_string())
    }
}
