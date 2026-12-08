//! The walking skeleton (plan 5s): a bare consumer that checks the event chain and repairs a
//! diverged account from the ledger, and a reconciliation stub. Not a consumer to deploy: it
//! keeps its state in memory and stores no offsets. Plan 7's completeness library replaces
//! `chain`, and plan 9 replaces `recon`.
pub mod chain;
pub mod consumer;
pub mod recon;

use std::fmt;

/// Any failure of the skeleton, as text: it is test code's error, not an API.
#[derive(Debug)]
pub struct Error(pub String);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

macro_rules! from_error {
    ($($t:ty),*) => {$(
        impl From<$t> for Error {
            fn from(e: $t) -> Self {
                Error(e.to_string())
            }
        }
    )*};
}
from_error!(
    ledger::LedgerError,
    tokio_postgres::Error,
    rdkafka::error::KafkaError,
    serde_json::Error,
    std::num::ParseIntError
);
