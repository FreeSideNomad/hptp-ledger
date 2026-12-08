//! The GL's errors. Every one but `Payload` stops the process (a ledger read error is handled
//! where it happens, as a failed repair).
use jiff::civil::Date;
use std::fmt;

#[derive(Debug)]
pub enum GlError {
    /// No mapping rule in effect for a posting type of a product on a day.
    NoRule {
        product: String,
        posting_type: String,
        booking_date: Option<Date>,
    },
    /// An event type the GL does not know: it cannot tell whether it moves money.
    UnknownEventType(String),
    /// A posting event whose payload lacks a field, or has one of the wrong type.
    Payload {
        field: &'static str,
        detail: String,
    },
    /// An amount with more than 10 decimals.
    Precision(String),
    /// The rules file.
    Rules(String),
    Db(tokio_postgres::Error),
    Kafka(rdkafka::error::KafkaError),
    Store(String),
    Ledger(ledger::LedgerError),
    Config(String),
    /// Another GL holds the database's lock.
    Busy,
}

impl fmt::Display for GlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            GlError::NoRule {
                product,
                posting_type,
                booking_date,
            } => {
                write!(f, "no mapping rule for {product} {posting_type}")?;
                match booking_date {
                    Some(d) => write!(f, " in effect on {d}"),
                    None => Ok(()),
                }
            }
            GlError::UnknownEventType(t) => write!(f, "unknown event type {t}"),
            GlError::Payload { field, detail } => write!(f, "payload field {field}: {detail}"),
            GlError::Precision(a) => write!(f, "amount {a} has more than 10 decimals"),
            GlError::Rules(e) => write!(f, "rules: {e}"),
            GlError::Db(e) => write!(f, "GL database: {e}"),
            GlError::Kafka(e) => write!(f, "Kafka: {e}"),
            GlError::Store(e) => write!(f, "object storage: {e}"),
            GlError::Ledger(e) => write!(f, "ledger: {e}"),
            GlError::Config(e) => write!(f, "settings: {e}"),
            GlError::Busy => write!(f, "another GL holds the database's lock"),
        }
    }
}

impl std::error::Error for GlError {}

impl From<tokio_postgres::Error> for GlError {
    fn from(e: tokio_postgres::Error) -> Self {
        GlError::Db(e)
    }
}

impl From<rdkafka::error::KafkaError> for GlError {
    fn from(e: rdkafka::error::KafkaError) -> Self {
        GlError::Kafka(e)
    }
}

impl From<object_store::Error> for GlError {
    fn from(e: object_store::Error) -> Self {
        GlError::Store(e.to_string())
    }
}

impl From<ledger::LedgerError> for GlError {
    fn from(e: ledger::LedgerError) -> Self {
        GlError::Ledger(e)
    }
}
