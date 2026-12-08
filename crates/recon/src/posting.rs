//! The payload fields reconciliation reads from an event, or from a snapshot posting.
//!
//! Parsing is strict (LedgerTM lessons, addition 1): every field read is required, and a missing
//! or null field is [`ReconError::Malformed`], never a default. No field here is `Option`: none
//! that reconciliation reads may be null under contract 1.
use crate::error::ReconError;
use jiff::civil::Date;
use ledger::repair::SnapshotPosting;
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The event types of postings (`ledger::events::posting_event_type`).
const POSTING_EVENTS: [&str; 9] = [
    "deposited",
    "withdrawn",
    "interest_accrued",
    "interest_capitalised",
    "tax_withheld",
    "fee_charged",
    "fee_waived",
    "interest_adjusted",
    "month_end_adjusted",
];

/// One posting, as an event or a snapshot carries it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Posting {
    pub sequence: i64,
    pub booking_date: Date,
    pub value_date: Date,
    pub posting_type: String,
    pub adjustment: bool,
    pub amount: Decimal,
}

/// A report line's key.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct LineKey {
    pub posting_type: String,
    pub adjustment: bool,
    pub value_date: Date,
}

impl Posting {
    /// The posting of a posting event; `None` for any other event.
    pub fn from_event(bytes: &[u8]) -> Result<Option<Posting>, ReconError> {
        Ok(match Payload::parse(bytes)? {
            Payload::Posting(p) => Some(p),
            _ => None,
        })
    }

    pub fn from_snapshot(s: &SnapshotPosting) -> Posting {
        Posting {
            sequence: s.sequence,
            booking_date: s.booking_date,
            value_date: s.value_date,
            posting_type: s.posting_type.clone(),
            adjustment: s.adjustment,
            amount: s.amount,
        }
    }

    pub fn line(&self) -> LineKey {
        LineKey {
            posting_type: self.posting_type.clone(),
            adjustment: self.adjustment,
            value_date: self.value_date,
        }
    }
}

/// What reconciliation reads from an event's payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Payload {
    Posting(Posting),
    DayClosed {
        day: Date,
        positions: BTreeMap<String, Decimal>,
    },
    Rejected {
        booking_date: Date,
        reason: String,
    },
    /// Every other event type: completeness reads what it needs itself.
    Other,
}

#[derive(Deserialize)]
struct EventType {
    event_type: String,
}

#[derive(Deserialize)]
struct DayClosed {
    day: Date,
    positions: BTreeMap<String, Decimal>,
}

#[derive(Deserialize)]
struct Rejected {
    booking_date: Date,
    reason: String,
}

fn strict<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, ReconError> {
    serde_json::from_slice(bytes).map_err(|e| ReconError::Malformed(e.to_string()))
}

impl Payload {
    pub fn parse(bytes: &[u8]) -> Result<Payload, ReconError> {
        let EventType { event_type } = strict(bytes)?;
        Ok(match event_type.as_str() {
            t if POSTING_EVENTS.contains(&t) => Payload::Posting(strict(bytes)?),
            "day_closed" => {
                let d: DayClosed = strict(bytes)?;
                Payload::DayClosed {
                    day: d.day,
                    positions: d.positions,
                }
            }
            "transaction_rejected" => {
                let r: Rejected = strict(bytes)?;
                Payload::Rejected {
                    booking_date: r.booking_date,
                    reason: r.reason,
                }
            }
            _ => Payload::Other,
        })
    }
}
