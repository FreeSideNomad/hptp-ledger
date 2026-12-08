//! The typed body of each event type the read store keeps, parsed strictly: every field is
//! required, and the nullable ones must still be present (LedgerTM lessons, addition 1).
use jiff::civil::Date;
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer};
use std::collections::BTreeMap;
use std::fmt;
use uuid::Uuid;

/// The positions the read store reports (index, item 10): not `accrued`, nor the internal
/// `min_monthly_balance`.
pub const REPORTABLE_POSITIONS: [&str; 5] = [
    "balance",
    "interest_paid",
    "tax_withheld",
    "fees_charged",
    "fees_waived",
];

/// A body the read store cannot read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BodyError(pub String);

impl fmt::Display for BodyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for BodyError {}

/// A nullable field that must be present: serde reads a missing `Option` as `None` unless it is
/// deserialised with a function of its own.
fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<Option<T>, D::Error> {
    Option::<T>::deserialize(d)
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Opened {
    pub event_id: String,
    pub product: String,
    pub product_version: i32,
    pub opened_on: Date,
    pub txn_id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Posting {
    pub event_id: String,
    pub value_date: Date,
    pub posting_type: String,
    pub amount: Decimal,
    pub adjustment: bool,
    pub sequence: i64,
    #[serde(deserialize_with = "present")]
    pub parent_sequence: Option<i64>,
    #[serde(deserialize_with = "present")]
    pub txn_id: Option<Uuid>,
    /// For `month_end_adjusted` only, where it is required: the item adjusted.
    #[serde(skip)]
    pub item: Option<String>,
    /// For `month_end_adjusted` only, where it is required: `YYYY-MM`.
    #[serde(skip)]
    pub month: Option<String>,
}

#[derive(Deserialize)]
struct MonthEnd {
    item: String,
    month: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Rejected {
    pub event_id: String,
    pub txn_id: Uuid,
    pub posting_type: String,
    pub amount: Decimal,
    pub value_date: Date,
    pub reason: String,
    pub rule: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct DayClosed {
    pub event_id: String,
    pub day: Date,
    /// Every position, by name; each reportable one is required.
    pub positions: BTreeMap<String, Decimal>,
    pub late: bool,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct DayEndFailed {
    pub event_id: String,
    pub day: Date,
    pub since: Date,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Body {
    Opened(Opened),
    Posting(Posting),
    Rejected(Rejected),
    DayClosed(DayClosed),
    DayEndFailed(DayEndFailed),
}

const POSTING_TYPES: [&str; 9] = [
    "deposited",
    "withdrawn",
    "interest_accrued",
    "interest_adjusted",
    "interest_capitalised",
    "tax_withheld",
    "fee_charged",
    "fee_waived",
    "month_end_adjusted",
];

/// The body of an event of `event_type` from its bytes. An unknown type, or a field missing or
/// of the wrong type, is an error naming it.
pub fn parse(event_type: &str, bytes: &[u8]) -> Result<Body, BodyError> {
    fn read<'a, T: Deserialize<'a>>(t: &str, bytes: &'a [u8]) -> Result<T, BodyError> {
        serde_json::from_slice(bytes).map_err(|e| BodyError(format!("{t}: {e}")))
    }
    Ok(match event_type {
        "account_opened" => Body::Opened(read(event_type, bytes)?),
        "transaction_rejected" => Body::Rejected(read(event_type, bytes)?),
        "day_closed" => {
            let c: DayClosed = read(event_type, bytes)?;
            if let Some(p) = REPORTABLE_POSITIONS
                .iter()
                .find(|p| !c.positions.contains_key(**p))
            {
                return Err(BodyError(format!("day_closed: missing position `{p}`")));
            }
            Body::DayClosed(c)
        }
        "day_end_failed" => Body::DayEndFailed(read(event_type, bytes)?),
        t if POSTING_TYPES.contains(&t) => {
            let mut p: Posting = read(t, bytes)?;
            if t == "month_end_adjusted" {
                let m: MonthEnd = read(t, bytes)?;
                p.item = Some(m.item);
                p.month = Some(m.month);
            }
            Body::Posting(p)
        }
        other => return Err(BodyError(format!("unknown event type {other}"))),
    })
}

/// The posting types the read store keeps, with or without `adjustment` (contract 5): those
/// that move the balance.
pub const KEPT_POSTING_TYPES: [&str; 5] = [
    "deposit",
    "withdrawal",
    "capitalise",
    "withholding_tax",
    "fee",
];

/// The posting type an event (or a `month_end_adjusted` item) is named for.
fn posting_type(event_type: &str) -> Option<&'static str> {
    Some(match event_type {
        "deposited" => "deposit",
        "withdrawn" => "withdrawal",
        "interest_accrued" | "interest_adjusted" => "accrual",
        "interest_capitalised" => "capitalise",
        "tax_withheld" => "withholding_tax",
        "fee_charged" => "fee",
        "fee_waived" => "fee_waived",
        _ => return None,
    })
}

/// Whether a posting event is of a type in [`KEPT_POSTING_TYPES`]: the read store keeps only
/// those postings.
pub fn balance_affecting(event_type: &str, item: Option<&str>) -> bool {
    let named = match event_type {
        "month_end_adjusted" => item,
        t => Some(t),
    };
    named
        .and_then(posting_type)
        .is_some_and(|t| KEPT_POSTING_TYPES.contains(&t))
}
