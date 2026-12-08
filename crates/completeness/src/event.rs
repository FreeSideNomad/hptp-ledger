//! An event as a consumer reads it (contract 4, "Events").
use jiff::Timestamp;
use jiff::civil::Date;
use serde_json::{Map, Value};
use std::fmt;

/// What an event means for completeness.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Signal {
    /// `account_opened`.
    Opened {
        opened_on: Date,
        product: String,
        product_version: i32,
    },
    /// `day_closed`.
    DayClosed { day: Date },
    /// `day_end_failed`: every day through `day` is announced failed; `since` is the first day
    /// the account has not closed.
    DayEndFailed { day: Date, since: Date },
    /// `account_closed`.
    Closed,
    /// Every other type, known or not.
    Other,
}

/// One event: its envelope, the hash of its bytes, and its signal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    pub account_id: i64,
    pub transit_id: i32,
    pub version: i64,
    pub event_type: String,
    pub booking_date: Date,
    pub recorded_at: Timestamp,
    /// `None` when the field is missing or null.
    pub prev_hash: Option<String>,
    /// `ledger::events::hash` of the bytes parsed.
    pub hash: String,
    pub signal: Signal,
}

/// Bytes that are not an event: `field` names the field missing or of the wrong type, `None`
/// when the bytes are not one UTF-8 JSON object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Malformed {
    pub field: Option<&'static str>,
    pub detail: String,
}

impl fmt::Display for Malformed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.field {
            Some(field) => write!(f, "malformed event, field {field}: {}", self.detail),
            None => write!(f, "malformed event: {}", self.detail),
        }
    }
}

impl std::error::Error for Malformed {}

fn bad(field: &'static str, detail: impl Into<String>) -> Malformed {
    Malformed {
        field: Some(field),
        detail: detail.into(),
    }
}

/// Every field read is required: a missing or null field is an error, never a default.
fn get<'a>(m: &'a Map<String, Value>, field: &'static str) -> Result<&'a Value, Malformed> {
    match m.get(field) {
        None | Some(Value::Null) => Err(bad(field, "missing")),
        Some(v) => Ok(v),
    }
}

fn int(m: &Map<String, Value>, field: &'static str) -> Result<i64, Malformed> {
    get(m, field)?
        .as_i64()
        .ok_or_else(|| bad(field, "not an integer"))
}

fn int32(m: &Map<String, Value>, field: &'static str) -> Result<i32, Malformed> {
    i32::try_from(int(m, field)?).map_err(|_| bad(field, "out of range"))
}

fn text<'a>(m: &'a Map<String, Value>, field: &'static str) -> Result<&'a str, Malformed> {
    get(m, field)?
        .as_str()
        .ok_or_else(|| bad(field, "not a string"))
}

fn date(m: &Map<String, Value>, field: &'static str) -> Result<Date, Malformed> {
    text(m, field)?
        .parse()
        .map_err(|e: jiff::Error| bad(field, e.to_string()))
}

impl Event {
    /// Parse a Kafka message value (contract 2) and hash the same bytes (contract 1).
    pub fn parse(bytes: &[u8]) -> Result<Event, Malformed> {
        let whole = |detail: String| Malformed {
            field: None,
            detail,
        };
        let s = std::str::from_utf8(bytes).map_err(|e| whole(e.to_string()))?;
        let m = match serde_json::from_str::<Value>(s).map_err(|e| whole(e.to_string()))? {
            Value::Object(m) => m,
            _ => return Err(whole("not a JSON object".into())),
        };
        let event_type = text(&m, "event_type")?.to_string();
        let prev_hash = match m.get("prev_hash") {
            None | Some(Value::Null) => None,
            Some(Value::String(h)) => Some(h.clone()),
            Some(_) => return Err(bad("prev_hash", "not a string or null")),
        };
        let signal = match event_type.as_str() {
            "account_opened" => Signal::Opened {
                opened_on: date(&m, "opened_on")?,
                product: text(&m, "product")?.to_string(),
                product_version: int32(&m, "product_version")?,
            },
            "day_closed" => Signal::DayClosed {
                day: date(&m, "day")?,
            },
            "day_end_failed" => Signal::DayEndFailed {
                day: date(&m, "day")?,
                since: date(&m, "since")?,
            },
            "account_closed" => Signal::Closed,
            _ => Signal::Other,
        };
        Ok(Event {
            account_id: int(&m, "account_id")?,
            transit_id: int32(&m, "transit_id")?,
            version: int(&m, "version")?,
            booking_date: date(&m, "booking_date")?,
            recorded_at: text(&m, "recorded_at")?
                .parse()
                .map_err(|e: jiff::Error| bad("recorded_at", e.to_string()))?,
            event_type,
            prev_hash,
            hash: ledger::events::hash(bytes),
            signal,
        })
    }
}
