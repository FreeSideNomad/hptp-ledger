//! One posting as the GL keeps it (plan 8, "A line"), built from a posting event or from a
//! repair snapshot's posting with the same result.
use crate::GlError;
use completeness::Event;
use jiff::civil::Date;
use ledger::repair::SnapshotPosting;
use rust_decimal::Decimal;
use serde_json::{Map, Value};
use uuid::Uuid;

/// The posting event types (index, "Events").
pub const POSTING_TYPES: [&str; 9] = [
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

/// The other event types the GL knows: only their completeness signal matters.
pub const OTHER_TYPES: [&str; 5] = [
    "account_opened",
    "day_closed",
    "day_end_failed",
    "account_closed",
    "transaction_rejected",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Line {
    pub account_id: i64,
    pub transit_id: i32,
    pub sequence: i64,
    pub parent_sequence: Option<i64>,
    pub booking_date: Date,
    pub value_date: Date,
    pub posting_type: String,
    pub adjustment: bool,
    /// Signed as the event's amount.
    pub amount: Decimal,
    pub txn_id: Option<Uuid>,
}

fn bad(field: &'static str, detail: impl Into<String>) -> GlError {
    GlError::Payload {
        field,
        detail: detail.into(),
    }
}

/// A field whose key must be present and whose value may not be null.
fn get<'a>(m: &'a Map<String, Value>, field: &'static str) -> Result<&'a Value, GlError> {
    match m.get(field) {
        None => Err(bad(field, "missing")),
        Some(Value::Null) => Err(bad(field, "null")),
        Some(v) => Ok(v),
    }
}

/// A field whose key must be present and whose value may be null (addition 1: a missing key
/// is an error, never `None`).
fn nullable<'a>(
    m: &'a Map<String, Value>,
    field: &'static str,
) -> Result<Option<&'a Value>, GlError> {
    match m.get(field) {
        None => Err(bad(field, "missing")),
        Some(Value::Null) => Ok(None),
        Some(v) => Ok(Some(v)),
    }
}

fn text<'a>(m: &'a Map<String, Value>, field: &'static str) -> Result<&'a str, GlError> {
    get(m, field)?
        .as_str()
        .ok_or_else(|| bad(field, "not a string"))
}

impl Line {
    /// The line of a posting event; `None` for another known type; `UnknownEventType` for a
    /// type the GL does not know. `bytes` are the bytes `e` was parsed from.
    pub fn from_event(e: &Event, bytes: &[u8]) -> Result<Option<Line>, GlError> {
        let t = e.event_type.as_str();
        if OTHER_TYPES.contains(&t) {
            return Ok(None);
        }
        if !POSTING_TYPES.contains(&t) {
            return Err(GlError::UnknownEventType(t.into()));
        }
        let m = match serde_json::from_slice::<Value>(bytes) {
            Ok(Value::Object(m)) => m,
            _ => return Err(bad("event", "not a JSON object")),
        };
        let posting_type = text(&m, "posting_type")?.to_string();
        let adjustment = get(&m, "adjustment")?
            .as_bool()
            .ok_or_else(|| bad("adjustment", "not a boolean"))?;
        match ledger::events::posting_event_type(&posting_type, adjustment) {
            Ok((event_type, _)) if event_type == t => {}
            _ => {
                return Err(bad(
                    "posting_type",
                    format!("{posting_type} (adjustment {adjustment}) is not a {t}"),
                ));
            }
        }
        let amount = text(&m, "amount")?;
        Ok(Some(Line {
            account_id: e.account_id,
            transit_id: e.transit_id,
            sequence: get(&m, "sequence")?
                .as_i64()
                .ok_or_else(|| bad("sequence", "not an integer"))?,
            parent_sequence: nullable(&m, "parent_sequence")?
                .map(|v| {
                    v.as_i64()
                        .ok_or_else(|| bad("parent_sequence", "not an integer"))
                })
                .transpose()?,
            booking_date: e.booking_date,
            value_date: text(&m, "value_date")?
                .parse()
                .map_err(|e: jiff::Error| bad("value_date", e.to_string()))?,
            posting_type,
            adjustment,
            amount: amount
                .parse()
                .map_err(|_| bad("amount", format!("{amount} is not a decimal")))?,
            txn_id: nullable(&m, "txn_id")?
                .map(|v| {
                    v.as_str()
                        .and_then(|s| s.parse().ok())
                        .ok_or_else(|| bad("txn_id", "not a UUID"))
                })
                .transpose()?,
        }))
    }

    /// The line of a repair snapshot's posting, of an account in `transit_id`.
    pub fn from_snapshot(account_id: i64, transit_id: i32, p: &SnapshotPosting) -> Line {
        Line {
            account_id,
            transit_id,
            sequence: p.sequence,
            parent_sequence: p.parent_sequence,
            booking_date: p.booking_date,
            value_date: p.value_date,
            posting_type: p.posting_type.clone(),
            adjustment: p.adjustment,
            amount: p.amount,
            txn_id: p.txn_id,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use serde_json::json;

    const TXN: &str = "0190c2a4-0000-7000-8000-000000000001";

    fn d(s: &str) -> Date {
        s.parse().unwrap()
    }

    /// The bytes of an event of account 7 in transit 1 booked on 4 January 2027, with `fields`,
    /// less the keys in `without`.
    fn bytes(event_type: &str, fields: Value, without: &[&str]) -> Vec<u8> {
        let mut m = json!({
            "event_id": "7:5", "event_type": event_type, "account_id": 7, "transit_id": 1,
            "version": 5, "booking_date": "2027-01-04", "recorded_at": "2027-01-04T10:00:00Z",
            "prev_hash": null,
        });
        let m = m.as_object_mut().unwrap();
        m.extend(fields.as_object().unwrap().clone());
        for k in without {
            m.remove(*k);
        }
        Value::Object(m.clone()).to_string().into_bytes()
    }

    fn posting(event_type: &str, posting_type: &str, adjustment: bool) -> Value {
        json!({
            "value_date": "2027-01-03", "posting_type": posting_type, "amount": "-12.50",
            "adjustment": adjustment, "sequence": 42, "parent_sequence": 40, "txn_id": TXN,
            "event": event_type,
        })
    }

    fn line_of(b: &[u8]) -> Result<Option<Line>, GlError> {
        Line::from_event(&Event::parse(b).unwrap(), b)
    }

    #[test]
    fn a_posting_event_and_its_snapshot_posting_give_equal_lines() {
        let b = bytes("deposited", posting("deposited", "deposit", false), &[]);
        let from_event = line_of(&b).unwrap().unwrap();
        let p = SnapshotPosting {
            sequence: 42,
            booking_date: d("2027-01-04"),
            value_date: d("2027-01-03"),
            posting_type: "deposit".into(),
            amount: dec!(-12.50),
            adjustment: false,
            parent_sequence: Some(40),
            txn_id: Some(TXN.parse().unwrap()),
        };
        assert_eq!(from_event, Line::from_snapshot(7, 1, &p));
    }

    #[test]
    fn adjustments_keep_their_base_posting_type() {
        let b = bytes("interest_adjusted", posting("x", "accrual", true), &[]);
        let l = line_of(&b).unwrap().unwrap();
        assert_eq!((l.posting_type.as_str(), l.adjustment), ("accrual", true));
        let mut f = posting("x", "fee", true);
        f["item"] = json!("fee_charged");
        f["month"] = json!("2027-01");
        let l = line_of(&bytes("month_end_adjusted", f, &[]))
            .unwrap()
            .unwrap();
        assert_eq!((l.posting_type.as_str(), l.adjustment), ("fee", true));
    }

    #[test]
    fn other_known_types_give_no_line_and_an_invented_type_is_unknown() {
        let opened = json!({ "product": "savings", "product_version": 2,
                             "opened_on": "2027-01-04", "txn_id": TXN });
        assert_eq!(
            line_of(&bytes("account_opened", opened, &[])).unwrap(),
            None
        );
        let closed = json!({ "day": "2027-01-04", "positions": {}, "late": false });
        assert_eq!(line_of(&bytes("day_closed", closed, &[])).unwrap(), None);
        let rejected = json!({ "txn_id": TXN, "posting_type": "withdrawal", "amount": "5",
                               "value_date": "2027-01-04", "reason": "r", "rule": "x" });
        assert_eq!(
            line_of(&bytes("transaction_rejected", rejected, &[])).unwrap(),
            None
        );
        let b = bytes("interest_invented", posting("x", "deposit", false), &[]);
        assert!(
            matches!(line_of(&b), Err(GlError::UnknownEventType(t)) if t == "interest_invented")
        );
    }

    /// Addition 1: a missing payload field is an error, never a default.
    #[test]
    fn a_missing_payload_field_is_an_error() {
        let p = || posting("deposited", "deposit", false);
        for field in [
            "amount",
            "sequence",
            "value_date",
            "posting_type",
            "adjustment",
        ] {
            let b = bytes("deposited", p(), &[field]);
            assert!(
                matches!(line_of(&b), Err(GlError::Payload { field: f, .. }) if f == field),
                "{field}"
            );
        }
        let mut null_txn = p();
        null_txn["txn_id"] = Value::Null;
        null_txn["parent_sequence"] = Value::Null;
        let l = line_of(&bytes("deposited", null_txn, &[]))
            .unwrap()
            .unwrap();
        assert_eq!((l.txn_id, l.parent_sequence), (None, None));
        for field in ["txn_id", "parent_sequence"] {
            let b = bytes("deposited", p(), &[field]);
            assert!(
                matches!(line_of(&b), Err(GlError::Payload { field: f, .. }) if f == field),
                "{field}"
            );
        }
        let mut null_amount = p();
        null_amount["amount"] = Value::Null;
        assert!(matches!(
            line_of(&bytes("deposited", null_amount, &[])),
            Err(GlError::Payload {
                field: "amount",
                ..
            })
        ));
    }

    #[test]
    fn a_posting_type_that_does_not_match_the_event_type_is_an_error() {
        let b = bytes("withdrawn", posting("x", "deposit", false), &[]);
        assert!(matches!(
            line_of(&b),
            Err(GlError::Payload {
                field: "posting_type",
                ..
            })
        ));
    }
}
