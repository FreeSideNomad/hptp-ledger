//! `Event::parse` (contract 4, "Events").
mod support;

use completeness::{Event, Signal};
use serde_json::json;
use support::*;

fn signal(e: Ev) -> Signal {
    e.event().signal
}

#[test]
fn each_event_type_parses_to_its_signal() {
    assert_eq!(
        signal(opened(1)),
        Signal::Opened {
            opened_on: d("2027-01-01"),
            product: "savings".into(),
            product_version: 2,
        }
    );
    assert_eq!(
        signal(day_closed(2, "2027-01-03")),
        Signal::DayClosed {
            day: d("2027-01-03")
        }
    );
    assert_eq!(
        signal(day_end_failed(2, "2027-01-03", "2027-01-02")),
        Signal::DayEndFailed {
            day: d("2027-01-03"),
            since: d("2027-01-02"),
        }
    );
    assert_eq!(signal(Ev::new(2, "account_closed")), Signal::Closed);
    assert_eq!(signal(deposit(2)), Signal::Other);
    assert_eq!(signal(Ev::new(2, "interest_rebated")), Signal::Other);
}

#[test]
fn the_envelope_is_read() {
    let e = deposit(5).prev("abc").transit(3).on("2027-01-05").event();
    assert_eq!(e.account_id, ACCOUNT);
    assert_eq!(e.transit_id, 3);
    assert_eq!(e.version, 5);
    assert_eq!(e.event_type, "deposited");
    assert_eq!(e.booking_date, d("2027-01-05"));
    assert_eq!(e.recorded_at, ts("2027-01-04T10:00:00Z"));
    assert_eq!(e.prev_hash.as_deref(), Some("abc"));
}

#[test]
fn a_missing_prev_hash_and_a_null_one_are_both_none() {
    assert_eq!(deposit(2).event().prev_hash, None);
    assert_eq!(deposit(2).without("prev_hash").event().prev_hash, None);
}

#[test]
fn the_hash_is_the_ledgers_hash_of_the_bytes_given() {
    let bytes = deposit(2).bytes();
    assert_eq!(
        Event::parse(&bytes).unwrap().hash,
        ledger::events::hash(&bytes)
    );
    let a = br#"{"account_id":7,"transit_id":1,"version":1,"event_type":"x","booking_date":"2027-01-04","recorded_at":"2027-01-04T10:00:00Z"}"#;
    let b = br#"{"transit_id":1,"account_id":7,"version":1,"event_type":"x","booking_date":"2027-01-04","recorded_at":"2027-01-04T10:00:00Z"}"#;
    assert_ne!(Event::parse(a).unwrap().hash, Event::parse(b).unwrap().hash);
}

/// Strict parsing (LedgerTM lessons, addition 1): every field the library reads is required,
/// and a missing one is an error naming it, never a default. Only `prev_hash` may be missing.
#[test]
fn every_required_field_removed_is_an_error() {
    let envelope = [
        "account_id",
        "transit_id",
        "version",
        "event_type",
        "booking_date",
        "recorded_at",
    ];
    for f in envelope {
        assert_eq!(field(&deposit(2).without(f).bytes()), Some(f), "{f}");
    }
    for f in ["opened_on", "product", "product_version"] {
        assert_eq!(field(&opened(1).without(f).bytes()), Some(f), "{f}");
    }
    assert_eq!(
        field(&day_closed(2, "2027-01-03").without("day").bytes()),
        Some("day")
    );
    for f in ["day", "since"] {
        let e = day_end_failed(2, "2027-01-03", "2027-01-02").without(f);
        assert_eq!(field(&e.bytes()), Some(f), "{f}");
    }
    for f in envelope {
        let e = deposit(2).set(f, serde_json::Value::Null);
        assert_eq!(field(&e.bytes()), Some(f), "{f} null");
    }
}

fn field(bytes: &[u8]) -> Option<&'static str> {
    Event::parse(bytes).unwrap_err().field
}

#[test]
fn malformed_names_its_field() {
    assert_eq!(field(b"not json"), None);
    assert_eq!(field(b"[1, 2]"), None);
    assert_eq!(field(&[0xff, 0xfe]), None);
    assert_eq!(
        field(&deposit(2).without("version").bytes()),
        Some("version")
    );
    assert_eq!(
        field(&deposit(2).set("version", json!("2")).bytes()),
        Some("version")
    );
    assert_eq!(
        field(&deposit(2).without("booking_date").bytes()),
        Some("booking_date")
    );
    assert_eq!(
        field(&deposit(2).set("prev_hash", json!(5)).bytes()),
        Some("prev_hash")
    );
    assert_eq!(
        field(&day_closed(2, "2027-01-03").without("day").bytes()),
        Some("day")
    );
    assert_eq!(
        field(
            &day_end_failed(2, "2027-01-03", "2027-01-02")
                .without("since")
                .bytes()
        ),
        Some("since")
    );
    assert_eq!(
        field(&opened(1).without("opened_on").bytes()),
        Some("opened_on")
    );
    assert_eq!(
        field(&opened(1).set("product_version", json!("two")).bytes()),
        Some("product_version")
    );
}
