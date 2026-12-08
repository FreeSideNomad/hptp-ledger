mod support;

use ledger::events::{AccountEvents, posting_event_type};
use rust_decimal_macros::dec;
use serde_json::json;
use support::d;
use transaction_rules::Transaction;
use uuid::Uuid;

/// The event a row holds, parsed. Its bytes are the ledger's one serialisation of it.
fn payload(row: &ledger::events::OutboxRow) -> serde_json::Value {
    let v: serde_json::Value = serde_json::from_str(&row.payload).unwrap();
    assert_eq!(serde_json::to_string(&v).unwrap(), row.payload);
    v
}

fn recorded() -> jiff::Timestamp {
    "2027-01-01T17:00:00Z".parse().unwrap()
}

#[test]
fn posting_types_map_to_event_types() {
    let cases = [
        ("deposit", false, ("deposited", None)),
        ("withdrawal", false, ("withdrawn", None)),
        ("accrual", false, ("interest_accrued", None)),
        ("accrual", true, ("interest_adjusted", None)),
        ("capitalise", false, ("interest_capitalised", None)),
        (
            "capitalise",
            true,
            ("month_end_adjusted", Some("interest_capitalised")),
        ),
        (
            "withholding_tax",
            true,
            ("month_end_adjusted", Some("tax_withheld")),
        ),
        ("fee", false, ("fee_charged", None)),
        ("fee", true, ("month_end_adjusted", Some("fee_charged"))),
        (
            "fee_waived",
            true,
            ("month_end_adjusted", Some("fee_waived")),
        ),
    ];
    for (name, adjustment, expected) in cases {
        assert_eq!(
            posting_event_type(name, adjustment).unwrap(),
            expected,
            "{name}"
        );
    }
    assert!(posting_event_type("deposit", true).is_err());
    assert!(posting_event_type("lower_min", false).is_err());
}

#[test]
fn account_events_share_the_envelope_and_number_versions_from_the_last() {
    let mut ev = AccountEvents::new(7, 1, 4, None, recorded());
    ev.day_end_failed(
        d(2027, 1, 2),
        d(2027, 1, 1),
        d(2027, 1, 1),
        "division by zero",
    );
    ev.account_opened("everyday_savings", 2, d(2027, 1, 2), Uuid::nil());
    assert_eq!(ev.version(), 6);
    assert_eq!(ev.rows[0].event_id, "7:5");
    assert_eq!((ev.rows[0].account_id, ev.rows[0].transit_id), (7, 1));
    assert_eq!(
        payload(&ev.rows[0]),
        json!({
            "event_id": "7:5", "event_type": "day_end_failed", "account_id": 7, "transit_id": 1,
            "version": 5, "booking_date": "2027-01-02", "recorded_at": "2027-01-01T17:00:00Z",
            "day": "2027-01-01", "since": "2027-01-01", "reason": "division by zero",
            "prev_hash": null,
        })
    );
    assert_eq!(payload(&ev.rows[1])["product_version"], 2);
    assert_eq!(payload(&ev.rows[1])["opened_on"], "2027-01-02");
    assert_eq!(payload(&ev.rows[1])["txn_id"], Uuid::nil().to_string());
}

#[test]
fn posting_events_carry_the_posting_fields() {
    let rt = support::v2();
    let types = &rt.product().transaction_types;
    let ty = |n: &str| types.iter().position(|t| t.name == n).unwrap() as u16;
    let txn = Uuid::nil();
    let mut ev = AccountEvents::new(7, 1, 0, None, recorded());
    let postings = [
        Transaction {
            value_date: d(2027, 1, 30),
            transaction_type: ty("deposit"),
            amount: dec!(1000.00),
            sequence: 40,
            ..Default::default()
        },
        Transaction {
            value_date: d(2027, 1, 31),
            transaction_type: ty("fee"),
            amount: dec!(-5.00),
            system_generated: true,
            sequence: 41,
            parent: Some(40),
            adjustment: true,
            ..Default::default()
        },
    ];
    ev.postings(rt.product(), d(2027, 2, 2), Some(txn), &postings)
        .unwrap();
    let p = &payload(&ev.rows[0]);
    assert_eq!(p["event_type"], "deposited");
    assert_eq!(p["amount"], "1000.00");
    assert_eq!(p["sequence"], 40);
    assert_eq!(p["parent_sequence"], serde_json::Value::Null);
    assert_eq!(p["txn_id"], json!(txn));
    assert!(p.get("item").is_none());
    let p = &payload(&ev.rows[1]);
    assert_eq!(p["event_type"], "month_end_adjusted");
    assert_eq!(
        (p["item"].as_str(), p["month"].as_str()),
        (Some("fee_charged"), Some("2027-01"))
    );
    assert_eq!(
        (p["amount"].as_str(), p["adjustment"].as_bool()),
        (Some("-5.00"), Some(true))
    );
    assert_eq!(p["parent_sequence"], 40);
    assert_eq!(p["booking_date"], "2027-02-02");
}

#[test]
fn day_closed_names_every_position_and_rejections_carry_the_rule() {
    let rt = support::v2();
    let n = rt.product().positions.len();
    let mut ev = AccountEvents::new(7, 1, 0, None, recorded());
    let positions: Vec<_> = (0..n)
        .map(|i| rust_decimal::Decimal::from(i as i64))
        .collect();
    ev.day_closed(
        rt.product(),
        d(2027, 1, 1),
        d(2027, 1, 1),
        &positions,
        false,
    );
    ev.rejected(
        d(2027, 1, 1),
        Uuid::nil(),
        "withdrawal",
        dec!(10.00),
        d(2027, 1, 1),
        "insufficient_funds",
        "no_overdraft",
    );
    let p = &payload(&ev.rows[0]);
    assert_eq!(p["positions"].as_object().unwrap().len(), n);
    assert_eq!(p["positions"]["balance"], "0");
    assert_eq!(p["positions"]["min_monthly_balance"], "6");
    assert_eq!(
        (p["day"].as_str(), p["late"].as_bool()),
        (Some("2027-01-01"), Some(false))
    );
    let p = &payload(&ev.rows[1]);
    assert_eq!(p["event_type"], "transaction_rejected");
    assert_eq!(
        (p["reason"].as_str(), p["rule"].as_str()),
        (Some("insufficient_funds"), Some("no_overdraft"))
    );
    assert_eq!(p["amount"], "10.00");
}

/// SHA-256 in lowercase hex: the published test vector for "abc".
#[test]
fn hash_is_sha256_in_lowercase_hex() {
    assert_eq!(
        ledger::events::hash(b"abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}

/// From an account with no hash, the first event has `prev_hash` null; each next event's
/// `prev_hash` is the hash of the previous row's bytes; `last_hash` is the last row's hash.
#[test]
fn each_event_links_to_the_bytes_of_the_one_before() {
    let mut ev = AccountEvents::new(7, 1, 0, None, recorded());
    ev.account_opened("everyday_savings", 2, d(2027, 1, 2), Uuid::nil());
    ev.day_end_failed(d(2027, 1, 2), d(2027, 1, 1), d(2027, 1, 1), "x");
    ev.day_end_failed(d(2027, 1, 3), d(2027, 1, 2), d(2027, 1, 1), "y");
    assert_eq!(payload(&ev.rows[0])["prev_hash"], serde_json::Value::Null);
    for w in ev.rows.windows(2) {
        assert_eq!(
            payload(&w[1])["prev_hash"],
            json!(ledger::events::hash(w[0].payload.as_bytes()))
        );
    }
    assert_eq!(
        ev.last_hash(),
        Some(ledger::events::hash(ev.rows[2].payload.as_bytes()))
    );
}

/// Events after an account's last one link to its stored hash; with no event pushed, the
/// last hash is the one given.
#[test]
fn the_first_event_links_to_the_accounts_stored_hash() {
    let stored = "ab".repeat(32);
    let ev = AccountEvents::new(7, 1, 4, Some(stored.clone()), recorded());
    assert_eq!(ev.last_hash(), Some(stored.clone()));
    let mut ev = AccountEvents::new(7, 1, 4, Some(stored.clone()), recorded());
    ev.day_end_failed(d(2027, 1, 2), d(2027, 1, 1), d(2027, 1, 1), "x");
    assert_eq!(payload(&ev.rows[0])["prev_hash"], json!(stored));
}
