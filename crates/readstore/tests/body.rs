//! `readstore::body`: every event type the ledger writes parses strictly.
use jiff::Timestamp;
use jiff::civil::Date;
use ledger::events::AccountEvents;
use readstore::body::{self, Body};
use rust_decimal_macros::dec;
use serde_json::Value;
use transaction_rules::{AccountTypeRuntime, Transaction};

fn product() -> AccountTypeRuntime {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../products/everyday_savings.v2.json");
    ledger::product::load(&path).unwrap()
}

fn d(s: &str) -> Date {
    s.parse().unwrap()
}

fn posting(
    rt: &AccountTypeRuntime,
    name: &str,
    adjustment: bool,
    parent: Option<u64>,
) -> Transaction {
    let p = rt.product();
    Transaction {
        value_date: d("2027-01-04"),
        transaction_type: p
            .transaction_types
            .iter()
            .position(|t| t.name == name)
            .unwrap() as u16,
        amount: dec!(12.34),
        sequence: 5,
        parent,
        adjustment,
        ..Default::default()
    }
}

/// One event of each type the ledger writes, as its bytes.
fn ledger_events() -> Vec<(String, Vec<u8>)> {
    let rt = product();
    let p = rt.product();
    let mut ev = AccountEvents::new(
        7,
        1,
        0,
        None,
        "2027-01-04T10:00:00Z".parse::<Timestamp>().unwrap(),
    );
    let txn = uuid::Uuid::now_v7();
    ev.account_opened("everyday_savings", 2, d("2027-01-04"), txn);
    let postings = [
        posting(&rt, "deposit", false, None),
        posting(&rt, "withdrawal", false, None),
        posting(&rt, "accrual", false, None),
        posting(&rt, "accrual", true, Some(3)),
        posting(&rt, "capitalise", false, None),
        posting(&rt, "capitalise", true, Some(3)),
        posting(&rt, "withholding_tax", false, None),
        posting(&rt, "fee", false, None),
        posting(&rt, "fee", true, Some(3)),
        posting(&rt, "fee_waived", false, None),
    ];
    ev.postings(p, d("2027-01-04"), Some(txn), &postings)
        .unwrap();
    ev.postings(p, d("2027-01-04"), None, &postings[..1])
        .unwrap();
    ev.rejected(
        d("2027-01-04"),
        txn,
        "withdrawal",
        dec!(5000),
        d("2027-01-04"),
        "insufficient funds",
        "non_negative_balance",
    );
    let positions = vec![dec!(1); p.positions.len()];
    ev.day_closed(p, d("2027-01-05"), d("2027-01-04"), &positions, false);
    ev.day_end_failed(
        d("2027-01-06"),
        d("2027-01-05"),
        d("2027-01-05"),
        "engine error",
    );
    ev.rows
        .into_iter()
        .map(|r| {
            let v: Value = serde_json::from_str(&r.payload).unwrap();
            (
                v["event_type"].as_str().unwrap().to_string(),
                r.payload.into_bytes(),
            )
        })
        .collect()
}

#[test]
fn every_event_type_the_ledger_writes_parses() {
    let events = ledger_events();
    let types: std::collections::BTreeSet<_> = events.iter().map(|(t, _)| t.clone()).collect();
    assert_eq!(types.len(), 13, "{types:?}");
    for (t, bytes) in &events {
        let b = body::parse(t, bytes).unwrap_or_else(|e| panic!("{t}: {e}"));
        match (t.as_str(), &b) {
            ("account_opened", Body::Opened(o)) => assert_eq!(o.product, "everyday_savings"),
            ("transaction_rejected", Body::Rejected(r)) => assert_eq!(r.amount, dec!(5000)),
            ("day_closed", Body::DayClosed(c)) => {
                assert_eq!(c.day, d("2027-01-04"));
                assert_eq!(c.positions.len(), 7);
            }
            ("day_end_failed", Body::DayEndFailed(f)) => assert_eq!(f.since, d("2027-01-05")),
            ("month_end_adjusted", Body::Posting(p)) => {
                assert!(p.item.is_some());
                assert_eq!(p.month.as_deref(), Some("2027-01"));
            }
            (_, Body::Posting(p)) => {
                assert_eq!(p.amount, dec!(12.34));
                assert_eq!(p.sequence, 5);
                assert_eq!(p.item, None);
            }
            other => panic!("{other:?}"),
        }
    }
}

#[test]
fn an_unknown_type_is_malformed() {
    let (_, bytes) = ledger_events().remove(1);
    assert!(body::parse("interest_rebated", &bytes).is_err());
}

/// Strict parsing (LedgerTM lessons, addition 1): every field of every body is required, the
/// nullable ones included, and its removal is an error naming it.
#[test]
fn every_required_field_removed_is_an_error() {
    let envelope = [
        "event_type",
        "account_id",
        "transit_id",
        "version",
        "booking_date",
        "recorded_at",
        "prev_hash",
    ];
    let mut checked = 0;
    for (t, bytes) in ledger_events() {
        let v: serde_json::Map<String, Value> = serde_json::from_slice(&bytes).unwrap();
        for field in v.keys().filter(|k| !envelope.contains(&k.as_str())) {
            let mut without = v.clone();
            without.remove(field);
            let bytes = Value::Object(without).to_string().into_bytes();
            let e = body::parse(&t, &bytes).expect_err(&format!("{t} without {field}"));
            assert!(
                e.to_string().contains(field.as_str()),
                "{t} without {field}: {e}"
            );
            checked += 1;
        }
    }
    assert!(checked > 80, "{checked}");
}

#[test]
fn a_day_closed_without_a_reportable_position_is_an_error() {
    let (t, bytes) = ledger_events()
        .into_iter()
        .find(|(t, _)| t == "day_closed")
        .unwrap();
    let mut v: Value = serde_json::from_slice(&bytes).unwrap();
    v["positions"]
        .as_object_mut()
        .unwrap()
        .remove("fees_waived");
    let e = body::parse(&t, v.to_string().as_bytes()).unwrap_err();
    assert!(e.to_string().contains("fees_waived"), "{e}");
}

#[test]
fn the_posting_types_kept_are_exactly_contract_5s() {
    assert_eq!(
        body::KEPT_POSTING_TYPES,
        [
            "deposit",
            "withdrawal",
            "capitalise",
            "withholding_tax",
            "fee"
        ]
    );
    for t in [
        "deposit",
        "withdrawal",
        "accrual",
        "capitalise",
        "withholding_tax",
        "fee",
        "fee_waived",
    ] {
        for adjustment in [false, true] {
            if let Ok((event_type, item)) = ledger::events::posting_event_type(t, adjustment) {
                assert_eq!(
                    body::balance_affecting(event_type, item),
                    body::KEPT_POSTING_TYPES.contains(&t),
                    "{t}, adjustment {adjustment}"
                );
            }
        }
    }
}

#[test]
fn balance_affecting_postings_are_those_that_move_the_balance() {
    for t in [
        "deposited",
        "withdrawn",
        "interest_capitalised",
        "tax_withheld",
        "fee_charged",
    ] {
        assert!(body::balance_affecting(t, None), "{t}");
    }
    for t in [
        "interest_accrued",
        "interest_adjusted",
        "fee_waived",
        "day_closed",
    ] {
        assert!(!body::balance_affecting(t, None), "{t}");
    }
    for item in ["interest_capitalised", "tax_withheld", "fee_charged"] {
        assert!(body::balance_affecting("month_end_adjusted", Some(item)));
    }
    assert!(!body::balance_affecting(
        "month_end_adjusted",
        Some("fee_waived")
    ));
    assert_eq!(
        body::REPORTABLE_POSITIONS,
        [
            "balance",
            "interest_paid",
            "tax_withheld",
            "fees_charged",
            "fees_waived"
        ]
    );
}
