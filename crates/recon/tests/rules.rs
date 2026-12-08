//! Task 1: the position rules and postings.
mod support;

use jiff::civil::date;
use recon::error::ReconError;
use recon::posting::{Payload, Posting};
use recon::rules::PositionRules;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::Value;
use std::collections::BTreeMap;
use support::{events, product, transaction};

fn posting(posting_type: &str, amount: Decimal) -> Posting {
    Posting {
        sequence: 1,
        booking_date: date(2027, 2, 2),
        value_date: date(2027, 2, 2),
        posting_type: posting_type.into(),
        adjustment: false,
        amount,
    }
}

fn index(name: &str) -> usize {
    product().positions.iter().position(|p| p == name).unwrap()
}

#[test]
fn every_position_but_min_monthly_balance_is_checked() {
    let rules = PositionRules::new(&product());
    let mut expected = product().positions.clone();
    expected.retain(|p| p != "min_monthly_balance");
    assert_eq!(rules.checked(), expected.as_slice());
}

#[test]
fn a_posting_moves_positions_by_its_types_rules() {
    let rules = PositionRules::new(&product());
    let mut positions = vec![Decimal::ZERO; product().positions.len()];
    rules
        .move_by(&mut positions, &posting("deposit", dec!(200)))
        .unwrap();
    assert_eq!(positions[index("balance")], dec!(200));
    rules
        .move_by(&mut positions, &posting("withdrawal", dec!(50)))
        .unwrap();
    assert_eq!(positions[index("balance")], dec!(150));
    rules
        .move_by(&mut positions, &posting("fee", dec!(-5.00)))
        .unwrap();
    assert_eq!(positions[index("balance")], dec!(155));
    assert_eq!(positions[index("fees_charged")], dec!(-5));
}

#[test]
fn an_internal_type_is_refused() {
    let rules = PositionRules::new(&product());
    let internal = product()
        .transaction_types
        .iter()
        .find(|t| t.internal)
        .unwrap()
        .name
        .clone();
    let mut positions = vec![Decimal::ZERO; product().positions.len()];
    assert!(matches!(
        rules.move_by(&mut positions, &posting(&internal, dec!(1))),
        Err(ReconError::UnknownPostingType(_))
    ));
}

#[test]
fn breaks_compare_only_checked_positions() {
    let rules = PositionRules::new(&product());
    let mut recomputed = vec![Decimal::ZERO; product().positions.len()];
    recomputed[index("balance")] = dec!(100);
    let mut reported: BTreeMap<String, Decimal> = product()
        .positions
        .iter()
        .cloned()
        .zip(recomputed.iter().copied())
        .collect();
    assert!(rules.breaks(&recomputed, &reported).is_empty());

    reported.insert("min_monthly_balance".into(), dec!(7));
    assert!(rules.breaks(&recomputed, &reported).is_empty());

    reported.insert("balance".into(), dec!(100.01));
    assert_eq!(
        rules.breaks(&recomputed, &reported),
        vec![("balance".to_string(), Some(dec!(100.01)), dec!(100))]
    );

    reported.insert("balance".into(), dec!(100.00));
    reported.remove("accrued");
    assert_eq!(
        rules.breaks(&recomputed, &reported),
        vec![("accrued".to_string(), None, Decimal::ZERO)]
    );
}

#[test]
fn a_posting_event_gives_its_fields_and_a_day_closed_none() {
    let rows = events();
    let deposited = rows
        .iter()
        .find(|r| r.payload.contains("\"deposited\""))
        .unwrap();
    let p = Posting::from_event(deposited.payload.as_bytes())
        .unwrap()
        .unwrap();
    assert_eq!(p.posting_type, "deposit");
    assert_eq!(p.amount, dec!(200));
    assert_eq!(p.sequence, 1);
    assert_eq!(p.booking_date, date(2027, 2, 2));
    assert_eq!(p.value_date, date(2027, 1, 30));
    assert!(!p.adjustment);

    let closed = rows
        .iter()
        .find(|r| r.payload.contains("\"day_closed\""))
        .unwrap();
    assert_eq!(
        Posting::from_event(closed.payload.as_bytes()).unwrap(),
        None
    );
    match Payload::parse(closed.payload.as_bytes()).unwrap() {
        Payload::DayClosed { day, positions } => {
            assert_eq!(day, date(2027, 2, 2));
            assert_eq!(positions["balance"], dec!(200));
        }
        other => panic!("{other:?}"),
    }
}

/// Addition 1 (LedgerTM lessons): a missing or null payload field is an error, never a default.
#[test]
fn every_required_payload_field_missing_or_null_is_malformed() {
    let rows = events();
    let cases = [
        (
            "\"deposited\"",
            &[
                "sequence",
                "booking_date",
                "value_date",
                "posting_type",
                "adjustment",
                "amount",
            ][..],
        ),
        ("\"day_closed\"", &["day", "positions"][..]),
        ("\"transaction_rejected\"", &["booking_date", "reason"][..]),
    ];
    for (event_type, fields) in cases {
        let row = rows
            .iter()
            .find(|r| r.payload.contains(event_type))
            .unwrap();
        assert!(
            Payload::parse(row.payload.as_bytes()).is_ok(),
            "{event_type}"
        );
        for field in fields {
            for null in [false, true] {
                let mut v: Value = serde_json::from_str(&row.payload).unwrap();
                let m = v.as_object_mut().unwrap();
                if null {
                    m.insert((*field).into(), Value::Null);
                } else {
                    m.remove(*field);
                }
                let bytes = serde_json::to_vec(&v).unwrap();
                assert!(
                    matches!(Payload::parse(&bytes), Err(ReconError::Malformed(_))),
                    "{event_type} without {field} (null: {null})"
                );
            }
        }
    }
}

#[test]
fn a_position_that_is_not_a_decimal_is_malformed() {
    let rows = events();
    let row = rows
        .iter()
        .find(|r| r.payload.contains("\"day_closed\""))
        .unwrap();
    let mut v: Value = serde_json::from_str(&row.payload).unwrap();
    v["positions"]["balance"] = Value::Null;
    assert!(matches!(
        Payload::parse(&serde_json::to_vec(&v).unwrap()),
        Err(ReconError::Malformed(_))
    ));
}

#[test]
fn an_event_and_a_snapshot_posting_give_the_same_posting() {
    let rows = events();
    let deposited = rows
        .iter()
        .find(|r| r.payload.contains("\"deposited\""))
        .unwrap();
    let t = transaction();
    let s = ledger::repair::SnapshotPosting {
        sequence: t.sequence as i64,
        booking_date: date(2027, 2, 2),
        value_date: t.value_date,
        posting_type: "deposit".into(),
        amount: t.amount,
        adjustment: false,
        parent_sequence: None,
        txn_id: None,
    };
    assert_eq!(
        Posting::from_event(deposited.payload.as_bytes())
            .unwrap()
            .unwrap(),
        Posting::from_snapshot(&s)
    );
}
