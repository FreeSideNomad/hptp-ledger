//! The mapping rules (plan 8, "Mapping rules").
use gl::GlError;
use gl::line::Line;
use gl::rules::Rules;
use jiff::civil::Date;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use std::path::PathBuf;

fn d(s: &str) -> Date {
    s.parse().unwrap()
}

/// `rules` written to a file of its own and loaded.
fn load(rules: Value) -> Result<Rules, GlError> {
    let dir = std::env::temp_dir().join(format!("gl-rules-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let path: PathBuf = dir.join("rules.json");
    std::fs::write(&path, rules.to_string()).unwrap();
    Rules::load(&path)
}

fn rule(posting_type: &str, from: &str, debit: &str, credit: &str) -> Value {
    json!({ "product": "savings", "posting_type": posting_type, "effective_from": from,
            "debit": debit, "credit": credit })
}

fn line(posting_type: &str, amount: Decimal, booked: &str, value: &str) -> Line {
    Line {
        account_id: 7,
        transit_id: 1,
        sequence: 1,
        parent_sequence: None,
        booking_date: d(booked),
        value_date: d(value),
        posting_type: posting_type.into(),
        adjustment: false,
        amount,
        txn_id: None,
    }
}

fn two_deposit_rules() -> Rules {
    load(json!({ "rules": [
        rule("deposit", "2027-01-01", "cash", "deposits"),
        rule("deposit", "2027-02-01", "cash2", "deposits2"),
    ]}))
    .unwrap()
}

#[test]
fn the_latest_rule_effective_on_the_booking_date_wins() {
    let r = two_deposit_rules();
    let e = r
        .entry(
            "savings",
            &line("deposit", dec!(5), "2027-01-31", "2027-01-31"),
        )
        .unwrap();
    assert_eq!((e.debit.as_str(), e.credit.as_str()), ("cash", "deposits"));
    assert_eq!(e.effective_from, d("2027-01-01"));
    let e = r
        .entry(
            "savings",
            &line("deposit", dec!(5), "2027-02-01", "2027-02-01"),
        )
        .unwrap();
    assert_eq!(
        (e.debit.as_str(), e.credit.as_str()),
        ("cash2", "deposits2")
    );
}

#[test]
fn a_value_date_before_a_rule_change_does_not_matter() {
    let e = two_deposit_rules()
        .entry(
            "savings",
            &line("deposit", dec!(5), "2027-02-03", "2027-01-15"),
        )
        .unwrap();
    assert_eq!(e.debit, "cash2");
    assert_eq!(e.effective_from, d("2027-02-01"));
}

#[test]
fn a_negative_amount_swaps_the_sides_and_zero_keeps_them() {
    let r = two_deposit_rules();
    let e = r
        .entry(
            "savings",
            &line("deposit", dec!(-5.25), "2027-01-04", "2027-01-04"),
        )
        .unwrap();
    assert_eq!((e.debit.as_str(), e.credit.as_str()), ("deposits", "cash"));
    assert_eq!(e.gl_amount, dec!(5.25));
    let e = r
        .entry(
            "savings",
            &line("deposit", dec!(0), "2027-01-04", "2027-01-04"),
        )
        .unwrap();
    assert_eq!((e.debit.as_str(), e.credit.as_str()), ("cash", "deposits"));
    assert_eq!(e.gl_amount, dec!(0));
}

#[test]
fn an_unmapped_type_and_a_rule_not_yet_effective_are_no_rule() {
    let r = two_deposit_rules();
    assert!(matches!(
        r.entry("savings", &line("fee", dec!(1), "2027-01-04", "2027-01-04")),
        Err(GlError::NoRule { posting_type, .. }) if posting_type == "fee"
    ));
    assert!(matches!(
        r.entry("savings", &line("deposit", dec!(1), "2026-12-31", "2026-12-31")),
        Err(GlError::NoRule { booking_date: Some(b), .. }) if b == d("2026-12-31")
    ));
    assert!(matches!(
        r.entry(
            "other",
            &line("deposit", dec!(1), "2027-01-04", "2027-01-04")
        ),
        Err(GlError::NoRule { .. })
    ));
}

#[test]
fn load_refuses_equal_accounts_two_rules_from_one_day_and_unknown_fields() {
    let refused = |v: Value| matches!(load(v), Err(GlError::Rules(_)));
    assert!(refused(
        json!({ "rules": [rule("deposit", "2027-01-01", "cash", "cash")] })
    ));
    assert!(refused(
        json!({ "rules": [rule("deposit", "2027-01-01", "", "x")] })
    ));
    assert!(refused(json!({ "rules": [
        rule("deposit", "2027-01-01", "a", "b"),
        rule("deposit", "2027-01-01", "c", "d"),
    ]})));
    let mut extra = rule("deposit", "2027-01-01", "a", "b");
    extra["suspense"] = json!(true);
    assert!(refused(json!({ "rules": [extra] })));
    assert!(refused(json!({ "rules": [], "version": 2 })));
}

#[test]
fn the_rules_hash_is_the_files_sha256() {
    let v = json!({ "rules": [rule("deposit", "2027-01-01", "a", "b")] });
    let r = load(v.clone()).unwrap();
    assert_eq!(r.sha256(), ledger::events::hash(v.to_string().as_bytes()));
}

/// Addition 3: the start check against the product's posting types.
#[test]
fn the_start_check_refuses_a_product_with_an_unmapped_type() {
    let r = load(json!({ "rules": [
        rule("deposit", "2027-01-01", "cash", "deposits"),
        rule("fee", "2027-03-01", "fees", "cash"),
    ]}))
    .unwrap();
    match r.check("savings", &["deposit", "withdrawal"], None) {
        Err(GlError::NoRule {
            product,
            posting_type,
            ..
        }) => {
            assert_eq!(
                (product.as_str(), posting_type.as_str()),
                ("savings", "withdrawal")
            );
        }
        other => panic!("{other:?}"),
    }
    assert!(matches!(
        r.check("savings", &["deposit", "fee"], Some(d("2027-02-01"))),
        Err(GlError::NoRule { posting_type, booking_date: Some(b), .. })
            if posting_type == "fee" && b == d("2027-02-01")
    ));
    r.check("savings", &["deposit", "fee"], Some(d("2027-03-01")))
        .unwrap();
    r.check("savings", &["deposit", "fee"], None).unwrap();
}
