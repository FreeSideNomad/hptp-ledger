//! The reference model's rules beyond the worked examples: the 31 December thresholds, the
//! rejections in the platform's order (plan 10 spec, "Rejections"), back-valued withdrawals
//! (index, "Decisions") and the fee on a negative month-end (deposit-account.md, amended
//! 2026-12-09), and half-even rounding. Figures the documents do not state are derived by hand
//! in the comments.

mod common;

use std::collections::BTreeMap;

use common::*;
use harness_model::{
    Booking, EventType, Expected, Item, Kind, Model, Positions, PostingType, Reason, multiset,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

// ---------------------------------------------------------------------------------------------
// The 31 December thresholds: an account opened on 31 December accrues one day and capitalises it
// the same day-end (deposit-account.md, "Month-end"). 121.66 × 1.5% / 365 = 0.0049997260 rounds to
// a gross of 0.00, 121.67 to 0.01; 608.33 accrues 0.0249998630, gross 0.02, tax 0.004 → 0.00;
// 608.34 accrues 0.0250002740, gross 0.03, tax 0.006 → 0.01.

fn opened_on_31_december(balance: Decimal) -> (Vec<Expected>, Positions) {
    let mut m = Model::new();
    let key = id(7);
    let dec31 = d(2026, 12, 31);
    m.open(key, TRANSIT, dec31);
    post_on(&mut m, key, deposit(8, balance, dec31));
    let events = m.roll(key, d(2027, 1, 1), Booking::OwnDay);
    assert_no_zero(&events);
    let positions = m.positions(key);
    (
        on_value_day(&events, dec31)
            .into_keys()
            .filter(|e| {
                !matches!(
                    e,
                    Expected::Posted {
                        posting_type: PostingType::Deposit,
                        ..
                    }
                )
            })
            .collect(),
        positions,
    )
}

#[test]
fn the_31_december_thresholds() {
    let dec31 = d(2026, 12, 31);
    let (e, p) = opened_on_31_december(dec!(121.66));
    assert_eq!(e, vec![accrual(dec31, dec!(0.0049997260))]);
    assert_eq!(p.accrued, dec!(0.0049997260));
    assert_eq!(p.interest_paid, dec!(0));

    let (e, p) = opened_on_31_december(dec!(121.67));
    assert_eq!(
        e,
        vec![
            accrual(dec31, dec!(0.0050001370)),
            scheduled(
                EventType::InterestCapitalised,
                PostingType::Capitalise,
                dec31,
                dec!(0.01)
            ),
        ]
    );
    assert_eq!(p.accrued, dec!(-0.0049998630));
    assert_eq!(p.tax_withheld, dec!(0));

    let (e, _) = opened_on_31_december(dec!(608.33));
    assert_eq!(
        e,
        vec![
            accrual(dec31, dec!(0.0249998630)),
            scheduled(
                EventType::InterestCapitalised,
                PostingType::Capitalise,
                dec31,
                dec!(0.02)
            ),
        ]
    );

    let (e, p) = opened_on_31_december(dec!(608.34));
    assert_eq!(
        e,
        vec![
            accrual(dec31, dec!(0.0250002740)),
            scheduled(
                EventType::InterestCapitalised,
                PostingType::Capitalise,
                dec31,
                dec!(0.03)
            ),
            scheduled(
                EventType::TaxWithheld,
                PostingType::WithholdingTax,
                dec31,
                dec!(0.01)
            ),
        ]
    );
    assert_eq!(p.balance, dec!(608.36));
}

// ---------------------------------------------------------------------------------------------
// Rejections, in the platform's order (spec, "Rejections")

fn rejected(txn: u128, reason: Reason) -> Vec<Expected> {
    vec![Expected::Rejected {
        txn_id: id(txn),
        reason,
    }]
}

/// An account opened on 1 January 2027 with 100.00, rolled to 20 January.
fn on_20_january() -> (Model, Uuid) {
    let mut m = Model::new();
    let key = id(5);
    m.open(key, TRANSIT, d(2027, 1, 1));
    post_on(&mut m, key, deposit(1, dec!(100.00), d(2027, 1, 1)));
    m.roll(key, d(2027, 1, 20), Booking::OwnDay);
    (m, key)
}

#[test]
fn a_value_date_after_the_accepted_day_is_rejected_before_the_balance_is_checked() {
    let (mut m, key) = on_20_january();
    let jan20 = d(2027, 1, 20);
    let e = m.post(
        key,
        withdrawal(2, dec!(1000.00), d(2027, 1, 21)),
        jan20,
        jan20,
    );
    assert_eq!(e, rejected(2, Reason::InvalidValueDate));
    // Accepted 19 January, processed on 20 January, value-dated 20 January: after the accepted day.
    let e = m.post(key, deposit(3, dec!(1.00), jan20), d(2027, 1, 19), jan20);
    assert_eq!(e, rejected(3, Reason::InvalidValueDate));
    // OPEN 6: the limit applies to a withdrawal too (spec, "Rejections"; index, "Value date").
    let e = m.post(
        key,
        withdrawal(4, dec!(1.00), d(2027, 1, 9)),
        d(2027, 1, 14),
        jan20,
    );
    assert_eq!(e, rejected(4, Reason::InvalidValueDate));
}

#[test]
fn the_5_day_window_counts_from_the_accepted_day() {
    let (mut m, key) = on_20_january();
    let jan20 = d(2027, 1, 20);
    // Exactly 5 days back: accepted.
    let e = m.post(key, deposit(2, dec!(1.00), d(2027, 1, 15)), jan20, jan20);
    assert_eq!(e[0], external(Kind::Deposit, 2, d(2027, 1, 15), dec!(1.00)));
    // 6 days back: rejected.
    let e = m.post(key, deposit(3, dec!(1.00), d(2027, 1, 14)), jan20, jan20);
    assert_eq!(e, rejected(3, Reason::InvalidValueDate));
    // A withdrawal has the same window (index, "Decisions": value date).
    let e = m.post(key, withdrawal(4, dec!(1.00), d(2027, 1, 14)), jan20, jan20);
    assert_eq!(e, rejected(4, Reason::InvalidValueDate));
    let e = m.post(key, withdrawal(5, dec!(1.00), d(2027, 1, 15)), jan20, jan20);
    assert_eq!(
        e[0],
        external(Kind::Withdrawal, 5, d(2027, 1, 15), dec!(1.00))
    );
}

#[test]
fn a_value_date_before_opening_is_rejected() {
    let mut m = Model::new();
    let key = id(6);
    m.open(key, TRANSIT, d(2027, 1, 17));
    post_on(&mut m, key, deposit(1, dec!(100.00), d(2027, 1, 17)));
    m.roll(key, d(2027, 1, 20), Booking::OwnDay);
    let jan20 = d(2027, 1, 20);
    let e = m.post(key, deposit(2, dec!(1.00), d(2027, 1, 16)), jan20, jan20);
    assert_eq!(e, rejected(2, Reason::InvalidValueDate));
    let e = m.post(key, deposit(3, dec!(1.00), d(2027, 1, 17)), jan20, jan20);
    assert_eq!(e[0], external(Kind::Deposit, 3, d(2027, 1, 17), dec!(1.00)));
}

#[test]
fn the_10_day_limit_counts_from_the_business_date() {
    let (mut m, key) = on_20_january();
    let jan20 = d(2027, 1, 20);
    // Accepted 15 January, value 10 January (5 back), processed 20 January: exactly 10 days.
    let e = m.post(
        key,
        deposit(2, dec!(1.00), d(2027, 1, 10)),
        d(2027, 1, 15),
        jan20,
    );
    assert_eq!(e[0], external(Kind::Deposit, 2, d(2027, 1, 10), dec!(1.00)));
    // Accepted 14 January, value 9 January (5 back), processed 20 January: 11 days.
    let e = m.post(
        key,
        deposit(3, dec!(1.00), d(2027, 1, 9)),
        d(2027, 1, 14),
        jan20,
    );
    assert_eq!(e, rejected(3, Reason::InvalidValueDate));
}

#[test]
fn a_withdrawal_larger_than_the_booked_balance_is_rejected_one_equal_to_it_is_not() {
    let (mut m, key) = on_20_january();
    let jan20 = d(2027, 1, 20);
    let balance = m.balance(key);
    assert_eq!(balance, dec!(100.00));
    let e = post_on(&mut m, key, withdrawal(2, balance + dec!(0.01), jan20));
    assert_eq!(e, rejected(2, Reason::InsufficientFunds));
    let e = post_on(&mut m, key, withdrawal(3, balance, jan20));
    assert_eq!(e, vec![external(Kind::Withdrawal, 3, jan20, balance)]);
    assert_eq!(m.balance(key), dec!(0));
}

#[test]
fn a_rejection_books_nothing_and_changes_nothing() {
    let (mut m, key) = on_20_january();
    let before = m.positions(key);
    let jan20 = d(2027, 1, 20);
    m.post(key, deposit(2, dec!(1.00), d(2027, 1, 21)), jan20, jan20);
    assert_eq!(m.positions(key), before);
    assert!(m.postings(key).iter().all(|p| p.txn_id != Some(id(2))));
}

#[test]
fn a_malformed_amount_is_never_recorded() {
    // Index, "Documents this direction supersedes": the HTTP API answers `invalid_amount` with
    // 400 before queueing, and nothing is recorded.
    let (mut m, key) = on_20_january();
    let jan20 = d(2027, 1, 20);
    for (n, amount) in [(2, dec!(0)), (3, dec!(-1.00)), (4, dec!(1.001))] {
        assert_eq!(post_on(&mut m, key, deposit(n, amount, jan20)), vec![]);
    }
    assert_eq!(m.expected(key, jan20), BTreeMap::new());
}

// ---------------------------------------------------------------------------------------------
// Back-valued withdrawals (index, "Decisions") and the fee on a negative month-end (spec)

#[test]
fn a_back_valued_withdrawal_making_an_earlier_day_negative_is_accepted_with_no_interest() {
    let mut m = Model::new();
    let key = id(9);
    m.open(key, TRANSIT, d(2027, 1, 1));
    post_on(&mut m, key, deposit(1, dec!(100.00), d(2027, 1, 1)));
    m.roll(key, d(2027, 1, 5), Booking::OwnDay);
    let jan5 = d(2027, 1, 5);
    post_on(&mut m, key, deposit(2, dec!(500.00), jan5));
    // Booked balance 600.00 covers it; 3 and 4 January are now at −450.00.
    let events = m.post(key, withdrawal(3, dec!(550.00), d(2027, 1, 3)), jan5, jan5);
    assert_eq!(
        multiset(events),
        multiset([
            external(Kind::Withdrawal, 3, d(2027, 1, 3), dec!(550.00)),
            interest_adjusted(3, d(2027, 1, 3), dec!(-0.0041095890)),
            interest_adjusted(3, d(2027, 1, 4), dec!(-0.0041095890)),
        ])
    );
    assert_eq!(m.balance(key), dec!(50.00));
    // 5 January accrues on 50.00: 0.75 / 365.
    let rolled = m.roll(key, d(2027, 1, 6), Booking::OwnDay);
    assert_eq!(
        on_value_day(&rolled, jan5),
        multiset([accrual(jan5, dec!(0.0020547945))])
    );
    // OPEN 1: in the opening month the minimum follows the lowest end-of-day balance below 0.
    let (p, _) = day_closed(&rolled, jan5);
    assert_eq!(p.min_monthly_balance, dec!(-450.00));
}

#[test]
fn a_negative_month_end_balance_is_charged_nothing_and_waived_5() {
    // Seeded at 500.00: January's minimum is below 1,000.00, so 5.00 is charged as booked.
    let (mut m, key) = seeded(dec!(500.00));
    m.roll(key, d(2027, 2, 1), Booking::OwnDay);
    let feb1 = d(2027, 2, 1);
    post_on(&mut m, key, deposit(1, dec!(1000.00), feb1));
    m.roll(key, d(2027, 2, 2), Booking::OwnDay);
    let feb2 = d(2027, 2, 2);
    let jan31 = d(2027, 1, 31);
    // 31 January becomes 500.00 − 800.00 = −300.00: no accrual that day; January accrued
    // 30 × 0.0205479452 = 0.616438356, gross 0.62 (was 0.64), tax 0.12 (was 0.13); the month-end
    // balance is −299.50, so the fee is 0.00 and 5.00 is waived.
    let events = m.post(key, withdrawal(2, dec!(800.00), jan31), feb2, feb2);
    let mut adjustments = multiset(events);
    adjustments
        .retain(|e, _| matches!(e, Expected::Posted { value_date, .. } if *value_date == jan31));
    assert_eq!(
        adjustments,
        multiset([
            external(Kind::Withdrawal, 2, jan31, dec!(800.00)),
            interest_adjusted(2, jan31, dec!(-0.0205479452)),
            month_end_adjusted(2, Item::InterestCapitalised, jan31, dec!(-0.02)),
            month_end_adjusted(2, Item::TaxWithheld, jan31, dec!(-0.01)),
            month_end_adjusted(2, Item::FeeCharged, jan31, dec!(-5.00)),
            month_end_adjusted(2, Item::FeeWaived, jan31, dec!(5.00)),
        ])
    );
    let p = m.positions(key);
    assert_eq!(p.fees_charged, dec!(0));
    assert_eq!(p.fees_waived, dec!(5.00));
    // 500.00 + 0.62 − 0.12 + 1,000.00 − 800.00
    assert_eq!(p.balance, dec!(700.50));
}

#[test]
fn gross_interest_rounds_half_to_even() {
    // deposit-account.md, "Parameters": rounding to cents is half to even. 365.00 accrues exactly
    // 5.475 / 365 = 0.015 a day; opened 29 January, three days accrue 0.045, a gross of 0.04
    // (0.05 rounding half away from zero); tax 0.008 → 0.01.
    let mut m = Model::new();
    let key = id(15);
    let jan29 = d(2027, 1, 29);
    let jan31 = d(2027, 1, 31);
    m.open(key, TRANSIT, jan29);
    post_on(&mut m, key, deposit(1, dec!(365.00), jan29));
    let events = m.roll(key, d(2027, 2, 1), Booking::OwnDay);
    assert_eq!(
        on_value_day(&events, jan31),
        multiset([
            accrual(jan31, dec!(0.015)),
            scheduled(
                EventType::InterestCapitalised,
                PostingType::Capitalise,
                jan31,
                dec!(0.04)
            ),
            scheduled(
                EventType::TaxWithheld,
                PostingType::WithholdingTax,
                jan31,
                dec!(0.01)
            ),
        ])
    );
    assert_eq!(m.positions(key).accrued, dec!(0.005));
}
