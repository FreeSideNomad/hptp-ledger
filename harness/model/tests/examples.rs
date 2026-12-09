//! The reference model against the worked examples of `docs/business/deposit-account.md`
//! (events and positions) and the acceptance tests of `docs/design/deposit-product.md`
//! ("How a back-dated deposit plays out" is example 5). Every figure is copied from them.

mod common;

use std::collections::BTreeMap;

use common::*;
use harness_model::{
    Booking, EventType, Expected, Item, Kind, Model, Positions, PostingType, Reason, SENTINEL,
    multiset,
};
use jiff::civil::Date;
use rust_decimal_macros::dec;

// ---------------------------------------------------------------------------------------------
// The worked examples of deposit-account.md

#[test]
fn example_1_daily_accrual_across_all_bands() {
    let (mut m, key) = seeded(dec!(60000.00));
    let events = m.roll(key, d(2027, 1, 2), Booking::OwnDay);
    assert_eq!(
        on_value_day(&events, d(2027, 1, 1)),
        multiset([accrual(d(2027, 1, 1), dec!(3.2876712329))])
    );
    let (positions, late) = day_closed(&events, d(2027, 1, 1));
    assert!(!late);
    assert_eq!(positions.accrued, dec!(3.2876712329));
    assert_eq!(positions.balance, dec!(60000.00));
    assert_no_zero(&events);
}

#[test]
fn example_2_a_month_at_a_steady_balance() {
    let (mut m, key) = seeded(dec!(25000.00));
    let events = m.roll(key, d(2027, 2, 1), Booking::OwnDay);
    let jan31 = d(2027, 1, 31);
    assert_eq!(
        on_value_day(&events, jan31),
        multiset([
            accrual(jan31, dec!(1.2328767123)),
            scheduled(
                EventType::InterestCapitalised,
                PostingType::Capitalise,
                jan31,
                dec!(38.22)
            ),
            scheduled(
                EventType::TaxWithheld,
                PostingType::WithholdingTax,
                jan31,
                dec!(7.64)
            ),
            scheduled(
                EventType::FeeWaived,
                PostingType::FeeWaived,
                jan31,
                dec!(5.00)
            ),
        ])
    );
    let (p, _) = day_closed(&events, jan31);
    assert_eq!(
        p,
        Positions {
            balance: dec!(25030.58),
            accrued: dec!(-0.0008219187),
            interest_paid: dec!(38.22),
            tax_withheld: dec!(7.64),
            fees_charged: dec!(0),
            fees_waived: dec!(5.00),
            min_monthly_balance: SENTINEL,
        }
    );
    // 30 January: 30 × 1.2328767123 accrued; the minimum is the month's balance so far.
    let (p30, _) = day_closed(&events, d(2027, 1, 30));
    assert_eq!(p30.accrued, dec!(36.986301369));
    assert_eq!(p30.min_monthly_balance, dec!(25000.00));
    assert_eq!(m.positions(key), p);
    assert_eq!(m.balance(key), dec!(25030.58));
    assert_no_zero(&events);
}

#[test]
fn example_3_a_small_balance_pays_the_fee() {
    let (mut m, key) = seeded(dec!(800.00));
    let events = m.roll(key, d(2027, 2, 1), Booking::OwnDay);
    let jan31 = d(2027, 1, 31);
    assert_eq!(
        on_value_day(&events, jan31),
        multiset([
            accrual(jan31, dec!(0.0328767123)),
            scheduled(
                EventType::InterestCapitalised,
                PostingType::Capitalise,
                jan31,
                dec!(1.02)
            ),
            scheduled(
                EventType::TaxWithheld,
                PostingType::WithholdingTax,
                jan31,
                dec!(0.20)
            ),
            scheduled(EventType::FeeCharged, PostingType::Fee, jan31, dec!(5.00)),
        ])
    );
    let p = m.positions(key);
    assert_eq!(p.balance, dec!(795.82));
    assert_eq!(p.accrued, dec!(-0.0008219187));
    assert_eq!(p.fees_charged, dec!(5.00));
    assert_eq!(p.fees_waived, dec!(0));
    assert_no_zero(&events);
}

#[test]
fn example_4_a_back_dated_deposit() {
    let (mut m, key) = seeded(dec!(9000.00));
    let before = m.roll(key, d(2027, 1, 10), Booking::OwnDay);
    assert_eq!(
        on_value_day(&before, d(2027, 1, 7)),
        multiset([accrual(d(2027, 1, 7), dec!(0.3698630137))])
    );
    let events = m.post(
        key,
        deposit(10, dec!(2000.00), d(2027, 1, 7)),
        d(2027, 1, 10),
        d(2027, 1, 10),
    );
    assert_eq!(
        multiset(events.clone()),
        multiset([
            external(Kind::Deposit, 10, d(2027, 1, 7), dec!(2000.00)),
            interest_adjusted(10, d(2027, 1, 7), dec!(0.0958904110)),
            interest_adjusted(10, d(2027, 1, 8), dec!(0.0958904110)),
            interest_adjusted(10, d(2027, 1, 9), dec!(0.0958904110)),
        ])
    );
    // Booked on 10 January, the day the deposit is processed.
    assert_eq!(m.expected(key, d(2027, 1, 10)), multiset(events));
    // 10 January's own accrual uses 11,000.00 as usual.
    let after = m.roll(key, d(2027, 1, 11), Booking::OwnDay);
    assert_eq!(
        on_value_day(&after, d(2027, 1, 10)),
        multiset([accrual(d(2027, 1, 10), dec!(0.4657534247))])
    );
    // 9 days at 0.3698630137, three adjustments of 0.0958904110, one day at 0.4657534247.
    assert_eq!(m.positions(key).accrued, dec!(4.0821917810));
}

#[test]
fn example_5_back_dated_across_a_month_end() {
    let (mut m, key) = seeded(dec!(5000.00));
    let rolled = m.roll(key, d(2027, 2, 2), Booking::OwnDay);
    let jan31 = d(2027, 1, 31);
    let feb1 = d(2027, 2, 1);
    assert_eq!(
        on_value_day(&rolled, jan31),
        multiset([
            accrual(jan31, dec!(0.2054794521)),
            scheduled(
                EventType::InterestCapitalised,
                PostingType::Capitalise,
                jan31,
                dec!(6.37)
            ),
            scheduled(
                EventType::TaxWithheld,
                PostingType::WithholdingTax,
                jan31,
                dec!(1.27)
            ),
            scheduled(
                EventType::FeeWaived,
                PostingType::FeeWaived,
                jan31,
                dec!(5.00)
            ),
        ])
    );
    assert_eq!(
        on_value_day(&rolled, feb1),
        multiset([accrual(feb1, dec!(0.2056890411))])
    );

    // deposit-product.md, "How a back-dated deposit plays out": the adjustments, booked on 2 Feb.
    let events = m.post(
        key,
        deposit(20, dec!(1000.00), d(2027, 1, 30)),
        d(2027, 2, 2),
        d(2027, 2, 2),
    );
    assert_eq!(
        multiset(events.clone()),
        multiset([
            external(Kind::Deposit, 20, d(2027, 1, 30), dec!(1000.00)),
            interest_adjusted(20, d(2027, 1, 30), dec!(0.0410958904)),
            interest_adjusted(20, jan31, dec!(0.0410958904)),
            month_end_adjusted(20, Item::InterestCapitalised, jan31, dec!(0.08)),
            month_end_adjusted(20, Item::TaxWithheld, jan31, dec!(0.02)),
            interest_adjusted(20, feb1, dec!(0.0410983562)),
        ])
    );
    assert_eq!(m.expected(key, d(2027, 2, 2)), multiset(events));
    // January's export is unchanged: nothing booked on a January day after the fact.
    assert_eq!(
        m.expected(key, jan31),
        multiset(rolled.iter().filter(|e| booked_on_jan31(e)).cloned())
    );
    let p = m.positions(key);
    assert_eq!(p.balance, dec!(6005.16));
    assert_eq!(p.accrued, dec!(0.2488421932));
    assert_eq!(p.interest_paid, dec!(6.45));
    assert_eq!(p.tax_withheld, dec!(1.29));
    assert_eq!(p.fees_waived, dec!(5.00));
}

fn booked_on_jan31(e: &Expected) -> bool {
    match e {
        Expected::Posted { value_date, .. } => *value_date == d(2027, 1, 31),
        Expected::DayClosed { day, .. } => *day == d(2027, 1, 31),
        _ => false,
    }
}

#[test]
fn example_6_a_rejected_withdrawal() {
    let (mut m, key) = seeded(dec!(300.00));
    let events = post_on(&mut m, key, withdrawal(30, dec!(500.00), d(2027, 1, 1)));
    assert_eq!(
        events,
        vec![Expected::Rejected {
            txn_id: id(30),
            reason: Reason::InsufficientFunds,
        }]
    );
    assert_eq!(m.balance(key), dec!(300.00));
    // No fee is charged for it, and nothing else is booked that day.
    assert_eq!(m.expected(key, d(2027, 1, 1)), multiset(events));
}

#[test]
fn example_7_the_fee_is_capped_by_the_balance_then_february_at_zero() {
    let (mut m, key) = seeded(dec!(3.00));
    let events = m.roll(key, d(2027, 3, 1), Booking::OwnDay);
    let jan31 = d(2027, 1, 31);
    assert_eq!(
        on_value_day(&events, jan31),
        multiset([
            accrual(jan31, dec!(0.0001232877)),
            scheduled(EventType::FeeCharged, PostingType::Fee, jan31, dec!(3.00)),
            scheduled(
                EventType::FeeWaived,
                PostingType::FeeWaived,
                jan31,
                dec!(2.00)
            ),
        ])
    );
    let (p, _) = day_closed(&events, jan31);
    assert_eq!(p.balance, dec!(0.00));
    assert_eq!(p.accrued, dec!(0.0038219187));
    // deposit-product.md, "Minimum at zero": February's minimum is 0, nothing accrues on 0.00,
    // 0.00 charged (not published) and 5.00 waived.
    let feb28 = d(2027, 2, 28);
    assert_eq!(
        on_value_day(&events, feb28),
        multiset([scheduled(
            EventType::FeeWaived,
            PostingType::FeeWaived,
            feb28,
            dec!(5.00)
        )])
    );
    let (p27, _) = day_closed(&events, d(2027, 2, 27));
    assert_eq!(p27.min_monthly_balance, dec!(0));
    assert_eq!(on_value_day(&events, d(2027, 2, 1)), BTreeMap::new());
    let p = m.positions(key);
    assert_eq!(p.fees_charged, dec!(3.00));
    assert_eq!(p.fees_waived, dec!(7.00));
    assert_eq!(p.min_monthly_balance, SENTINEL);
    assert_no_zero(&events);
}

#[test]
fn example_8_month_end_interest_lifts_the_balance_over_the_minimum() {
    let (mut m, key) = seeded(dec!(1500.00));
    m.roll(key, d(2027, 1, 31), Booking::OwnDay);
    let jan31 = d(2027, 1, 31);
    let w = post_on(&mut m, key, withdrawal(80, dec!(500.50), jan31));
    assert_eq!(w, vec![external(Kind::Withdrawal, 80, jan31, dec!(500.50))]);
    let events = m.roll(key, d(2027, 2, 1), Booking::OwnDay);
    assert_eq!(
        on_value_day(&events, jan31),
        multiset([
            accrual(jan31, dec!(0.0410753425)),
            scheduled(
                EventType::InterestCapitalised,
                PostingType::Capitalise,
                jan31,
                dec!(1.89)
            ),
            scheduled(
                EventType::TaxWithheld,
                PostingType::WithholdingTax,
                jan31,
                dec!(0.38)
            ),
            scheduled(
                EventType::FeeWaived,
                PostingType::FeeWaived,
                jan31,
                dec!(5.00)
            ),
        ])
    );
    let p = m.positions(key);
    assert_eq!(p.balance, dec!(1001.01));
    assert_eq!(p.accrued, dec!(0.0003904105));
}

#[test]
fn example_9_a_back_dated_deposit_refunds_the_fee() {
    let (mut m, key) = seeded(dec!(1500.00));
    m.roll(key, d(2027, 1, 28), Booking::OwnDay);
    post_on(&mut m, key, withdrawal(90, dec!(600.00), d(2027, 1, 28)));
    let rolled = m.roll(key, d(2027, 2, 2), Booking::OwnDay);
    let jan31 = d(2027, 1, 31);
    let feb1 = d(2027, 2, 1);
    assert_eq!(
        on_value_day(&rolled, jan31),
        multiset([
            accrual(jan31, dec!(0.0369863014)),
            scheduled(
                EventType::InterestCapitalised,
                PostingType::Capitalise,
                jan31,
                dec!(1.81)
            ),
            scheduled(
                EventType::TaxWithheld,
                PostingType::WithholdingTax,
                jan31,
                dec!(0.36)
            ),
            scheduled(EventType::FeeCharged, PostingType::Fee, jan31, dec!(5.00)),
        ])
    );
    assert_eq!(
        on_value_day(&rolled, feb1),
        multiset([accrual(feb1, dec!(0.0368404110))])
    );
    assert_eq!(m.balance(key), dec!(896.45));
    assert_eq!(m.positions(key).min_monthly_balance, dec!(896.45));

    let events = m.post(
        key,
        deposit(91, dec!(200.00), d(2027, 1, 28)),
        d(2027, 2, 2),
        d(2027, 2, 2),
    );
    let mut want = vec![external(Kind::Deposit, 91, d(2027, 1, 28), dec!(200.00))];
    for day in 28..=31 {
        want.push(interest_adjusted(91, d(2027, 1, day), dec!(0.0082191781)));
    }
    want.extend([
        month_end_adjusted(91, Item::InterestCapitalised, jan31, dec!(0.04)),
        month_end_adjusted(91, Item::TaxWithheld, jan31, dec!(0.01)),
        month_end_adjusted(91, Item::FeeCharged, jan31, dec!(-5.00)),
        month_end_adjusted(91, Item::FeeWaived, jan31, dec!(5.00)),
        interest_adjusted(91, feb1, dec!(0.0084258904)),
    ]);
    assert_eq!(multiset(events), multiset(want));
    let p = m.positions(key);
    assert_eq!(p.balance, dec!(1101.48));
    // OPEN 2: before the next roll, the minimum is February's closed day (1 February)
    // recomputed with the deposit.
    assert_eq!(p.min_monthly_balance, dec!(1101.48));
    assert_eq!(p.fees_charged, dec!(0.00));
    assert_eq!(p.fees_waived, dec!(5.00));
}

#[test]
fn example_10_a_back_dated_deposit_lifts_the_fee_cap() {
    let (mut m, key) = seeded(dec!(3.00));
    m.roll(key, d(2027, 2, 2), Booking::OwnDay);
    let events = m.post(
        key,
        deposit(100, dec!(10.00), d(2027, 1, 30)),
        d(2027, 2, 2),
        d(2027, 2, 2),
    );
    let jan31 = d(2027, 1, 31);
    assert_eq!(
        multiset(events.clone()),
        multiset([
            external(Kind::Deposit, 100, d(2027, 1, 30), dec!(10.00)),
            interest_adjusted(100, d(2027, 1, 30), dec!(0.0004109589)),
            interest_adjusted(100, jan31, dec!(0.0004109589)),
            interest_adjusted(100, d(2027, 2, 1), dec!(0.0003287671)),
            month_end_adjusted(100, Item::FeeCharged, jan31, dec!(2.00)),
            month_end_adjusted(100, Item::FeeWaived, jan31, dec!(-2.00)),
        ])
    );
    let p = m.positions(key);
    assert_eq!(p.balance, dec!(8.00));
    assert_eq!(p.fees_charged, dec!(5.00));
    assert_eq!(p.fees_waived, dec!(0.00));
    assert_eq!(p.interest_paid, dec!(0));
    assert_no_zero(&events);
}

// ---------------------------------------------------------------------------------------------
// deposit-product.md, "Acceptance tests"

#[test]
fn repeated_back_dating_adjusts_only_by_its_own_effect() {
    let (mut m, key) = seeded(dec!(9000.00));
    m.roll(key, d(2027, 1, 10), Booking::OwnDay);
    m.post(
        key,
        deposit(10, dec!(2000.00), d(2027, 1, 7)),
        d(2027, 1, 10),
        d(2027, 1, 10),
    );
    m.roll(key, d(2027, 1, 11), Booking::OwnDay);
    let events = m.post(
        key,
        deposit(11, dec!(1000.00), d(2027, 1, 8)),
        d(2027, 1, 11),
        d(2027, 1, 11),
    );
    assert_eq!(
        multiset(events),
        multiset([
            external(Kind::Deposit, 11, d(2027, 1, 8), dec!(1000.00)),
            interest_adjusted(11, d(2027, 1, 8), dec!(0.0547945205)),
            interest_adjusted(11, d(2027, 1, 9), dec!(0.0547945205)),
            interest_adjusted(11, d(2027, 1, 10), dec!(0.0547945205)),
        ])
    );
}

#[test]
fn two_months_the_fee_then_a_waiver() {
    let (mut m, key) = seeded(dec!(800.00));
    m.roll(key, d(2027, 2, 1), Booking::OwnDay);
    assert_eq!(m.positions(key).fees_charged, dec!(5.00));
    // Topped up to 25,000.00 on 1 February.
    post_on(&mut m, key, deposit(1, dec!(24204.18), d(2027, 2, 1)));
    let events = m.roll(key, d(2027, 3, 1), Booking::OwnDay);
    let feb28 = d(2027, 2, 28);
    let fee: Vec<_> = on_value_day(&events, feb28)
        .into_keys()
        .filter(|e| {
            matches!(e, Expected::Posted { posting_type, .. }
                if matches!(posting_type, PostingType::Fee | PostingType::FeeWaived))
        })
        .collect();
    assert_eq!(
        fee,
        vec![scheduled(
            EventType::FeeWaived,
            PostingType::FeeWaived,
            feb28,
            dec!(5.00)
        )]
    );
}

#[test]
fn opening_dates_capitalise_at_month_end_and_pay_no_fee_in_the_opening_month() {
    for (n, opened, first_end, second_end) in [
        (1, d(2027, 2, 10), d(2027, 2, 28), d(2027, 3, 31)),
        (2, d(2027, 4, 30), d(2027, 4, 30), d(2027, 5, 31)),
        (3, d(2026, 11, 30), d(2026, 11, 30), d(2026, 12, 31)),
    ] {
        let mut m = Model::new();
        let key = id(n);
        assert_eq!(
            m.open(key, TRANSIT, opened),
            vec![Expected::AccountOpened {
                txn_id: key,
                opened_on: opened,
            }]
        );
        post_on(&mut m, key, deposit(100 + n, dec!(20000.00), opened));
        let events = m.roll(key, second_end.tomorrow().unwrap(), Booking::OwnDay);
        let types = |day: Date| -> Vec<PostingType> {
            on_value_day(&events, day)
                .into_keys()
                .filter_map(|e| match e {
                    Expected::Posted { posting_type, .. } => Some(posting_type),
                    _ => None,
                })
                .collect()
        };
        assert_eq!(
            types(first_end),
            vec![
                PostingType::Accrual,
                PostingType::Capitalise,
                PostingType::WithholdingTax
            ],
            "opened {opened}: capitalised, no fee decision in the opening month"
        );
        assert_eq!(
            types(second_end),
            vec![
                PostingType::Accrual,
                PostingType::Capitalise,
                PostingType::WithholdingTax,
                PostingType::FeeWaived,
            ],
            "opened {opened}: the next month has a fee decision"
        );
        // The opening month's minimum is 0 until its month-end.
        let (p, _) = day_closed(&events, opened);
        let want = if opened == first_end {
            SENTINEL
        } else {
            dec!(0)
        };
        assert_eq!(p.min_monthly_balance, want);
        assert_eq!(m.state(key).open_day, second_end.tomorrow().unwrap());
    }
}
