//! The reference model's failure operations (plan 10 spec, "Failures"; index item 6) and the rest
//! of its interface.

mod common;

use common::*;
use harness_model::{AccountState, Booking, Expected, Kind, Model, PostingType, Reason, multiset};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

// ---------------------------------------------------------------------------------------------
// Failures (spec, "Failures"; index item 6)

#[test]
fn a_failure_announced_at_two_midnights_is_repaired_late_on_f_plus_2() {
    let mut m = Model::new();
    let key = id(11);
    let f = d(2027, 2, 10);
    let f1 = d(2027, 2, 11);
    let f2 = d(2027, 2, 12);
    m.open(key, TRANSIT, d(2027, 2, 1));
    post_on(&mut m, key, deposit(1, dec!(1000.00), d(2027, 2, 1)));
    m.roll(key, f, Booking::OwnDay);
    // The deposit is accepted; the account is flagged on F.
    let e = post_on(&mut m, key, deposit(2, dec!(5000.00), f));
    assert_eq!(e, vec![external(Kind::Deposit, 2, f, dec!(5000.00))]);
    m.flag(key, f);
    assert_eq!(
        m.state(key),
        AccountState {
            open_day: f,
            closed_through: Some(d(2027, 2, 9)),
            failed_through: None,
            failed_day: Some(f),
        }
    );
    // The midnights after F and F + 1.
    assert_eq!(
        m.announce(key, f1),
        Expected::DayEndFailed { day: f, since: f }
    );
    assert_eq!(
        m.announce(key, f2),
        Expected::DayEndFailed { day: f1, since: f }
    );
    assert_eq!(
        m.expected(key, f1),
        multiset([Expected::DayEndFailed { day: f, since: f }])
    );
    // The repair on F + 2 rolls F and F + 1, booked on F + 2, late.
    let events = m.roll(key, f2, Booking::Late(f2));
    let (pf, late_f) = day_closed(&events, f);
    let (_, late_f1) = day_closed(&events, f1);
    assert!(late_f && late_f1);
    assert_eq!(pf.balance, dec!(6000.00));
    assert_eq!(
        on_value_day(&events, f),
        multiset([accrual(f, dec!(0.2465753425))])
    );
    assert_eq!(
        on_value_day(&events, f1),
        multiset([accrual(f1, dec!(0.2465753425))])
    );
    // Everything is booked on F + 2; nothing more on F or F + 1.
    assert_eq!(
        m.expected(key, f2),
        multiset(
            events
                .iter()
                .cloned()
                .chain([Expected::DayEndFailed { day: f1, since: f }])
        )
    );
    assert_eq!(
        m.expected(key, f1),
        multiset([Expected::DayEndFailed { day: f, since: f }])
    );
    assert_eq!(
        m.state(key),
        AccountState {
            open_day: f2,
            closed_through: Some(f1),
            failed_through: Some(f1),
            failed_day: None,
        }
    );
    // The parked deposit, retried on F + 2: booked on F + 2, value-dated F + 1, back-valued.
    let e = m.post(key, deposit(3, dec!(1000.00), f1), f1, f2);
    assert_eq!(
        multiset(e),
        multiset([
            external(Kind::Deposit, 3, f1, dec!(1000.00)),
            // 7,000.00 accrues 105.00 / 365 = 0.2876712329, was 0.2465753425
            interest_adjusted(3, f1, dec!(0.0410958904)),
        ])
    );
    // Every posting of F and F + 1 is booked on F + 2, except F's own deposit, booked on F.
    for p in m.postings(key) {
        if (p.value_date == f || p.value_date == f1) && p.txn_id != Some(id(2)) {
            assert_eq!(p.booking_date, f2, "{p:?}");
        }
    }
}

#[test]
fn a_flag_cleared_before_any_announcement_books_days_on_their_own_day() {
    let mut m = Model::new();
    let key = id(12);
    let f2 = d(2027, 2, 12);
    m.open(key, TRANSIT, f2);
    post_on(&mut m, key, deposit(1, dec!(5000.00), f2));
    m.flag(key, f2);
    m.clear(key);
    assert_eq!(m.state(key).failed_day, None);
    let events = m.roll(key, f2.tomorrow().unwrap(), Booking::OwnDay);
    let (_, late) = day_closed(&events, f2);
    assert!(!late);
    assert!(
        m.expected(key, f2)
            .contains_key(&accrual(f2, dec!(0.2054794521)))
    );
    assert!(
        !m.expected(key, f2)
            .keys()
            .any(|e| matches!(e, Expected::DayEndFailed { .. }))
    );
    assert_eq!(m.state(key).failed_through, None);
}

#[test]
fn an_operator_cancel_is_rejected_cancelled_by_operator_on_the_given_day() {
    let mut m = Model::new();
    let key = id(13);
    m.open(key, TRANSIT, d(2027, 2, 1));
    let e = m.cancel(key, id(77), d(2027, 2, 12));
    assert_eq!(
        e,
        Expected::Rejected {
            txn_id: id(77),
            reason: Reason::CancelledByOperator,
        }
    );
    assert_eq!(m.expected(key, d(2027, 2, 12)), multiset([e]));
    assert_eq!(
        Reason::CancelledByOperator.as_str(),
        "cancelled_by_operator"
    );
}

// ---------------------------------------------------------------------------------------------
// The rest of the interface

#[test]
fn a_command_after_midnight_rolls_the_account_first() {
    let mut m = Model::new();
    let key = id(14);
    let jan1 = d(2027, 1, 1);
    m.open(key, TRANSIT, jan1);
    post_on(&mut m, key, deposit(1, dec!(100.00), jan1));
    let jan3 = d(2027, 1, 3);
    m.post(key, deposit(2, dec!(1.00), jan3), jan3, jan3);
    assert_eq!(m.state(key).open_day, jan3);
    assert_eq!(m.state(key).closed_through, Some(d(2027, 1, 2)));
    assert!(
        m.expected(key, jan1)
            .keys()
            .any(|e| matches!(e, Expected::DayClosed { day, late: false, .. } if *day == jan1))
    );
}

#[test]
fn accounts_are_counted_per_transit_from_their_opening_day() {
    let mut m = Model::new();
    m.open(id(1), 1, d(2027, 1, 1));
    m.open(id(2), 1, d(2027, 1, 3));
    m.open(id(3), 2, d(2027, 1, 1));
    assert_eq!(m.counted(1, d(2027, 1, 2)), [id(1)].into());
    assert_eq!(m.counted(1, d(2027, 1, 3)), [id(1), id(2)].into());
    assert_eq!(m.counted(2, d(2027, 1, 3)), [id(3)].into());
}

#[test]
fn postings_carry_booking_and_value_dates_and_sum_to_the_positions() {
    let (mut m, key) = seeded(dec!(5000.00));
    m.roll(key, d(2027, 2, 2), Booking::OwnDay);
    m.post(
        key,
        deposit(20, dec!(1000.00), d(2027, 1, 30)),
        d(2027, 2, 2),
        d(2027, 2, 2),
    );
    let postings = m.postings(key);
    let adjustment = postings
        .iter()
        .find(|p| p.adjustment && p.posting_type == PostingType::Capitalise)
        .unwrap();
    assert_eq!(adjustment.booking_date, d(2027, 2, 2));
    assert_eq!(adjustment.value_date, d(2027, 1, 31));
    assert_eq!(adjustment.amount, dec!(0.08));
    let sum = |t: PostingType| -> Decimal {
        postings
            .iter()
            .filter(|p| p.posting_type == t)
            .map(|p| p.amount)
            .sum()
    };
    assert_eq!(sum(PostingType::Capitalise), m.positions(key).interest_paid);
    assert!(postings.iter().all(|p| !p.amount.is_zero()));
    assert_eq!(
        m.positions(key).by_name().map(|(n, _)| n),
        [
            "balance",
            "accrued",
            "interest_paid",
            "tax_withheld",
            "fees_charged",
            "fees_waived",
            "min_monthly_balance",
        ]
    );
}

#[test]
fn a_flag_cleared_after_an_announcement_rolls_later_days_on_their_own_day() {
    let mut m = Model::new();
    let key = id(16);
    let f = d(2027, 2, 10);
    let f1 = d(2027, 2, 11);
    let f2 = d(2027, 2, 12);
    m.open(key, TRANSIT, f);
    post_on(&mut m, key, deposit(1, dec!(1000.00), f));
    m.flag(key, f);
    m.announce(key, f1);
    m.clear(key);
    // A later command rolls F and F + 1 on their own days: the announcement ended with the flag.
    m.post(key, deposit(2, dec!(1.00), f2), f2, f2);
    for day in [f, f1] {
        let closed: Vec<_> = m
            .expected(key, day)
            .into_keys()
            .filter(|e| matches!(e, Expected::DayClosed { .. }))
            .collect();
        assert_eq!(closed.len(), 1, "{day}");
        assert!(matches!(closed[0], Expected::DayClosed { late: false, .. }));
    }
    assert_eq!(
        m.state(key),
        AccountState {
            open_day: f2,
            closed_through: Some(f1),
            failed_through: Some(f),
            failed_day: None,
        }
    );
}

#[test]
#[should_panic(expected = "late if and only if")]
fn a_late_roll_of_an_unannounced_account_is_refused() {
    let mut m = Model::new();
    let key = id(17);
    m.open(key, TRANSIT, d(2027, 2, 10));
    m.roll(key, d(2027, 2, 11), Booking::Late(d(2027, 2, 11)));
}
