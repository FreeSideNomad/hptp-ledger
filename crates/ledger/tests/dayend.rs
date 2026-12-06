mod support;

use ledger::dayend::{self, Rolled};
use ledger::store::AccountRow;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use support::{broken_v2, d, doubled_v2, v2};
use transaction_rules::{
    Account, AccountTypeRuntime, ExternalTransaction, OpenParams, PostOutcome,
};

/// Opened 1 January 2027 with `amount` deposited; postings taken.
fn opened(rt: &AccountTypeRuntime, amount: Decimal) -> Account {
    let mut acc = rt
        .open_live(OpenParams {
            start_date: Some(d(2027, 1, 1)),
            ..Default::default()
        })
        .unwrap();
    let deposit = ExternalTransaction {
        transaction_type: "deposit".into(),
        amount,
        value_date: d(2027, 1, 1),
    };
    assert_eq!(rt.post(&mut acc, &deposit).unwrap(), PostOutcome::Posted);
    rt.take_postings(&mut acc);
    acc
}

/// An account of the broken product opened with 950,000.00, as the fixed product loads it from
/// storage.
fn fixed() -> (AccountTypeRuntime, Account) {
    let broken = broken_v2();
    let state = broken.save_state(&opened(&broken, dec!(950000))).unwrap();
    let rt = v2();
    let acc = rt.load_state(state).unwrap();
    (rt, acc)
}

fn roll(
    rt: &AccountTypeRuntime,
    acc: &mut Account,
    pending: Option<transaction_rules::Pending>,
    flagged: Option<jiff::civil::Date>,
    to: jiff::civil::Date,
    announced: bool,
) -> Rolled {
    dayend::roll_to(
        rt,
        7,
        acc,
        d(2027, 1, 1),
        pending,
        flagged,
        to,
        announced,
        to,
    )
    .unwrap()
}

#[test]
fn rolling_with_the_stored_pending_equals_advancing() {
    let rt = v2();
    let mut acc = opened(&rt, dec!(1000));
    let mut reference = acc.clone();
    let pending = rt.pending(&acc).unwrap();
    let rolled = roll(
        &rt,
        &mut acc,
        Some(pending.clone()),
        None,
        d(2027, 1, 2),
        false,
    );
    rt.advance(&mut reference, d(2027, 1, 2)).unwrap();
    let advanced = rt.take_postings(&mut reference);
    assert_eq!(rolled.days.len(), 1);
    let day = &rolled.days[0];
    assert_eq!(
        (day.day, day.booking_date, day.late),
        (d(2027, 1, 1), d(2027, 1, 1), false)
    );
    assert_eq!(day.postings, advanced);
    assert_eq!(day.positions, pending.snapshot);
    assert_eq!(acc.positions, reference.positions);
    assert_eq!(rolled.open_day, d(2027, 1, 2));
    assert_eq!(rolled.pending, Some(rt.pending(&reference).unwrap()));
    assert_eq!((rolled.failed, rolled.reason), (None, None));
}

#[test]
fn a_stale_pending_is_recomputed_not_a_failure() {
    let rt = v2();
    let mut acc = opened(&rt, dec!(1000));
    let stale = rt.pending(&acc).unwrap();
    let more = ExternalTransaction {
        transaction_type: "deposit".into(),
        amount: dec!(500),
        value_date: d(2027, 1, 1),
    };
    rt.post(&mut acc, &more).unwrap();
    rt.take_postings(&mut acc);
    let fresh = rt.pending(&acc).unwrap();
    let rolled = roll(&rt, &mut acc, Some(stale), None, d(2027, 1, 2), false);
    assert_eq!(rolled.days[0].postings, fresh.postings);
    assert_eq!(rolled.days[0].positions, fresh.snapshot);
    assert_eq!(rolled.failed, None);
}

#[test]
fn an_idle_account_rolls_each_day_booked_on_that_day() {
    let rt = v2();
    let mut acc = opened(&rt, dec!(1000));
    let mut reference = acc.clone();
    let rolled = roll(&rt, &mut acc, None, None, d(2027, 1, 4), false);
    let days: Vec<_> = rolled
        .days
        .iter()
        .map(|r| (r.day, r.booking_date))
        .collect();
    assert_eq!(
        days,
        [
            (d(2027, 1, 1), d(2027, 1, 1)),
            (d(2027, 1, 2), d(2027, 1, 2)),
            (d(2027, 1, 3), d(2027, 1, 3))
        ]
    );
    rt.advance(&mut reference, d(2027, 1, 4)).unwrap();
    let all: Vec<_> = rolled
        .days
        .iter()
        .flat_map(|r| r.postings.clone())
        .collect();
    assert_eq!(all, rt.take_postings(&mut reference));
    assert_eq!(rolled.open_day, d(2027, 1, 4));
    assert_eq!(rolled.pending, Some(rt.pending(&reference).unwrap()));
}

#[test]
fn nothing_due_keeps_the_stored_pending_and_retries_a_flag() {
    let rt = v2();
    let mut acc = opened(&rt, dec!(1000));
    let pending = rt.pending(&acc).unwrap();
    let rolled = roll(
        &rt,
        &mut acc,
        Some(pending.clone()),
        None,
        d(2027, 1, 1),
        false,
    );
    assert_eq!((rolled.days.len(), rolled.open_day), (0, d(2027, 1, 1)));
    assert_eq!(rolled.pending, Some(pending.clone()));
    // flagged today with nothing due: the touch retries the day-end, and it now computes
    let rolled = roll(
        &rt,
        &mut acc,
        None,
        Some(d(2027, 1, 1)),
        d(2027, 1, 1),
        false,
    );
    assert_eq!(
        (rolled.pending, rolled.failed, rolled.reason),
        (Some(pending), None, None)
    );
}

#[test]
fn a_day_end_that_cannot_be_computed_stops_the_roll_on_that_day() {
    let rt = broken_v2();
    let mut acc = opened(&rt, dec!(950000));
    let before = acc.positions.clone();
    let rolled = roll(&rt, &mut acc, None, None, d(2027, 1, 3), false);
    assert!(rolled.days.is_empty());
    assert_eq!(
        (rolled.open_day, rolled.failed),
        (d(2027, 1, 1), Some(d(2027, 1, 1)))
    );
    assert!(rolled.reason.unwrap().contains("division by zero"));
    assert_eq!(acc.positions, before);
}

#[test]
fn a_pending_day_end_computed_by_another_product_is_dropped() {
    let doubled = doubled_v2();
    let acc = opened(&doubled, dec!(36500));
    let row = AccountRow {
        id: 1,
        transit_id: 1,
        time_zone: "America/Toronto".into(),
        product: "everyday_savings".into(),
        opened_on: d(2027, 1, 1),
        open_day: d(2027, 1, 1),
        engine_state: serde_json::to_value(doubled.save_state(&acc).unwrap()).unwrap(),
        pending: Some(dayend::store_pending(&doubled, doubled.pending(&acc).unwrap()).unwrap()),
        version: 2,
        day_end_failed: None,
        failure_announced: false,
    };
    assert!(dayend::load(&doubled, &row).unwrap().1.is_some());
    assert_eq!(dayend::load(&v2(), &row).unwrap().1, None);
}

#[test]
fn every_day_a_repair_rolls_after_the_announcement_is_late() {
    // flagged for 1 January, day_end_failed published; fixed and rolled on 4 January
    let (rt, mut acc) = fixed();
    let rolled = dayend::roll_to(
        &rt,
        7,
        &mut acc,
        d(2027, 1, 1),
        None,
        Some(d(2027, 1, 1)),
        d(2027, 1, 4),
        true,
        d(2027, 1, 4),
    )
    .unwrap();
    let booked: Vec<_> = rolled
        .days
        .iter()
        .map(|r| (r.day, r.booking_date, r.late))
        .collect();
    assert_eq!(
        booked,
        [
            (d(2027, 1, 1), d(2027, 1, 4), true),
            (d(2027, 1, 2), d(2027, 1, 4), true),
            (d(2027, 1, 3), d(2027, 1, 4), true)
        ]
    );
    assert_eq!(rolled.failed, None);
}

#[test]
fn a_flag_cleared_before_its_announcement_books_each_day_on_its_own_day() {
    let (rt, mut acc) = fixed();
    let rolled = roll(
        &rt,
        &mut acc,
        None,
        Some(d(2027, 1, 1)),
        d(2027, 1, 3),
        false,
    );
    let booked: Vec<_> = rolled
        .days
        .iter()
        .map(|r| (r.day, r.booking_date, r.late))
        .collect();
    assert_eq!(
        booked,
        [
            (d(2027, 1, 1), d(2027, 1, 1), false),
            (d(2027, 1, 2), d(2027, 1, 2), false)
        ]
    );
    assert_eq!(rolled.failed, None);
}

#[test]
fn a_roll_whose_next_day_cannot_be_computed_books_the_day_and_flags_the_next() {
    // 899,999.99 on 31 January: that day's accrual works, its capitalisation lifts the balance
    // over 900,000.00, so 1 February's day-end can't be computed.
    let rt = broken_v2();
    let mut acc = rt
        .open_live(OpenParams {
            start_date: Some(d(2027, 1, 31)),
            ..Default::default()
        })
        .unwrap();
    let deposit = ExternalTransaction {
        transaction_type: "deposit".into(),
        amount: dec!(899999.99),
        value_date: d(2027, 1, 31),
    };
    rt.post(&mut acc, &deposit).unwrap();
    rt.take_postings(&mut acc);
    let rolled = dayend::roll_to(
        &rt,
        7,
        &mut acc,
        d(2027, 1, 31),
        None,
        None,
        d(2027, 2, 1),
        false,
        d(2027, 2, 1),
    )
    .unwrap();
    assert_eq!(rolled.days.len(), 1);
    assert_eq!(
        (rolled.open_day, rolled.failed, rolled.pending),
        (d(2027, 2, 1), Some(d(2027, 2, 1)), None)
    );
}

/// The log lines written while `f` runs.
fn logged(f: impl FnOnce()) -> String {
    use std::sync::{Arc, Mutex};
    #[derive(Clone)]
    struct Buf(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Buf {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let buf = Buf(Arc::new(Mutex::new(Vec::new())));
    let out = buf.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || out.clone())
        .with_ansi(false)
        .finish();
    tracing::subscriber::with_default(subscriber, f);
    String::from_utf8(buf.0.lock().unwrap().clone()).unwrap()
}

#[test]
fn a_failed_day_end_is_logged_with_its_account() {
    let broken = broken_v2();
    let mut acc = opened(&broken, dec!(950000));
    let log = logged(|| {
        dayend::roll_to(
            &broken,
            42,
            &mut acc,
            d(2027, 1, 1),
            None,
            None,
            d(2027, 1, 2),
            false,
            d(2027, 1, 2),
        )
        .unwrap();
        dayend::pending_or_flag(&broken, 42, &acc, d(2027, 1, 1)).unwrap();
    });
    assert_eq!(log.matches("account_id=42").count(), 2, "{log}");
}
