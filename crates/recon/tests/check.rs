//! Task 6: the GL and read-store checks (contract 5), against fakes.
mod support;

use futures::future::BoxFuture;
use jiff::civil::{Date, date};
use jiff::{SignedDuration, Timestamp};
use recon::check::{Checker, OVERDUE, Ours, Source, SourceDay, compare};
use recon::error::ReconError;
use rust_decimal_macros::dec;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use support::{Chain, T1, feed, recon};

const D1: Date = date(2027, 2, 2);
const D2: Date = date(2027, 2, 3);

fn t0() -> Timestamp {
    "2027-02-03T01:00:00Z".parse().unwrap()
}

/// A report of transit 1 on D1: account 1 deposits 100 and 50, account 2 withdraws 30.
fn report() -> Ours {
    let mut r = recon();
    let a = Chain::new(1, T1)
        .open(D1)
        .deposit(dec!(100), D1)
        .deposit(dec!(50), D1)
        .close(D1);
    let b = Chain::new(2, T1)
        .open(D1)
        .deposit(dec!(40), D1)
        .post("withdrawal", dec!(30), D1, D1)
        .close(D1);
    feed(&mut r, &a);
    feed(&mut r, &b);
    let counted = r.counted(T1, D1);
    let read = |id: i64, c: &Chain| recon::state::LedgerRead {
        sent: r.applied(id),
        snapshot: Some(c.snapshot(D1, D2)),
    };
    let reads = BTreeMap::from([(1, read(1, &a)), (2, read(2, &b))]);
    Ours::of(&r.report(T1, D1, &reads).unwrap(), counted)
}

fn agreeing() -> SourceDay {
    SourceDay {
        accounts: BTreeSet::from([1, 2]),
        failed: BTreeSet::new(),
        totals: BTreeMap::from([
            (("deposit".to_string(), false), (3, dec!(190))),
            (("withdrawal".to_string(), false), (1, dec!(30))),
        ]),
        posting_types: None,
        damaged: Vec::new(),
    }
}

#[test]
fn agreeing_totals_give_no_difference() {
    let r = report();
    let c = compare(&r, "gl", &agreeing());
    assert!(c.differences.is_empty(), "{c:?}");
    assert!(c.missing_accounts.is_empty() && c.unknown_accounts.is_empty());
    assert!(c.late_day_closed.is_empty());
    assert_eq!(c.path(), "reports/dt=2027-02-02/transit=1/checks-gl.json");
}

#[test]
fn a_missing_type_a_different_count_and_a_different_sum_are_differences() {
    let r = report();
    let mut s = agreeing();
    s.totals.remove(&("withdrawal".to_string(), false));
    s.totals.insert(("deposit".into(), false), (2, dec!(190)));
    let c = compare(&r, "gl", &s);
    assert_eq!(c.differences.len(), 2, "{c:?}");
    let mut s = agreeing();
    s.totals
        .insert(("deposit".into(), false), (3, dec!(190.01)));
    let c = compare(&r, "gl", &s);
    assert_eq!(c.differences.len(), 1);
    assert_eq!(c.differences[0].source_amount, dec!(190.01));
}

#[test]
fn totals_of_one_posting_type_are_summed_over_event_types_and_items() {
    let mut r = report();
    let mut fee = r.totals[0].clone();
    fee.posting_type = "fee".into();
    fee.count = 1;
    let mut other = fee.clone();
    (fee.item, fee.amount) = (Some("monthly".into()), dec!(5));
    (other.item, other.amount) = (Some("overdraft".into()), dec!(-2));
    r.totals.extend([fee, other]);
    let mut s = agreeing();
    s.totals.insert(("fee".into(), false), (2, dec!(3)));
    assert!(compare(&r, "gl", &s).differences.is_empty());
}

#[test]
fn a_source_keeping_some_types_is_compared_on_those_only() {
    let r = report();
    let mut s = agreeing();
    s.totals.remove(&("withdrawal".to_string(), false));
    s.posting_types = Some(BTreeSet::from(["deposit".to_string()]));
    assert!(compare(&r, "readstore", &s).differences.is_empty());
}

#[test]
fn an_account_counted_here_and_not_by_the_source_is_missing() {
    let r = report();
    let mut s = agreeing();
    s.accounts = BTreeSet::from([1, 9]);
    let c = compare(&r, "gl", &s);
    assert_eq!(c.missing_accounts, vec![2]);
    assert_eq!(c.unknown_accounts, vec![9]);
}

/// LedgerTM addition 4: the GL closed D taking account 2 as announced failed; reconciliation
/// reported D after 2's `day_closed` for D arrived.
#[test]
fn a_day_closed_after_the_gl_closed_the_day_is_reported() {
    let r = report();
    assert!(r.failed.is_empty());
    let mut gl = agreeing();
    gl.failed = BTreeSet::from([2]);
    let c = compare(&r, "gl", &gl);
    assert_eq!(c.late_day_closed, vec![2]);
    assert_eq!(c.source_failed, vec![2]);
    assert!(c.differences.is_empty(), "the failed list is not compared");
}

#[test]
fn each_source_gets_its_check_when_it_closes_the_day() {
    let r = report();
    let mut k = Checker::new(vec!["gl".into(), "readstore".into()]);
    let counted = r.counted.clone();
    k.reported(r, t0());
    assert_eq!(
        k.waiting(),
        vec![
            (T1, D1, "gl".to_string(), counted.clone()),
            (T1, D1, "readstore".to_string(), counted.clone()),
        ]
    );
    k.answered(T1, D1, "gl", agreeing());
    let due = k.due();
    assert_eq!(
        due.len(),
        1,
        "the read store does not hold back the GL's check"
    );
    assert_eq!(
        due[0].path(),
        "reports/dt=2027-02-02/transit=1/checks-gl.json"
    );
    assert!(k.due().is_empty(), "built once");
    assert_eq!(
        k.waiting(),
        vec![(T1, D1, "readstore".to_string(), counted)]
    );
    // a second answer for a written check is ignored
    k.answered(T1, D1, "gl", agreeing());
    assert!(k.due().is_empty());

    k.answered(T1, D1, "readstore", agreeing());
    let due = k.due();
    assert_eq!(
        due[0].path(),
        "reports/dt=2027-02-02/transit=1/checks-readstore.json"
    );
    assert!(k.waiting().is_empty());
}

#[test]
fn a_source_waiting_over_a_day_is_logged_once_a_day() {
    let r = report();
    let mut k = Checker::new(vec!["gl".into(), "readstore".into()]);
    k.reported(r, t0());
    k.answered(T1, D1, "gl", agreeing());
    k.due();
    let later = |h: i64| t0() + SignedDuration::from_hours(h);
    assert!(k.overdue(later(23)).is_empty());
    let late = vec![(T1, D1, "readstore".to_string())];
    assert_eq!(k.overdue(later(24)), late);
    assert!(k.overdue(later(30)).is_empty(), "once a day");
    assert_eq!(k.overdue(later(24) + OVERDUE), late);
    k.answered(T1, D1, "readstore", agreeing());
    k.due();
    assert!(k.overdue(later(100)).is_empty(), "closed");
}

#[test]
fn a_restored_checker_asks_again_for_what_was_not_built() {
    let r = report();
    let mut k = Checker::new(vec!["gl".into(), "readstore".into()]);
    k.reported(r, t0());
    k.answered(T1, D1, "gl", agreeing());
    k.due();
    k.answered(T1, D1, "readstore", agreeing());
    // saved before the read store's check is built
    let saved: Vec<_> = serde_json::from_slice(&serde_json::to_vec(&k.save()).unwrap()).unwrap();
    let k = Checker::restore(vec!["gl".into(), "readstore".into()], saved);
    assert_eq!(k.waiting().len(), 1);
    assert_eq!(k.waiting()[0].2, "readstore");
    assert_eq!(k.late_kind(T1, D1), Some("day_closed_after_gl"));
}

/// The GL's check is written: a later `day_closed` for D is a late arrival of that kind.
#[test]
fn a_day_closed_after_the_gl_check_is_a_late_arrival() {
    let r = report();
    let mut k = Checker::new(vec!["gl".into(), "readstore".into()]);
    k.reported(r, t0());
    assert_eq!(k.late_kind(T1, D1), None);
    k.answered(T1, D1, "readstore", agreeing());
    k.due();
    assert_eq!(k.late_kind(T1, D1), None, "only the GL's check counts");
    k.answered(T1, D1, "gl", agreeing());
    k.due();
    assert_eq!(k.late_kind(T1, D1), Some("day_closed_after_gl"));

    let mut rc = recon::state::Recon::new(vec![support::product()], D1, BTreeMap::from([(T1, D1)]));
    let late = Chain::new(3, T1).open(D1).deposit(dec!(5), D1).close(D1);
    feed(&mut rc, &late);
    assert_eq!(rc.late_due(), vec![(T1, D1, 3)]);
    let read = recon::state::LedgerRead {
        sent: rc.applied(3),
        snapshot: Some(late.snapshot(D1, D2)),
    };
    let mut arrival = rc.late(T1, D1, 3, &read);
    arrival.kind = k.late_kind(T1, D1).map(str::to_string);
    let v: serde_json::Value = serde_json::from_slice(&arrival.to_bytes()).unwrap();
    assert_eq!(v["kind"], "day_closed_after_gl");
}

/// A fake that answers once the day is closed, and records the accounts it was asked with.
struct Fake {
    answer: Option<SourceDay>,
    asked: Mutex<Vec<Vec<i64>>>,
}

impl Source for Fake {
    fn name(&self) -> &str {
        "fake"
    }
    fn day<'a>(
        &'a self,
        _: i32,
        _: Date,
        counted: &'a [i64],
    ) -> BoxFuture<'a, Result<Option<SourceDay>, ReconError>> {
        self.asked.lock().unwrap().push(counted.to_vec());
        let a = self.answer.clone();
        Box::pin(async move { Ok(a) })
    }
}

#[tokio::test]
async fn a_source_is_asked_with_the_accounts_counted_and_answers_none_until_closed() {
    let none = Fake {
        answer: None,
        asked: Mutex::new(Vec::new()),
    };
    assert_eq!(none.day(T1, D1, &[1, 2]).await.unwrap(), None);
    assert_eq!(*none.asked.lock().unwrap(), vec![vec![1, 2]]);
    let s: &dyn Source = &Fake {
        answer: Some(agreeing()),
        asked: Mutex::new(Vec::new()),
    };
    assert_eq!(
        s.day(T1, D1, &[1, 2]).await.unwrap().unwrap().totals.len(),
        2
    );
}
