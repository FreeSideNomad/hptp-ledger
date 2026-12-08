//! Task 6: the GL and read-store checks, against fakes.
mod support;

use jiff::civil::{Date, date};
use recon::check::{Checker, Source, SourceDay, compare};
use recon::error::ReconError;
use recon::report::DayReport;
use rust_decimal_macros::dec;
use std::collections::{BTreeMap, BTreeSet};
use support::{Chain, T1, feed, recon};

const D1: Date = date(2027, 2, 2);
const D2: Date = date(2027, 2, 3);

/// A report of transit 1 on D1: account 1 deposits 100 and 50, account 2 withdraws 30.
fn report() -> (DayReport, Vec<i64>) {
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
    let reads = BTreeMap::from([(1, Some(a.snapshot(D1, D2))), (2, Some(b.snapshot(D1, D2)))]);
    (r.report(T1, D1, &reads).unwrap(), counted)
}

fn agreeing() -> SourceDay {
    SourceDay {
        accounts: Some(BTreeSet::from([1, 2])),
        totals: BTreeMap::from([
            (("deposit".to_string(), false), (3, dec!(190))),
            (("withdrawal".to_string(), false), (1, dec!(30))),
        ]),
        posting_types: None,
    }
}

#[test]
fn agreeing_totals_give_no_difference() {
    let (r, counted) = report();
    let c = compare(&r, &counted, "gl", &agreeing());
    assert!(c.differences.is_empty(), "{c:?}");
    assert!(c.missing_accounts.is_empty() && c.unknown_accounts.is_empty());
}

#[test]
fn a_missing_type_a_different_count_and_a_different_sum_are_differences() {
    let (r, counted) = report();
    let mut s = agreeing();
    s.totals.remove(&("withdrawal".to_string(), false));
    s.totals.insert(("deposit".into(), false), (2, dec!(190)));
    let c = compare(&r, &counted, "gl", &s);
    assert_eq!(c.differences.len(), 2, "{c:?}");
    let mut s = agreeing();
    s.totals
        .insert(("deposit".into(), false), (3, dec!(190.01)));
    let c = compare(&r, &counted, "gl", &s);
    assert_eq!(c.differences.len(), 1);
    assert_eq!(c.differences[0].source_amount, dec!(190.01));
}

#[test]
fn a_source_keeping_some_types_is_compared_on_those_only() {
    let (r, counted) = report();
    let mut s = agreeing();
    s.totals.remove(&("withdrawal".to_string(), false));
    s.posting_types = Some(BTreeSet::from(["deposit".to_string()]));
    assert!(compare(&r, &counted, "store", &s).differences.is_empty());
}

#[test]
fn an_account_counted_here_and_not_by_the_gl_is_missing() {
    let (r, counted) = report();
    let mut s = agreeing();
    s.accounts = Some(BTreeSet::from([1, 9]));
    let c = compare(&r, &counted, "gl", &s);
    assert_eq!(c.missing_accounts, vec![2]);
    assert_eq!(c.unknown_accounts, vec![9]);
}

#[test]
fn checks_wait_for_every_source() {
    let (r, counted) = report();
    let mut k = Checker::new(vec!["gl".into(), "store".into()]);
    k.reported(r, counted);
    k.answered(T1, D1, "gl", agreeing(), BTreeSet::from([1, 2]));
    assert!(k.due().is_empty());
    assert_eq!(k.waiting(), vec![(T1, D1, "store".to_string())]);
    k.answered(T1, D1, "store", agreeing(), BTreeSet::from([1, 2]));
    let due = k.due();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].path(), "reports/dt=2027-02-02/transit=1/checks.json");
    assert!(k.due().is_empty(), "built once");
}

/// LedgerTM addition 2: the GL closed D without account 2, then 2's `day_closed` for D arrived.
#[test]
fn a_day_closed_after_the_gls_answer_is_reported() {
    let (r, counted) = report();
    let mut gl = agreeing();
    gl.accounts = Some(BTreeSet::from([1]));
    let mut k = Checker::new(vec!["gl".into()]);
    // when the GL's answer was first seen, only account 1 had closed D1
    k.answered(T1, D1, "gl", gl, BTreeSet::from([1]));
    k.reported(r, counted);
    let due = k.due();
    assert_eq!(due[0].checks[0].late_day_closed, vec![2]);
    assert_eq!(due[0].checks[0].missing_accounts, vec![2]);

    // checks.json is written: a later day_closed for D1 is a late arrival of that kind
    assert_eq!(k.late_kind(T1, D1), Some("day_closed_after_gl"));
    let mut rc = recon::state::Recon::new(vec![support::product()], D1, BTreeMap::from([(T1, D1)]));
    let late = Chain::new(3, T1).open(D1).deposit(dec!(5), D1).close(D1);
    feed(&mut rc, &late);
    assert_eq!(rc.late_due(), vec![(T1, D1, 3)]);
    let mut arrival = rc.late(T1, D1, 3, Some(&late.snapshot(D1, D2)));
    arrival.kind = k.late_kind(T1, D1).map(str::to_string);
    let v: serde_json::Value = serde_json::from_slice(&arrival.to_bytes()).unwrap();
    assert_eq!(v["kind"], "day_closed_after_gl");
}

struct Fake(Option<SourceDay>);

impl Source for Fake {
    fn name(&self) -> &str {
        "fake"
    }
    async fn day(&self, _: i32, _: Date) -> Result<Option<SourceDay>, ReconError> {
        Ok(self.0.clone())
    }
}

#[tokio::test]
async fn a_source_answers_none_until_it_has_closed_the_day() {
    assert_eq!(Fake(None).day(T1, D1).await.unwrap(), None);
    let s = Fake(Some(agreeing()));
    assert_eq!(s.day(T1, D1).await.unwrap().unwrap().totals.len(), 2);
}
