//! `Tracker` (contract 4, "A transit's days").
mod support;

use completeness::{AccountProgress, Diverged, Tracker};
use support::*;

/// Account `id` in `transit`, opened 1 January, closed through `closed`.
fn account(id: i64, transit: i32, closed: Option<&str>) -> AccountProgress {
    let mut s = snapshot(3, Some("h3"), "2027-01-01");
    s.account_id = id;
    s.transit_id = transit;
    let mut p = AccountProgress::from_snapshot(&s, t0());
    p.closed_through = closed.map(d);
    p
}

#[test]
fn a_transit_is_complete_when_every_account_is_done() {
    let mut t = Tracker::default();
    t.upsert(account(2, 1, Some("2027-01-04")));
    t.upsert(account(1, 1, Some("2027-01-03")));
    t.upsert(account(3, 1, Some("2027-01-02")));
    assert!(t.is_complete(1, d("2027-01-02")));
    assert!(!t.is_complete(1, d("2027-01-04")));
    assert_eq!(t.waiting_for(1, d("2027-01-04")), vec![1, 3]);
    assert_eq!(t.waiting_for(1, d("2027-01-02")), Vec::<i64>::new());
    assert_eq!(t.len(), 3);
    assert_eq!(t.get(2).unwrap().account_id, 2);
}

#[test]
fn a_transit_with_no_account_is_complete() {
    let t = Tracker::default();
    assert!(t.is_complete(9, d("2027-01-04")));
}

#[test]
fn a_diverged_account_holds_only_days_it_has_not_done() {
    let mut t = Tracker::default();
    let mut a = account(1, 1, Some("2027-01-03"));
    a.diverged = Some(Diverged::due_now(5));
    t.upsert(a);
    t.upsert(account(2, 1, Some("2027-01-04")));
    assert!(t.is_complete(1, d("2027-01-03")));
    assert_eq!(t.waiting_for(1, d("2027-01-04")), vec![1]);
}

#[test]
fn remove_and_move_change_the_transits() {
    let mut t = Tracker::default();
    t.upsert(account(1, 1, None));
    t.upsert(account(2, 1, Some("2027-01-04")));
    assert!(!t.is_complete(1, d("2027-01-04")));
    t.remove(1);
    assert!(t.is_complete(1, d("2027-01-04")));
    t.upsert(account(2, 2, None));
    assert!(t.is_complete(1, d("2027-01-04")));
    assert_eq!(t.waiting_for(2, d("2027-01-04")), vec![2]);
    assert_eq!(t.len(), 1);
}

#[test]
fn retry_due_lists_only_diverged_accounts_that_are_due() {
    let mut t = Tracker::default();
    let mut a = account(1, 1, None);
    a.fail_repair(t0(), 5);
    let mut b = account(2, 1, None);
    b.fail_repair(t0() + jiff::SignedDuration::from_secs(30), 5);
    t.upsert(a);
    t.upsert(b);
    t.upsert(account(3, 1, None));
    let now = t0() + jiff::SignedDuration::from_secs(70);
    assert_eq!(t.retry_due(now), vec![1]);
    assert_eq!(t.diverged(), vec![1, 2]);
}

#[test]
fn a_record_without_a_transit_is_diverged_and_in_no_transit() {
    let mut t = Tracker::default();
    let mut p = AccountProgress::new(5);
    p.fail_repair(t0(), 1);
    t.upsert(p);
    assert_eq!(t.diverged(), vec![5]);
    assert!(t.is_complete(1, d("2027-01-04")));
    assert_eq!(t.retry_due(t0() + days(1)), vec![5]);
}
