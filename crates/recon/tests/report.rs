//! Task 3: ready days, the day-end report, the ledger check and late arrivals.
mod support;

use jiff::civil::{Date, date};
use ledger::repair::AccountSnapshot;
use recon::report::{DayReport, LedgerBreakKind};
use recon::state::{LedgerRead, Recon};
use rust_decimal_macros::dec;
use serde_json::Value;
use std::collections::BTreeMap;
use support::{Chain, T1, T2, feed, product, recon, seen};

const D0: Date = date(2027, 2, 1);
const D1: Date = date(2027, 2, 2);
const D2: Date = date(2027, 2, 3);

/// The ledger's read of every counted account, with postings from `day`.
fn reads(r: &Recon, chains: &[&Chain], t: i32, day: Date) -> BTreeMap<i64, LedgerRead> {
    r.counted(t, day)
        .into_iter()
        .map(|id| {
            let c = chains
                .iter()
                .find(|c| c.events.rows[0].account_id == id)
                .unwrap();
            (
                id,
                sent_now(r, id, Some(c.snapshot(day, day.tomorrow().unwrap()))),
            )
        })
        .collect()
}

/// A read of `id` sent now, answering `snapshot`.
fn sent_now(r: &Recon, id: i64, snapshot: Option<AccountSnapshot>) -> LedgerRead {
    LedgerRead {
        sent: r.applied(id),
        snapshot,
    }
}

fn json(r: &DayReport) -> Value {
    serde_json::from_slice(&r.to_bytes()).unwrap()
}

fn three() -> (Chain, Chain, Chain) {
    (
        Chain::new(1, T1).open(D1).deposit(dec!(100), D1),
        Chain::new(2, T1)
            .open(D1)
            .deposit(dec!(200), D1)
            .post("deposit", dec!(50), D1, D0),
        Chain::new(3, T1).open(D1).reject(D1, "insufficient_funds"),
    )
}

#[test]
fn a_transit_is_ready_once_every_account_closes_and_its_report_counts_them() {
    let mut r = recon();
    let (a, b, c) = three();
    let (a, b, c) = (a.close(D1), b.close(D1), c);
    feed(&mut r, &a);
    feed(&mut r, &b);
    feed(&mut r, &c);
    assert!(r.ready().is_empty());
    let c = c.close(D1);
    feed(&mut r, &c);
    assert_eq!(r.ready(), vec![(T1, D1)]);
    let rd = reads(&r, &[&a, &b, &c], T1, D1);
    let report = r.report(T1, D1, &rd).unwrap();
    let v = json(&report);
    assert_eq!(v["accounts"]["counted"], 3);
    assert_eq!(v["accounts"]["closed"], 3);
    assert_eq!(v["accounts"]["failed"], serde_json::json!([]));
    assert_eq!(v["rejections"]["insufficient_funds"], 1);
    assert_eq!(v["balanced"], true);
    // lines by value date: the back-valued deposit is its own line, in the same total
    let lines = v["lines"].as_array().unwrap();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["value_date"], D0.to_string());
    assert_eq!(lines[0]["amount"], "50");
    assert_eq!(lines[1]["count"], 2);
    assert_eq!(lines[1]["amount"], "300");
    assert_eq!(v["totals"][0]["event_type"], "deposited");
    assert_eq!(v["totals"][0]["count"], 3);
    assert_eq!(v["totals"][0]["amount"], "350");
    assert_eq!(r.reported()[&T1], D1);
    assert!(r.ready().is_empty());
}

#[test]
fn an_account_done_by_an_announced_failure_is_in_failed() {
    let mut r = recon();
    let a = Chain::new(1, T1).open(D1).close(D1);
    let b = Chain::new(2, T1).open(D1).fail(D2, D1, D1);
    feed(&mut r, &a);
    feed(&mut r, &b);
    assert_eq!(r.ready(), vec![(T1, D1)]);
    let report = r.report(T1, D1, &reads(&r, &[&a, &b], T1, D1)).unwrap();
    let v = json(&report);
    assert_eq!(v["accounts"]["closed"], 1);
    assert_eq!(v["accounts"]["failed"], serde_json::json!([2]));
}

#[test]
fn a_transit_whose_accounts_all_closed_before_the_day_is_never_ready() {
    let mut r = Recon::new(vec![product()], D0, BTreeMap::from([(T1, D1)]));
    // an account closed on D1: nothing counts on D2
    let a = Chain::new(1, T1).open(D1).close(D1).close_account(D1);
    feed(&mut r, &a);
    assert!(r.ready().is_empty());
}

#[test]
fn a_diverged_account_holds_its_transit_and_not_the_others() {
    let mut r = recon();
    let a = Chain::new(1, T1).open(D1).deposit(dec!(1), D1).close(D1);
    let b = Chain::new(2, T1).open(D1).deposit(dec!(1), D1).close(D1);
    let c = Chain::new(3, T2).open(D1).close(D1);
    feed(&mut r, &a);
    let rows = b.rows();
    r.handle("2", rows[0].as_bytes(), seen());
    r.handle("2", rows[2].as_bytes(), seen()); // a gap
    feed(&mut r, &c);
    assert_eq!(r.ready(), vec![(T2, D1)]);
}

#[test]
fn days_are_reported_in_order() {
    let mut r = recon();
    let a = Chain::new(1, T1).open(D1).close(D1).close(D2);
    feed(&mut r, &a);
    assert_eq!(r.ready(), vec![(T1, D1)]);
    r.report(T1, D1, &reads(&r, &[&a], T1, D1)).unwrap();
    assert_eq!(r.ready(), vec![(T1, D2)]);
}

#[test]
fn a_day_no_longer_ready_gives_no_report() {
    let mut r = recon();
    let a = Chain::new(1, T1).open(D1).close(D1);
    feed(&mut r, &a);
    let rd = reads(&r, &[&a], T1, D1);
    feed(&mut r, &Chain::new(2, T1).open(D1));
    assert!(r.report(T1, D1, &rd).is_none());
    assert!(r.reported().is_empty());
}

#[test]
fn a_repaired_range_names_the_account_only_on_its_days() {
    let mut r = recon();
    let a = Chain::new(1, T1)
        .open(D1)
        .deposit(dec!(5), D1)
        .deposit(dec!(5), D1);
    let rows = a.rows();
    r.handle("1", rows[0].as_bytes(), seen());
    r.handle("1", rows[2].as_bytes(), seen());
    r.resumed(1, D1, Some(&a.snapshot(D1, D1)), seen());
    let a = a.close(D1);
    feed(&mut r, &a);
    let a = a.close(D2);
    feed(&mut r, &a);
    let one = json(&r.report(T1, D1, &reads(&r, &[&a], T1, D1)).unwrap());
    assert_eq!(one["accounts"]["repaired"], serde_json::json!([1]));
    let two = json(&r.report(T1, D2, &reads(&r, &[&a], T1, D2)).unwrap());
    assert_eq!(two["accounts"]["repaired"], serde_json::json!([]));
}

fn one_account_ledger_break(edit: impl FnOnce(&mut AccountSnapshot), kind: LedgerBreakKind) {
    let mut r = recon();
    let a = Chain::new(1, T1)
        .open(D1)
        .deposit(dec!(5), D1)
        .deposit(dec!(7), D1)
        .close(D1);
    feed(&mut r, &a);
    let mut s = a.snapshot(D1, D2);
    edit(&mut s);
    let read = sent_now(&r, 1, Some(s));
    let report = r.report(T1, D1, &BTreeMap::from([(1, read)])).unwrap();
    assert_eq!(report.ledger_breaks.len(), 1, "{kind:?}");
    assert_eq!(report.ledger_breaks[0].kind, kind);
    assert!(!report.balanced);
    assert_eq!(r.repairs_due(seen()), vec![1]);
}

#[test]
fn each_ledger_difference_is_one_break_of_its_kind() {
    one_account_ledger_break(
        |s| {
            s.postings.remove(0);
        },
        LedgerBreakKind::Posting,
    );
    one_account_ledger_break(
        |s| {
            let mut extra = s.postings[0].clone();
            extra.sequence = 9;
            s.postings.push(extra);
        },
        LedgerBreakKind::Posting,
    );
    one_account_ledger_break(|s| s.postings[1].amount = dec!(8), LedgerBreakKind::Posting);
    one_account_ledger_break(
        |s| s.last_hash = Some("0".repeat(64)),
        LedgerBreakKind::Hash,
    );
    one_account_ledger_break(|s| s.version -= 1, LedgerBreakKind::Version);
    one_account_ledger_break(|s| s.transit_id = T2, LedgerBreakKind::Account);
}

#[test]
fn a_missing_account_is_an_account_break_and_a_ledger_ahead_is_none() {
    let mut r = recon();
    let a = Chain::new(1, T1).open(D1).deposit(dec!(5), D1).close(D1);
    feed(&mut r, &a);
    let read = sent_now(&r, 1, None);
    let report = r.report(T1, D1, &BTreeMap::from([(1, read)])).unwrap();
    assert_eq!(report.ledger_breaks[0].kind, LedgerBreakKind::Account);

    let mut r = recon();
    feed(&mut r, &a);
    let ahead = Chain::new(1, T1)
        .open(D1)
        .deposit(dec!(5), D1)
        .close(D1)
        .deposit(dec!(1), D2);
    let read = sent_now(&r, 1, Some(ahead.snapshot(D1, D2)));
    let report = r.report(T1, D1, &BTreeMap::from([(1, read)])).unwrap();
    assert!(report.ledger_breaks.is_empty());
    assert!(report.balanced);
}

#[test]
fn the_same_events_in_another_order_across_accounts_give_the_same_bytes() {
    let (a, b, c) = three();
    let (a, b, c) = (a.close(D1), b.close(D1), c.close(D1));
    let mut one = recon();
    feed(&mut one, &a);
    feed(&mut one, &b);
    feed(&mut one, &c);
    let mut two = recon();
    feed(&mut two, &c);
    feed(&mut two, &a);
    feed(&mut two, &b);
    let x = one
        .report(T1, D1, &reads(&one, &[&a, &b, &c], T1, D1))
        .unwrap();
    let y = two
        .report(T1, D1, &reads(&two, &[&a, &b, &c], T1, D1))
        .unwrap();
    assert_eq!(x.to_bytes(), y.to_bytes());
}

#[test]
fn a_transit_starts_at_its_earliest_opening_or_the_day_after_its_last_report() {
    let mut r = recon();
    feed(&mut r, &Chain::new(1, T1).open(D1).close(D1));
    assert_eq!(r.ready(), vec![(T1, D1)]);
    let mut r = Recon::new(vec![product()], D0, BTreeMap::from([(T1, D1)]));
    feed(&mut r, &Chain::new(1, T1).open(D1).close(D1).close(D2));
    assert_eq!(r.ready(), vec![(T1, D2)]);
}

#[test]
fn a_late_opening_leaves_the_report_and_is_written_once_done() {
    let mut r = recon();
    let a = Chain::new(1, T1).open(D1).close(D1);
    feed(&mut r, &a);
    let report = r.report(T1, D1, &reads(&r, &[&a], T1, D1)).unwrap();
    let late = Chain::new(2, T1).open(D1).deposit(dec!(9), D1);
    feed(&mut r, &late);
    assert!(r.late_due().is_empty(), "not done for D1 yet");
    let late = late.close(D1);
    feed(&mut r, &late);
    assert_eq!(r.late_due(), vec![(T1, D1, 2)]);
    let arrival = r.late(T1, D1, 2, &sent_now(&r, 2, Some(late.snapshot(D1, D2))));
    let v: Value = serde_json::from_slice(&arrival.to_bytes()).unwrap();
    assert_eq!(v["account_id"], 2);
    assert_eq!(v["lines"][0]["amount"], "9");
    assert_eq!(v["ledger_breaks"], serde_json::json!([]));
    assert!(r.late_due().is_empty(), "written once");
    assert_eq!(report.accounts.counted, 1);
}

#[test]
fn a_report_drops_the_days_postings_from_every_account_of_the_transit() {
    let mut r = recon();
    let a = Chain::new(1, T1).open(D1).deposit(dec!(5), D1).close(D1);
    let b = Chain::new(2, T1).open(D1).deposit(dec!(5), D1).close(D1);
    feed(&mut r, &a);
    feed(&mut r, &b);
    r.report(T1, D1, &reads(&r, &[&a, &b], T1, D1)).unwrap();
    for id in [1, 2] {
        let acc = r.account(id).unwrap();
        assert!(acc.postings.is_empty());
        assert!(acc.rejections.is_empty());
        assert!(acc.position_breaks.is_empty());
    }
}

#[test]
fn a_checkpoint_round_trip_gives_the_same_report() {
    let (a, b, c) = three();
    let (a, b, c) = (a.close(D1), b.close(D1), c.close(D1));
    let mut r = recon();
    feed(&mut r, &a);
    feed(&mut r, &b);
    feed(&mut r, &c);
    let cp = recon::store::Checkpoint {
        offsets: BTreeMap::from([(0, 7)]),
        state: r.save(),
        outbox: vec![("reports/x".into(), "{}".into())],
        audited: Some(D0),
        checks: Vec::new(),
    };
    let text = serde_json::to_string(&cp).unwrap();
    let back: recon::store::Checkpoint = serde_json::from_str(&text).unwrap();
    assert_eq!(back, cp);
    let mut restored = Recon::restore(vec![product()], D0, back.state);
    let rd = reads(&r, &[&a, &b, &c], T1, D1);
    assert_eq!(
        restored.report(T1, D1, &rd).unwrap().to_bytes(),
        r.report(T1, D1, &rd).unwrap().to_bytes()
    );
}

#[test]
fn a_report_path_parses_back() {
    assert_eq!(
        recon::store::parse_report_path("reports/dt=2027-02-02/transit=12/day-end.json"),
        Some((12, D1))
    );
    assert_eq!(
        recon::store::parse_report_path("reports/dt=2027-02-02/transit=12/late/5.json"),
        None
    );
}

/// An event applied while the day's read is in flight: the ledger answered at the version
/// applied when the read was sent, which is no break and forces no repair.
#[test]
fn an_event_applied_while_the_days_read_is_in_flight_is_no_break() {
    let mut r = recon();
    let a = Chain::new(1, T1).open(D1).deposit(dec!(5), D1).close(D1);
    feed(&mut r, &a);
    let sent = r.applied(1);
    assert_eq!(sent, a.version());
    let snapshot = Some(a.snapshot(D1, D2));
    let a = a.deposit(dec!(1), D2);
    feed(&mut r, &a);
    assert_eq!(r.applied(1), sent + 1);
    let read = LedgerRead { sent, snapshot };
    let report = r.report(T1, D1, &BTreeMap::from([(1, read)])).unwrap();
    assert!(
        report.ledger_breaks.is_empty(),
        "{:?}",
        report.ledger_breaks
    );
    assert!(report.balanced);
    assert!(report.accounts.repaired.is_empty());
    assert!(r.repairs_due(seen()).is_empty());
}

/// A ledger behind the version applied when the read was sent lost a version: still a break,
/// with an event applied in flight or not.
#[test]
fn a_ledger_behind_the_version_applied_when_the_read_was_sent_is_a_break() {
    let mut r = recon();
    let before = Chain::new(1, T1).open(D1).deposit(dec!(5), D1);
    let a = Chain::new(1, T1).open(D1).deposit(dec!(5), D1).close(D1);
    feed(&mut r, &a);
    let sent = r.applied(1);
    let a = a.deposit(dec!(1), D2);
    feed(&mut r, &a);
    let read = LedgerRead {
        sent,
        snapshot: Some(before.snapshot(D1, D2)),
    };
    let report = r.report(T1, D1, &BTreeMap::from([(1, read)])).unwrap();
    assert_eq!(report.ledger_breaks.len(), 1, "{:?}", report.ledger_breaks);
    assert_eq!(report.ledger_breaks[0].kind, LedgerBreakKind::Version);
    assert!(!report.balanced);
    assert_eq!(r.repairs_due(seen()), vec![1]);
}

/// A late arrival's read is checked the same way.
#[test]
fn a_late_arrivals_read_is_checked_against_the_version_applied_when_it_was_sent() {
    let mut r = recon();
    let a = Chain::new(1, T1).open(D1).close(D1);
    feed(&mut r, &a);
    r.report(T1, D1, &reads(&r, &[&a], T1, D1)).unwrap();
    let late = Chain::new(2, T1).open(D1).deposit(dec!(9), D1).close(D1);
    feed(&mut r, &late);
    let sent = r.applied(2);
    let snapshot = Some(late.snapshot(D1, D2));
    let late = late.deposit(dec!(1), D2);
    feed(&mut r, &late);
    let arrival = r.late(T1, D1, 2, &LedgerRead { sent, snapshot });
    assert!(
        arrival.ledger_breaks.is_empty(),
        "{:?}",
        arrival.ledger_breaks
    );
    assert!(r.repairs_due(seen()).is_empty());
}

/// The ledger answers the version applied when the read was sent with a wrong hash while a
/// later version has since been applied: the hash is checked at the answered version.
#[test]
fn a_wrong_hash_at_the_version_applied_when_the_read_was_sent_is_a_break() {
    let mut r = recon();
    let a = Chain::new(1, T1).open(D1).deposit(dec!(5), D1).close(D1);
    feed(&mut r, &a);
    let sent = r.applied(1);
    let mut snapshot = a.snapshot(D1, D2);
    snapshot.last_hash = Some("wrong".into());
    let a = a.deposit(dec!(1), D2);
    feed(&mut r, &a);
    assert_eq!(r.applied(1), sent + 1);
    let read = LedgerRead {
        sent,
        snapshot: Some(snapshot),
    };
    let report = r.report(T1, D1, &BTreeMap::from([(1, read)])).unwrap();
    assert_eq!(report.ledger_breaks.len(), 1, "{:?}", report.ledger_breaks);
    assert_eq!(report.ledger_breaks[0].kind, LedgerBreakKind::Hash);
    assert!(!report.balanced);
}

/// The ledger answers the in-flight version (`sent + 1`): its hash is checked too.
#[test]
fn the_in_flight_version_is_hash_checked() {
    for wrong in [false, true] {
        let mut r = recon();
        let a = Chain::new(1, T1).open(D1).deposit(dec!(5), D1).close(D1);
        feed(&mut r, &a);
        let sent = r.applied(1);
        let a = a.deposit(dec!(1), D2);
        feed(&mut r, &a);
        assert_eq!(r.applied(1), sent + 1);
        let mut snapshot = a.snapshot(D1, D2);
        assert_eq!(snapshot.version, sent + 1);
        if wrong {
            snapshot.last_hash = Some("wrong".into());
        }
        let read = LedgerRead {
            sent,
            snapshot: Some(snapshot),
        };
        let report = r.report(T1, D1, &BTreeMap::from([(1, read)])).unwrap();
        if wrong {
            assert_eq!(report.ledger_breaks.len(), 1, "{:?}", report.ledger_breaks);
            assert_eq!(report.ledger_breaks[0].kind, LedgerBreakKind::Hash);
        } else {
            assert!(
                report.ledger_breaks.is_empty(),
                "{:?}",
                report.ledger_breaks
            );
        }
    }
}
