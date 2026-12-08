//! Task 2: applying events and repairs, with no I/O.
mod support;

use completeness::{REPAIR_RETRY, Signal};
use jiff::Timestamp;
use jiff::civil::{Date, date};
use recon::state::{Handled, Resumed};
use rust_decimal_macros::dec;
use std::collections::BTreeMap;
use support::{Chain, T1, T2, feed, product, recon, seen};

const D1: Date = date(2027, 2, 2);
const D2: Date = date(2027, 2, 3);

fn handle_all(r: &mut recon::state::Recon, chain: &Chain) -> Vec<Handled> {
    chain
        .events
        .rows
        .iter()
        .map(|row| r.handle(&row.account_id.to_string(), row.payload.as_bytes(), seen()))
        .collect()
}

#[test]
fn an_opening_deposits_and_a_matching_day_closed_apply_with_no_break() {
    let mut r = recon();
    let c = Chain::new(1, T1)
        .open(D1)
        .deposit(dec!(100), D1)
        .deposit(dec!(50), D1)
        .close(D1);
    assert!(
        handle_all(&mut r, &c)
            .iter()
            .all(|h| *h == Handled::Applied)
    );
    let a = r.account(1).unwrap();
    assert_eq!(a.positions[0], dec!(150));
    assert!(a.position_breaks.is_empty());
    assert_eq!(a.postings[&D1].len(), 2);
    assert_eq!(r.progress(1).unwrap().closed_through, Some(D1));
}

#[test]
fn a_day_closed_off_by_a_cent_is_a_position_break_on_its_day() {
    let mut r = recon();
    let mut positions = vec![dec!(0); product().positions.len()];
    positions[0] = dec!(100.01);
    let c = Chain::new(1, T1)
        .open(D1)
        .deposit(dec!(100), D1)
        .close_with(D1, &positions);
    feed(&mut r, &c);
    let breaks = &r.account(1).unwrap().position_breaks[&D1];
    assert_eq!(breaks.len(), 1);
    assert_eq!(breaks[0].position, "balance");
    assert_eq!(breaks[0].reported, Some(dec!(100.01)));
    assert_eq!(breaks[0].recomputed, dec!(100));
}

#[test]
fn the_same_message_twice_is_a_duplicate_and_changes_nothing() {
    let mut r = recon();
    let c = Chain::new(1, T1).open(D1).deposit(dec!(100), D1);
    feed(&mut r, &c);
    let before = r.account(1).unwrap().clone();
    let last = &c.rows()[1];
    assert_eq!(r.handle("1", last.as_bytes(), seen()), Handled::Duplicate);
    assert_eq!(r.account(1).unwrap(), &before);
}

#[test]
fn a_gap_diverges_the_account_due_now_and_later_events_raise_wanted() {
    let mut r = recon();
    let c = Chain::new(1, T1)
        .open(D1)
        .deposit(dec!(100), D1)
        .deposit(dec!(50), D1)
        .deposit(dec!(25), D1);
    let rows = c.rows();
    assert_eq!(r.handle("1", rows[0].as_bytes(), seen()), Handled::Applied);
    assert_eq!(r.handle("1", rows[2].as_bytes(), seen()), Handled::Diverged);
    assert_eq!(r.account(1).unwrap().positions[0], dec!(0));
    assert_eq!(r.repairs_due(seen()), vec![1]);
    assert_eq!(r.progress(1).unwrap().diverged.unwrap().wanted, 3);
    assert_eq!(
        r.handle("1", rows[3].as_bytes(), seen()),
        Handled::StillDiverged
    );
    assert_eq!(r.progress(1).unwrap().diverged.unwrap().wanted, 4);
}

#[test]
fn a_snapshot_at_wanted_replaces_postings_and_positions_and_sets_repaired() {
    let mut r = recon();
    let c = Chain::new(1, T1)
        .open(D1)
        .deposit(dec!(100), D1)
        .deposit(dec!(50), D1);
    let rows = c.rows();
    r.handle("1", rows[0].as_bytes(), seen());
    r.handle("1", rows[2].as_bytes(), seen());
    let from = r.repair_from();
    assert_eq!(from, D1);
    let s = c.snapshot(from, D1);
    assert_eq!(r.resumed(1, from, Some(&s), seen()), Resumed::Done);
    let a = r.account(1).unwrap();
    assert_eq!(a.positions[0], dec!(150));
    assert_eq!(a.postings[&D1].len(), 2);
    assert_eq!(a.repaired, Some((D1, D1)));
    assert!(r.progress(1).unwrap().diverged.is_none());
    assert!(r.repairs_due(seen()).is_empty());
}

#[test]
fn a_snapshot_below_wanted_is_lagging() {
    let mut r = recon();
    let c = Chain::new(1, T1).open(D1).deposit(dec!(100), D1);
    let behind = c.snapshot(D1, D1);
    let c = c.deposit(dec!(50), D1).deposit(dec!(5), D1);
    let rows = c.rows();
    r.handle("1", rows[0].as_bytes(), seen());
    r.handle("1", rows[3].as_bytes(), seen());
    assert_eq!(r.resumed(1, D1, Some(&behind), seen()), Resumed::Lagging);
    assert!(r.progress(1).unwrap().diverged.is_some());
}

#[test]
fn a_repaired_account_of_a_transit_not_held_opened_before_from_is_read_again() {
    let mut r = recon();
    // transit 1 is held from D2; account 2 of transit 2 opened on D1 and only its last event
    // arrives
    let a = Chain::new(1, T1).open(D2);
    feed(&mut r, &a);
    let b = Chain::new(2, T2)
        .open(D1)
        .deposit(dec!(10), D1)
        .deposit(dec!(5), D2);
    r.handle("2", b.rows()[2].as_bytes(), seen());
    let from = r.repair_from();
    assert_eq!(from, D2);
    let s = b.snapshot(from, D2);
    assert_eq!(
        r.resumed(2, from, Some(&s), seen()),
        Resumed::ReadAgain { from: D1 }
    );
    assert!(
        r.progress(2).unwrap().diverged.is_some(),
        "first read not used"
    );
    let s = b.snapshot(D1, D2);
    assert_eq!(r.resumed(2, D1, Some(&s), seen()), Resumed::Done);
    assert_eq!(r.account(2).unwrap().postings[&D1].len(), 1);
}

#[test]
fn an_account_first_held_by_a_repair_on_a_reported_day_is_a_late_arrival() {
    let mut r = recon::state::Recon::new(vec![product()], D1, BTreeMap::from([(T1, D1)]));
    let b = Chain::new(2, T1)
        .open(D1)
        .deposit(dec!(10), D1)
        .deposit(dec!(5), D2);
    r.handle("2", b.rows()[2].as_bytes(), seen());
    let s = b.snapshot(D1, D2);
    assert_eq!(r.resumed(2, D1, Some(&s), seen()), Resumed::Done);
    assert_eq!(r.late_pending(), vec![(T1, D1, 2)]);
}

#[test]
fn an_account_opened_on_a_reported_day_is_a_late_arrival() {
    let mut r = recon::state::Recon::new(vec![product()], D1, BTreeMap::from([(T1, D1)]));
    feed(&mut r, &Chain::new(3, T1).open(D1).deposit(dec!(7), D1));
    assert_eq!(r.late_pending(), vec![(T1, D1, 3)]);
}

#[test]
fn gone_removes_the_account_and_its_postings() {
    let mut r = recon();
    let c = Chain::new(1, T1)
        .open(D1)
        .deposit(dec!(100), D1)
        .deposit(dec!(1), D1);
    let rows = c.rows();
    r.handle("1", rows[0].as_bytes(), seen());
    r.handle("1", rows[1].as_bytes(), seen());
    r.handle("1", rows[1].replace("100", "101").as_bytes(), seen());
    assert_eq!(r.resumed(1, D1, None, seen()), Resumed::Gone);
    assert!(r.account(1).is_none());
    assert!(r.progress(1).is_none());
}

#[test]
fn an_identity_change_moves_the_account_to_the_other_transit() {
    let mut r = recon();
    let c = Chain::new(1, T1).open(D1).deposit(dec!(100), D1);
    feed(&mut r, &c);
    let moved = Chain::new(1, T2)
        .open(D1)
        .deposit(dec!(100), D1)
        .deposit(dec!(1), D1);
    // the moved account's third event breaks the chain held
    assert_eq!(
        r.handle("1", moved.rows()[2].as_bytes(), seen()),
        Handled::Diverged
    );
    let s = moved.snapshot(D1, D1);
    assert_eq!(r.resumed(1, D1, Some(&s), seen()), Resumed::Done);
    assert_eq!(r.progress(1).unwrap().transit_id, Some(T2));
    assert_eq!(r.account(1).unwrap().postings[&D1].len(), 2);
}

#[test]
fn a_failed_repair_holds_the_account_and_is_due_again_after_the_retry_pause() {
    let mut r = recon();
    let c = Chain::new(1, T1)
        .open(D1)
        .deposit(dec!(100), D1)
        .deposit(dec!(1), D1);
    let rows = c.rows();
    r.handle("1", rows[0].as_bytes(), seen());
    r.handle("1", rows[2].as_bytes(), seen());
    r.failed_repair(1, seen());
    let d = r.progress(1).unwrap().diverged.unwrap();
    assert_eq!(d.tried, seen());
    assert!(r.repairs_due(seen()).is_empty());
    let later: Timestamp = seen().checked_add(REPAIR_RETRY).unwrap();
    assert_eq!(r.repairs_due(later), vec![1]);
}

#[test]
fn a_malformed_message_diverges_the_account_named_by_its_key() {
    let mut r = recon();
    feed(&mut r, &Chain::new(1, T1).open(D1));
    assert_eq!(r.handle("1", b"{not json", seen()), Handled::Malformed);
    assert_eq!(r.repairs_due(seen()), vec![1]);
    // a payload field missing is malformed too (LedgerTM addition 1)
    let mut r = recon();
    let c = Chain::new(1, T1).open(D1).deposit(dec!(100), D1);
    r.handle("1", c.rows()[0].as_bytes(), seen());
    let mut v: serde_json::Value = serde_json::from_str(&c.rows()[1]).unwrap();
    v.as_object_mut().unwrap().remove("amount");
    assert_eq!(
        r.handle("1", v.to_string().as_bytes(), seen()),
        Handled::Malformed
    );
    assert_eq!(r.repairs_due(seen()), vec![1]);
}

#[test]
fn an_unknown_product_diverges_only_that_account() {
    let mut r = recon();
    let mut odd = Chain::new(1, T1);
    odd.product.version = 99;
    let odd = odd.open(D1);
    assert_eq!(handle_all(&mut r, &odd), vec![Handled::Diverged]);
    feed(&mut r, &Chain::new(2, T1).open(D1).deposit(dec!(5), D1));
    assert_eq!(r.repairs_due(seen()), vec![1]);
    assert_eq!(r.account(2).unwrap().positions[0], dec!(5));
}

#[test]
fn a_rejection_is_counted_by_reason_under_its_booking_date() {
    let mut r = recon();
    let c = Chain::new(1, T1)
        .open(D1)
        .reject(D1, "insufficient_funds")
        .reject(D1, "insufficient_funds")
        .reject(D2, "invalid_amount");
    feed(&mut r, &c);
    let a = r.account(1).unwrap();
    assert_eq!(a.rejections[&D1]["insufficient_funds"], 2);
    assert_eq!(a.rejections[&D2]["invalid_amount"], 1);
}

#[test]
fn an_unknown_event_type_changes_only_the_progress() {
    let mut r = recon();
    let c = Chain::new(1, T1).open(D1);
    feed(&mut r, &c);
    let before = r.account(1).unwrap().clone();
    let mut v: serde_json::Value = serde_json::from_str(&c.rows()[0]).unwrap();
    let m = v.as_object_mut().unwrap();
    m.insert("event_type".into(), "something_new".into());
    m.insert("version".into(), 2.into());
    m.insert(
        "prev_hash".into(),
        ledger::events::hash(c.rows()[0].as_bytes()).into(),
    );
    let bytes = v.to_string();
    assert!(matches!(
        completeness::Event::parse(bytes.as_bytes()).unwrap().signal,
        Signal::Other
    ));
    assert_eq!(r.handle("1", bytes.as_bytes(), seen()), Handled::Applied);
    assert_eq!(r.progress(1).unwrap().last, 2);
    assert_eq!(r.account(1).unwrap(), &before);
}
