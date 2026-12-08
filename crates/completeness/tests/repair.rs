//! `resume` (contract 4, "Repair": contract 3's resume steps).
mod support;

use completeness::{AccountProgress, Decision, Diverged, Resume, Why, resume};
use serde_json::json;
use support::*;

fn resumed(r: Resume) -> (AccountProgress, Option<Decision>, bool) {
    match r {
        Resume::Resumed {
            progress,
            decision,
            identity_changed,
        } => (progress, decision, identity_changed),
        other => panic!("not resumed: {other:?}"),
    }
}

#[test]
fn no_account_is_gone() {
    let (p, _) = held(3);
    assert_eq!(resume(None, &p, None, t0()), Resume::Gone);
}

#[test]
fn a_snapshot_behind_the_trigger_is_lagging() {
    let (p, _) = held(3);
    let s = snapshot(4, Some("h4"), "2027-01-04");
    assert_eq!(
        resume(Some(&s), &p, Some(&deposit(6).event()), t0()),
        Resume::Lagging
    );
    // one behind the trigger is what a trigger needs
    let (_, decision, _) = resumed(resume(
        Some(&s),
        &p,
        Some(&deposit(5).prev("other").event()),
        t0(),
    ));
    assert_eq!(decision, Some(Decision::Diverged(Why::BrokenLink)));
}

#[test]
fn a_retry_needs_the_version_wanted() {
    let (mut p, _) = held(3);
    p.fail_repair(t0(), 6);
    assert_eq!(
        resume(Some(&snapshot(5, Some("h5"), "2027-01-04")), &p, None, t0()),
        Resume::Lagging
    );
    let (progress, decision, changed) = resumed(resume(
        Some(&snapshot(6, Some("h6"), "2027-01-04")),
        &p,
        None,
        t0(),
    ));
    assert_eq!(decision, None);
    assert!(!changed);
    assert_eq!(progress.last, 6);
    assert_eq!(progress.diverged, None);
}

#[test]
fn a_retry_of_a_record_not_diverged_needs_its_last() {
    let (p, _) = held(3);
    assert_eq!(
        resume(Some(&snapshot(2, Some("h2"), "2027-01-04")), &p, None, t0()),
        Resume::Lagging
    );
    let (progress, _, _) = resumed(resume(
        Some(&snapshot(3, Some("h3"), "2027-01-04")),
        &p,
        None,
        t0(),
    ));
    assert_eq!(progress.last, 3);
}

/// contract-4-review-1, M1: a stale copy is ignored, whatever its bytes.
#[test]
fn a_trigger_at_or_below_the_snapshot_is_a_duplicate_whatever_its_bytes() {
    let (p, _) = held(3);
    let s = snapshot(5, Some("h5"), "2027-01-04");
    for trigger in [
        deposit(5).event(),
        deposit(5).set("amount", json!("9.99")).event(),
        deposit(4).prev("x").event(),
    ] {
        let (_, decision, _) = resumed(resume(Some(&s), &p, Some(&trigger), t0()));
        assert_eq!(decision, Some(Decision::Duplicate));
    }
}

#[test]
fn a_trigger_at_the_next_version_is_decided_on_the_snapshot() {
    let (p, _) = held(3);
    let s = snapshot(5, Some("h5"), "2027-01-04");
    let (_, decision, _) = resumed(resume(
        Some(&s),
        &p,
        Some(&deposit(6).prev("h5").event()),
        t0(),
    ));
    assert_eq!(decision, Some(Decision::Apply));
    let (_, decision, _) = resumed(resume(
        Some(&s),
        &p,
        Some(&deposit(6).prev("h4").event()),
        t0(),
    ));
    assert_eq!(decision, Some(Decision::Diverged(Why::BrokenLink)));
}

#[test]
fn another_transit_opening_day_or_product_is_another_identity() {
    let (p, _) = held(3);
    let same = snapshot(5, Some("h5"), "2027-01-04");
    assert!(!resumed(resume(Some(&same), &p, None, t0())).2);

    let mut s = same.clone();
    s.transit_id = 2;
    assert!(resumed(resume(Some(&s), &p, None, t0())).2);
    let mut s = same.clone();
    s.opened_on = d("2027-01-02");
    assert!(resumed(resume(Some(&s), &p, None, t0())).2);
    let mut s = same.clone();
    s.product = "chequing".into();
    assert!(resumed(resume(Some(&s), &p, None, t0())).2);
}

#[test]
fn a_new_record_is_no_identity_change() {
    let p = AccountProgress::new(ACCOUNT);
    let s = snapshot(5, Some("h5"), "2027-01-04");
    let trigger = deposit(5).event();
    assert!(!resumed(resume(Some(&s), &p, Some(&trigger), t0())).2);
}

#[test]
fn the_resumed_progress_is_from_snapshot() {
    let (mut p, _) = held(3);
    p.diverged = Some(Diverged::due_now(3));
    let mut s = snapshot(5, None, "2027-01-03");
    s.failed_through = Some(d("2027-01-03"));
    let (progress, _, _) = resumed(resume(Some(&s), &p, None, t0()));
    assert_eq!(progress, AccountProgress::from_snapshot(&s, t0()));
}
