//! `AccountProgress` (contract 4, "One account's progress" and "Days").
mod support;

use completeness::{AccountProgress, Decision, Diverged, Why};
use serde_json::json;
use support::*;

// ---- the decision table, one test per row ----

#[test]
fn row_1_a_diverged_record_decides_nothing_else() {
    let (mut p, _) = held(3);
    p.diverged = Some(Diverged::due_now(3));
    let next = deposit(4).prev(&p.hashes[&3].hash.clone().unwrap()).event();
    assert_eq!(p.decide(&next), Decision::Diverged(Why::StillDiverged));
}

#[test]
fn row_2_the_same_bytes_again_are_a_duplicate() {
    let (p, evs) = held(3);
    assert_eq!(p.decide(&evs[2]), Decision::Duplicate);
    assert_eq!(p.decide(&evs[1]), Decision::Duplicate);
}

#[test]
fn row_3_a_version_kept_with_an_unknown_hash_teaches_it() {
    let p = AccountProgress::from_snapshot(&snapshot(5, None, "2027-01-04"), t0());
    assert_eq!(p.decide(&deposit(5).event()), Decision::DuplicateLearnHash);
}

/// Versions 21 and 22 applied, then another 21 (a failover lost them and the new primary
/// wrote its own 21).
#[test]
fn row_4_an_older_version_with_other_bytes_is_rewritten() {
    let (p, evs) = held(22);
    let other = deposit(21)
        .prev(evs[19].hash.as_str())
        .set("amount", json!("5.00"))
        .event();
    assert_eq!(p.decide(&other), Decision::Diverged(Why::Rewritten));
}

#[test]
fn row_5_a_version_with_nothing_kept_is_a_duplicate() {
    let p = AccountProgress::from_snapshot(&snapshot(5, Some("h5"), "2027-01-04"), t0());
    assert_eq!(p.decide(&deposit(3).event()), Decision::Duplicate);
}

#[test]
fn row_6_a_gap_diverges() {
    let (p, evs) = held(3);
    let e = deposit(5).prev(&evs[2].hash).event();
    assert_eq!(p.decide(&e), Decision::Diverged(Why::Gap));
}

#[test]
fn row_7_an_account_starts_with_its_opening_and_a_null_link() {
    let p = AccountProgress::new(ACCOUNT);
    assert_eq!(
        p.decide(&deposit(1).event()),
        Decision::Diverged(Why::BadStart)
    );
    assert_eq!(
        p.decide(&opened(1).prev("x").event()),
        Decision::Diverged(Why::BadStart)
    );
    assert_eq!(p.decide(&opened(1).event()), Decision::Apply);
}

#[test]
fn row_8_the_next_version_from_another_transit_is_another_identity() {
    let (p, evs) = held(3);
    let e = deposit(4).prev(&evs[2].hash).transit(2).event();
    assert_eq!(p.decide(&e), Decision::Diverged(Why::Identity));
}

/// Rows 7 and 8 judge only the next version: an old copy from another transit is still a
/// duplicate.
#[test]
fn row_8_an_old_copy_from_another_transit_is_a_duplicate() {
    let p = AccountProgress::from_snapshot(&snapshot(5, Some("h5"), "2027-01-04"), t0());
    assert_eq!(
        p.decide(&deposit(3).transit(2).event()),
        Decision::Duplicate
    );
}

#[test]
fn row_9_a_null_link_starts_the_chain_again() {
    let (p, _) = held(3);
    assert_eq!(p.decide(&deposit(4).event()), Decision::Apply);
}

#[test]
fn row_10_after_a_snapshot_with_no_hash_any_link_applies() {
    let p = AccountProgress::from_snapshot(&snapshot(5, None, "2027-01-04"), t0());
    assert_eq!(
        p.decide(&deposit(6).prev("anything").event()),
        Decision::Apply
    );
}

#[test]
fn row_11_the_next_version_linking_to_the_last_applies() {
    let (p, evs) = held(3);
    assert_eq!(
        p.decide(&deposit(4).prev(&evs[2].hash).event()),
        Decision::Apply
    );
}

#[test]
fn row_12_the_next_version_linking_elsewhere_diverges() {
    let (p, evs) = held(3);
    assert_eq!(
        p.decide(&deposit(4).prev(&evs[1].hash).event()),
        Decision::Diverged(Why::BrokenLink)
    );
}

// ---- applying ----

#[test]
fn an_opening_sets_the_identity() {
    let mut p = AccountProgress::new(ACCOUNT);
    p.apply(&opened(1).event(), t0());
    assert_eq!(p.last, 1);
    assert_eq!(p.transit_id, Some(1));
    assert_eq!(p.product.as_deref(), Some("savings"));
    assert_eq!(p.product_version, Some(2));
    assert_eq!(p.opened_on, Some(d("2027-01-01")));
    assert!(p.hashes[&1].hash.is_some());
}

#[test]
fn closed_and_failed_days_only_grow() {
    let (mut p, _) = held(1);
    p.apply(&day_closed(2, "2027-01-03").event(), t0());
    p.apply(&day_closed(3, "2027-01-02").event(), t0());
    assert_eq!(p.closed_through, Some(d("2027-01-03")));
    p.apply(&day_end_failed(4, "2027-01-05", "2027-01-04").event(), t0());
    p.apply(&day_end_failed(5, "2027-01-04", "2027-01-04").event(), t0());
    assert_eq!(p.failed_through, Some(d("2027-01-05")));
    assert_eq!(p.closed_through, Some(d("2027-01-03")));
}

#[test]
fn the_failed_day_is_cleared_only_by_its_own_day_closed() {
    let (mut p, _) = held(1);
    p.apply(&day_end_failed(2, "2027-01-03", "2027-01-02").event(), t0());
    assert_eq!(p.failed_day, Some(d("2027-01-02")));
    p.apply(&day_closed(3, "2027-01-03").event(), t0());
    assert_eq!(p.failed_day, Some(d("2027-01-02")));
    p.apply(&day_closed(4, "2027-01-02").event(), t0());
    assert_eq!(p.failed_day, None);
}

#[test]
fn a_closing_sets_closed_on_to_its_booking_date() {
    let (mut p, _) = held(1);
    p.apply(&Ev::new(2, "account_closed").on("2027-01-10").event(), t0());
    assert_eq!(p.closed_on, Some(d("2027-01-10")));
}

#[test]
fn learn_keeps_the_hash_of_a_version_kept_unknown() {
    let mut p = AccountProgress::from_snapshot(&snapshot(5, None, "2027-01-04"), t0());
    let copy = deposit(5).event();
    p.learn(&copy, t0());
    assert_eq!(p.hashes[&5].hash.as_deref(), Some(copy.hash.as_str()));
    assert_eq!(p.decide(&copy), Decision::Duplicate);
    assert_eq!(
        p.decide(&deposit(6).prev(&copy.hash).event()),
        Decision::Apply
    );
    assert_eq!(
        p.decide(&deposit(6).prev("other").event()),
        Decision::Diverged(Why::BrokenLink)
    );
}

#[test]
fn touch_moves_seen_only_for_a_kept_version() {
    let (mut p, _) = held(3);
    let later = t0() + days(1);
    p.touch(2, later);
    assert_eq!(p.hashes[&2].seen, later);
    p.touch(99, later);
    assert!(!p.hashes.contains_key(&99));
}

#[test]
fn the_window_drops_hashes_unseen_for_eight_days_but_keeps_the_last() {
    let evs = chain(4);
    let mut p = AccountProgress::new(ACCOUNT);
    p.apply(&evs[0], t0());
    p.apply(&evs[1], t0() + days(2));
    p.apply(&evs[2], t0() + days(9));
    // version 1 was seen 9 days before, version 2 7 days before
    assert!(!p.hashes.contains_key(&1));
    assert!(p.hashes.contains_key(&2));
    assert!(p.hashes.contains_key(&3));
    // a copy of the dropped version is a duplicate, even with other bytes (row 5)
    assert_eq!(
        p.decide(&opened(1).set("txn_id", json!("other")).event()),
        Decision::Duplicate
    );
    p.prune(t0() + days(100));
    assert_eq!(p.hashes.keys().copied().collect::<Vec<_>>(), vec![3]);
    p.apply(&evs[3], t0() + days(100));
    assert_eq!(p.hashes.keys().copied().collect::<Vec<_>>(), vec![4]);
}

#[test]
fn a_failed_repair_keeps_the_highest_version_wanted() {
    let (mut p, _) = held(3);
    p.saw(9);
    assert_eq!(p.diverged, None);
    p.fail_repair(t0(), 10);
    p.fail_repair(t0() + days(1), 7);
    assert_eq!(
        p.diverged,
        Some(Diverged {
            tried: t0() + days(1),
            wanted: 10
        })
    );
    p.saw(8);
    assert_eq!(p.diverged.unwrap().wanted, 10);
    p.saw(12);
    assert_eq!(p.diverged.unwrap().wanted, 12);
}

#[test]
fn a_repair_is_due_a_minute_after_it_was_tried() {
    let dv = Diverged {
        tried: t0(),
        wanted: 4,
    };
    assert!(!dv.due(t0() + jiff::SignedDuration::from_secs(59)));
    assert!(dv.due(t0() + jiff::SignedDuration::from_secs(60)));
    assert!(Diverged::due_now(4).due(t0()));
    assert_eq!(Diverged::due_now(4).wanted, 4);
}

// ---- days ----

#[test]
fn from_snapshot_on_the_opening_day_has_closed_nothing() {
    let s = snapshot(1, Some("h1"), "2027-01-01");
    let p = AccountProgress::from_snapshot(&s, t0());
    assert_eq!(p.closed_through, None);
    assert_eq!(p.last, 1);
    assert_eq!(p.transit_id, Some(1));
    assert_eq!(p.product.as_deref(), Some("savings"));
    assert_eq!(p.product_version, Some(2));
    assert_eq!(p.opened_on, Some(d("2027-01-01")));
    assert_eq!(p.diverged, None);
    assert_eq!(p.closed_on, None);
    assert_eq!(p.hashes.len(), 1);
    assert_eq!(p.hashes[&1].hash.as_deref(), Some("h1"));
    assert_eq!(p.hashes[&1].seen, t0());
}

#[test]
fn from_snapshot_after_rolls_closed_the_day_before_the_open_day() {
    let p = AccountProgress::from_snapshot(&snapshot(9, None, "2027-01-05"), t0());
    assert_eq!(p.closed_through, Some(d("2027-01-04")));
    assert_eq!(p.hashes[&9].hash, None);
}

#[test]
fn from_snapshot_of_a_failed_account_keeps_its_failure() {
    let mut s = snapshot(9, Some("h9"), "2027-01-03");
    s.failed_day = Some(d("2027-01-03"));
    s.failed_through = Some(d("2027-01-04"));
    let p = AccountProgress::from_snapshot(&s, t0());
    assert_eq!(p.closed_through, Some(d("2027-01-02")));
    assert_eq!(p.failed_day, Some(d("2027-01-03")));
    assert_eq!(p.failed_through, Some(d("2027-01-04")));
}

/// Opened on the 1st, closes the 1st, fails on the 2nd (announced on the 3rd and the 4th),
/// repaired on the 4th, closes the 4th: once done, a day stays done.
#[test]
fn a_day_once_done_stays_done_through_a_failure_and_its_repair() {
    let range: Vec<_> = (0..8)
        .map(|i| {
            d("2026-12-31")
                .checked_add(jiff::Span::new().days(i))
                .unwrap()
        })
        .collect();
    let steps = linked(vec![
        opened(1),
        day_closed(2, "2027-01-01").on("2027-01-02"),
        deposit(3).on("2027-01-02"),
        day_end_failed(4, "2027-01-02", "2027-01-02").on("2027-01-03"),
        day_end_failed(5, "2027-01-03", "2027-01-02").on("2027-01-04"),
        day_closed(6, "2027-01-02")
            .on("2027-01-04")
            .set("late", json!(true)),
        day_closed(7, "2027-01-03")
            .on("2027-01-04")
            .set("late", json!(true)),
        day_closed(8, "2027-01-04").on("2027-01-05"),
    ]);
    // the last day done after each step
    let done_through = [
        None,
        Some("2027-01-01"),
        Some("2027-01-01"),
        Some("2027-01-02"),
        Some("2027-01-03"),
        Some("2027-01-03"),
        Some("2027-01-03"),
        Some("2027-01-04"),
    ];
    let mut p = AccountProgress::new(ACCOUNT);
    let mut was_done = vec![false; range.len()];
    for (e, through) in steps.iter().zip(done_through) {
        assert_eq!(p.decide(e), Decision::Apply);
        p.apply(e, t0());
        for (i, day) in range.iter().enumerate() {
            let done = p.is_done_for(*day);
            assert_eq!(
                done,
                through.is_some_and(|t| *day <= d(t)),
                "day {day} after version {}",
                e.version
            );
            assert!(
                done || !was_done[i],
                "day {day} undone by version {}",
                e.version
            );
            was_done[i] = done;
        }
    }
    assert_eq!(p.failed_day, None);
    assert_eq!(p.failed_through, Some(d("2027-01-03")));
}

#[test]
fn an_account_counts_from_its_opening_through_its_closing_day() {
    assert!(!AccountProgress::new(ACCOUNT).counts_on(d("2027-01-04")));
    let (mut p, evs) = held(2);
    assert!(!p.counts_on(d("2026-12-31")));
    assert!(p.counts_on(d("2027-01-01")));
    let closing = Ev::new(3, "account_closed")
        .on("2027-01-10")
        .prev(&evs[1].hash)
        .event();
    assert_eq!(p.decide(&closing), Decision::Apply);
    p.apply(&closing, t0());
    assert!(p.counts_on(d("2027-01-10")));
    assert!(p.is_done_for(d("2027-01-10")));
    assert!(!p.counts_on(d("2027-01-11")));
}

#[test]
fn progress_round_trips_through_json_and_bson() {
    let (mut p, _) = held(3);
    p.hashes.get_mut(&2).unwrap().hash = None;
    p.closed_through = Some(d("2027-01-03"));
    p.failed_day = Some(d("2027-01-04"));
    p.diverged = Some(Diverged::due_now(5));

    let j = serde_json::to_value(&p).unwrap();
    let versions: Vec<i64> = j["hashes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|k| k["version"].as_i64().unwrap())
        .collect();
    assert_eq!(versions, vec![1, 2, 3]);
    assert_eq!(serde_json::from_value::<AccountProgress>(j).unwrap(), p);

    let b = bson::to_document(&p).unwrap();
    let versions: Vec<i64> = b
        .get_array("hashes")
        .unwrap()
        .iter()
        .map(|k| k.as_document().unwrap().get_i64("version").unwrap())
        .collect();
    assert_eq!(versions, vec![1, 2, 3]);
    assert_eq!(bson::from_document::<AccountProgress>(b).unwrap(), p);

    let fresh = AccountProgress::new(ACCOUNT);
    let b = bson::to_document(&fresh).unwrap();
    assert_eq!(bson::from_document::<AccountProgress>(b).unwrap(), fresh);
}

#[test]
fn a_day_announced_failed_is_no_longer_failed_once_it_closes() {
    let (mut p, _) = held(1);
    p.apply(&day_closed(2, "2027-01-01").event(), t0());
    p.apply(&day_end_failed(3, "2027-01-02", "2027-01-02").event(), t0());
    assert!(p.announced_failed_for(d("2027-01-02")));
    assert!(!p.closed_for(d("2027-01-02")));
    assert!(!p.announced_failed_for(d("2027-01-01")), "a closed day");
    assert!(!p.announced_failed_for(d("2027-01-03")), "a day not done");
    p.apply(&day_closed(4, "2027-01-02").event(), t0());
    assert!(p.closed_for(d("2027-01-02")));
    assert!(!p.announced_failed_for(d("2027-01-02")), "repaired");
}

#[test]
fn a_day_closed_before_the_failure_began_is_not_announced_failed() {
    let (mut p, _) = held(1);
    p.apply(&day_closed(2, "2027-01-02").event(), t0());
    p.apply(&day_end_failed(3, "2027-01-04", "2027-01-03").event(), t0());
    assert!(!p.announced_failed_for(d("2027-01-02")));
    assert!(p.announced_failed_for(d("2027-01-03")));
    assert!(p.announced_failed_for(d("2027-01-04")));
}

#[test]
fn a_closed_account_is_closed_for_every_day_from_its_closing() {
    let (mut p, _) = held(1);
    p.closed_on = Some(d("2027-01-04"));
    assert!(!p.closed_for(d("2027-01-03")));
    assert!(p.closed_for(d("2027-01-04")));
    assert!(p.closed_for(d("2027-01-09")));
    assert!(!p.announced_failed_for(d("2027-01-09")));
}

/// Contract 5: a day closed before the failure's `since` is closed, not announced failed,
/// even though `failed_through` covers it.
#[test]
fn a_day_closed_before_the_failure_is_not_announced_failed() {
    let mut p = AccountProgress::new(ACCOUNT);
    p.closed_through = Some(d("2027-01-02"));
    p.failed_through = Some(d("2027-01-05"));
    p.failed_day = Some(d("2027-01-03"));
    assert!(p.closed_for(d("2027-01-02")));
    assert!(!p.announced_failed_for(d("2027-01-02")));
    assert!(!p.closed_for(d("2027-01-03")));
    assert!(p.announced_failed_for(d("2027-01-03")));
    assert!(p.announced_failed_for(d("2027-01-05")));
    assert!(!p.announced_failed_for(d("2027-01-06")));
    p.closed_on = Some(d("2027-01-05"));
    assert!(p.closed_for(d("2027-01-05")));
    assert!(!p.announced_failed_for(d("2027-01-05")));
}
