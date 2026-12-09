//! The observer's chain check (spec, V1) on hand-produced byte sequences: no stack.

use harness::observe::Record;
use harness::verify::Check;
use serde_json::json;
use sha2::{Digest, Sha256};

const ACCOUNT: i64 = 7;

fn hash(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// An account's chain as the ledger writes it: `day_closed` events for consecutive days, each
/// linked to the previous event's bytes.
fn chain(n: i64) -> Vec<Vec<u8>> {
    let mut out: Vec<Vec<u8>> = Vec::new();
    let mut prev: Option<String> = None;
    for version in 1..=n {
        let bytes = event(version, prev.as_deref(), "0.00");
        prev = Some(hash(&bytes));
        out.push(bytes);
    }
    out
}

fn event(version: i64, prev: Option<&str>, balance: &str) -> Vec<u8> {
    let day = format!("2027-01-{:02}", version);
    json!({
        "event_id": format!("{ACCOUNT}:{version}"),
        "event_type": "day_closed",
        "account_id": ACCOUNT,
        "transit_id": 1,
        "version": version,
        "booking_date": day,
        "recorded_at": "2027-01-01T12:00:00Z",
        "day": day,
        "positions": {
            "balance": balance, "accrued": "0", "interest_paid": "0", "tax_withheld": "0",
            "fees_charged": "0", "fees_waived": "0", "min_monthly_balance": "0"
        },
        "late": false,
        "prev_hash": prev,
    })
    .to_string()
    .into_bytes()
}

fn ingest_all(r: &mut Record, events: &[Vec<u8>]) {
    for e in events {
        r.ingest(e, Some(0));
    }
}

fn v1(r: &Record) -> Vec<String> {
    r.findings()
        .iter()
        .filter(|f| f.check == Check::V1)
        .map(|f| f.detail.clone())
        .collect()
}

#[test]
fn an_unbroken_chain_has_no_finding() {
    let mut r = Record::new();
    ingest_all(&mut r, &chain(4));
    assert!(r.findings().is_empty(), "{:?}", r.findings());
    assert_eq!(r.last(ACCOUNT), Some(4));
}

#[test]
fn a_gap_is_a_finding() {
    let mut r = Record::new();
    let c = chain(4);
    ingest_all(&mut r, &[c[0].clone(), c[1].clone(), c[3].clone()]);
    let found = v1(&r);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].contains("gap"), "{found:?}");
    assert_eq!(r.findings()[0].account, Some(ACCOUNT));
}

#[test]
fn a_broken_link_is_a_finding() {
    let mut r = Record::new();
    let c = chain(2);
    let wrong = event(3, Some(&"0".repeat(64)), "0.00");
    ingest_all(&mut r, &[c[0].clone(), c[1].clone(), wrong]);
    let found = v1(&r);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].contains("prev_hash"), "{found:?}");
}

#[test]
fn a_first_version_with_a_prev_hash_is_a_broken_link() {
    let mut r = Record::new();
    ingest_all(&mut r, &[event(1, Some(&"0".repeat(64)), "0.00")]);
    assert_eq!(v1(&r).len(), 1);
}

#[test]
fn a_differing_copy_of_a_version_is_a_finding() {
    let mut r = Record::new();
    let c = chain(3);
    ingest_all(&mut r, &c);
    // version 2 again, its amount altered: the failover case of contract 1
    let prev = hash(&c[0]);
    let rewritten = event(2, Some(&prev), "9.99");
    r.ingest(&rewritten, Some(0));
    let found = v1(&r);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].contains("differ"), "{found:?}");
    // an old copy never moves the account's last
    assert_eq!(r.last(ACCOUNT), Some(3));
}

#[test]
fn an_identical_copy_is_not_a_finding_and_does_not_move_last() {
    let mut r = Record::new();
    let c = chain(3);
    ingest_all(&mut r, &c);
    // a duplicate after a Connect restart: versions 2 and 3 again, byte for byte
    ingest_all(&mut r, &c[1..]);
    assert!(r.findings().is_empty(), "{:?}", r.findings());
    assert_eq!(r.last(ACCOUNT), Some(3));
    // the original copies only are bucketed
    let day2: Vec<_> = r
        .take_day("2027-01-02".parse().unwrap())
        .into_iter()
        .map(|s| s.version)
        .collect();
    assert_eq!(day2, vec![2]);
}

#[test]
fn the_scheduled_rewrite_is_not_a_finding_and_does_not_move_last() {
    let mut r = Record::new();
    let c = chain(3);
    ingest_all(&mut r, &c);
    r.allow_rewrite(ACCOUNT, 2);
    let prev = hash(&c[0]);
    r.ingest(&event(2, Some(&prev), "9.99"), Some(0));
    assert!(r.findings().is_empty(), "{:?}", r.findings());
    assert_eq!(r.last(ACCOUNT), Some(3));
    // the next version still links to the original copy's bytes
    r.ingest(&event(4, Some(&hash(&c[2])), "0.00"), Some(0));
    assert!(r.findings().is_empty(), "{:?}", r.findings());
    assert_eq!(r.last(ACCOUNT), Some(4));
}

#[test]
fn closed_days_and_outcomes_are_recorded() {
    let mut r = Record::new();
    ingest_all(&mut r, &chain(2));
    assert!(r.closed("2027-01-01".parse().unwrap()).contains(&ACCOUNT));
    assert!(r.closed("2027-01-02".parse().unwrap()).contains(&ACCOUNT));
    assert!(r.closed("2027-01-03".parse().unwrap()).is_empty());
}

#[test]
fn a_version_below_one_is_a_finding_not_a_panic() {
    let mut r = Record::new();
    r.ingest(&event(0, None, "0.00"), Some(0));
    r.ingest(&event(-3, None, "0.00"), Some(0));
    assert_eq!(v1(&r).len(), 2, "{:?}", r.findings());
    assert_eq!(r.last(ACCOUNT), None);
    // a message that is not an event is a finding too
    r.ingest(b"not json", None);
    assert_eq!(v1(&r).len(), 3);
}

#[test]
fn a_day_taken_drops_its_closes() {
    let mut r = Record::new();
    ingest_all(&mut r, &chain(3));
    r.take_day("2027-01-02".parse().unwrap());
    assert!(r.closed("2027-01-01".parse().unwrap()).is_empty());
    assert!(r.closed("2027-01-02".parse().unwrap()).is_empty());
    assert!(r.closed("2027-01-03".parse().unwrap()).contains(&ACCOUNT));
}

/// The measurements' counts (plan 10, Task 8): each close's broker time per (transit, day), the
/// latest kept; a copy of a version counts nothing again.
#[test]
fn the_record_counts_closes_for_the_roll_time() {
    let mut r = Record::new();
    let events = chain(3);
    r.ingest(&events[0], Some(5_000));
    r.ingest(&events[1], Some(9_000));
    r.ingest(&events[2], Some(12_000));
    // a copy of version 2, later: not counted
    r.ingest(&events[1], Some(60_000));
    let o = r.observed();
    let day = |s: &str| s.parse::<jiff::civil::Date>().unwrap();
    assert_eq!(o.closes.get(&(1, day("2027-01-01"))), Some(&5_000));
    assert_eq!(o.closes.get(&(1, day("2027-01-02"))), Some(&9_000));
    assert_eq!(o.closes.len(), 3);
    // closes are not outcomes
    assert!(o.published.is_empty() && o.by_type.is_empty());
}

#[test]
fn the_record_counts_outcomes_per_second_and_by_type() {
    let mut r = Record::new();
    let deposit = json!({
        "event_id": "9:1", "event_type": "deposited", "account_id": 9, "transit_id": 1,
        "version": 1, "booking_date": "2027-01-01", "recorded_at": "2027-01-01T12:00:00Z",
        "txn_id": "018f0000-0000-7000-8000-000000000001", "amount": "10.00",
        "value_date": "2027-01-01", "prev_hash": null,
    })
    .to_string()
    .into_bytes();
    r.ingest(&deposit, Some(1_700_000_000_400));
    let o = r.observed();
    assert_eq!(o.published.get(&1_700_000_000), Some(&1));
    assert_eq!(o.by_type.get("deposited"), Some(&1));
}
