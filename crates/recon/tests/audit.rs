//! Task 7: the daily archive audit, against an in-memory store.
use archiver::event::Row;
use jiff::Timestamp;
use jiff::civil::{Date, date};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStoreExt, PutPayload};
use recon::audit;
use recon::store::Store;
use serde_json::Value;
use std::sync::Arc;

const D1: Date = date(2027, 1, 4);
const D2: Date = date(2027, 1, 5);

/// Account `account`'s `version`, arrived on `day`; `copy` tells two copies of a version apart.
fn row(account: i64, version: i64, copy: &str, prev: Option<&str>, day: Date, offset: i64) -> Row {
    let at: Timestamp = jiff::tz::TimeZone::UTC
        .to_timestamp(day.at(12, 0, 0, 0))
        .unwrap();
    Row {
        event_id: format!("{account}:{version}"),
        event_type: "deposited".into(),
        account_id: account,
        transit_id: 1,
        version,
        booking_date: day,
        recorded_at: at,
        prev_hash: prev.map(str::to_string),
        hash: format!("{account}:{version}{copy}"),
        kafka_partition: 0,
        kafka_offset: offset,
        kafka_timestamp: at,
        payload: "{}".into(),
    }
}

async fn archive(os: &InMemory, rows: &[Row]) {
    for (i, r) in rows.iter().enumerate() {
        let path = archiver::file::path(r.arrival_date(), 0, i as i64, i as i64);
        let bytes = archiver::file::write(std::slice::from_ref(r)).unwrap();
        os.put(&path, PutPayload::from(bytes)).await.unwrap();
    }
}

async fn audit_json(reports: &InMemory, day: Date) -> Value {
    let b = reports
        .get(&Path::from(format!("reports/dt={day}/audit.json")))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    serde_json::from_slice(&b).unwrap()
}

/// A clean chain over two days, then on D2: a rewritten version 3 and account 2 skipping
/// version 2.
fn history() -> Vec<Row> {
    vec![
        row(1, 1, "", None, D1, 0),
        row(1, 2, "", Some("1:1"), D1, 1),
        row(1, 3, "", Some("1:2"), D2, 2),
        row(1, 3, "'", Some("1:2"), D2, 3),
        row(2, 1, "", None, D1, 4),
        row(2, 3, "", Some("2:2"), D2, 5),
    ]
}

#[tokio::test]
async fn a_clean_day_writes_an_empty_audit() {
    let (arch, reports) = (InMemory::new(), Arc::new(InMemory::new()));
    archive(&arch, &history()).await;
    let store = Store::new(reports.clone());
    let findings = audit::day(&arch, &store, D1).await.unwrap();
    assert!(findings.is_empty(), "{findings:?}");
    assert_eq!(
        audit_json(&reports, D1).await["findings"],
        serde_json::json!([])
    );
}

#[tokio::test]
async fn a_rewrite_and_a_gap_across_midnight_are_found_on_their_day() {
    let (arch, reports) = (InMemory::new(), Arc::new(InMemory::new()));
    archive(&arch, &history()).await;
    let store = Store::new(reports.clone());
    let findings = audit::day(&arch, &store, D2).await.unwrap();
    let v = audit_json(&reports, D2).await;
    let kinds: Vec<(&str, i64)> = v["findings"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| {
            (
                f["kind"].as_str().unwrap(),
                f["account_id"].as_i64().unwrap(),
            )
        })
        .collect();
    // account 1's version 3 links to 1:2, archived on D1: a rewrite, and no broken link
    assert_eq!(kinds, [("rewritten", 1), ("gap", 2)], "{v}");
    assert_eq!(findings.len(), 2);
    assert_eq!(v["findings"][1]["after"], 1);
    assert_eq!(v["findings"][1]["next"], 3);
}

#[tokio::test]
async fn a_finding_of_the_day_before_is_not_reported_again() {
    let (arch, reports) = (InMemory::new(), Arc::new(InMemory::new()));
    let mut rows = history();
    rows.push(row(3, 1, "", None, D1, 6));
    rows.push(row(3, 3, "", Some("3:2"), D1, 7));
    archive(&arch, &rows).await;
    let store = Store::new(reports.clone());
    let d1 = audit::day(&arch, &store, D1).await.unwrap();
    assert_eq!(d1.len(), 1, "account 3's gap, on D1");
    let d2 = audit::day(&arch, &store, D2).await.unwrap();
    assert!(d2.iter().all(|f| f["account_id"] != 3), "{d2:?}");
}

#[tokio::test]
async fn an_audit_is_written_once() {
    let (arch, reports) = (InMemory::new(), Arc::new(InMemory::new()));
    archive(&arch, &history()).await;
    let store = Store::new(reports.clone());
    audit::day(&arch, &store, D2).await.unwrap();
    let first = audit_json(&reports, D2).await;
    audit::day(&arch, &store, D2).await.unwrap();
    assert_eq!(audit_json(&reports, D2).await, first);
}

#[test]
fn days_are_audited_once_their_arrival_day_has_ended_and_the_grace_passed() {
    let grace = jiff::SignedDuration::from_hours(1);
    let at = |s: &str| s.parse::<Timestamp>().unwrap();
    assert_eq!(
        audit::due(None, D1, at("2027-01-05T00:30:00Z"), grace),
        vec![]
    );
    assert_eq!(
        audit::due(None, D1, at("2027-01-05T01:00:00Z"), grace),
        vec![D1]
    );
    assert_eq!(
        audit::due(None, D1, at("2027-01-06T02:00:00Z"), grace),
        vec![D1, D2]
    );
    assert_eq!(
        audit::due(Some(D1), D1, at("2027-01-06T02:00:00Z"), grace),
        vec![D2]
    );
}

#[test]
fn a_checkpoint_saved_before_the_audit_existed_still_loads() {
    let old = r#"{"offsets":{},"state":{"progress":[],"accounts":{},"reported":{},"late":[]},"outbox":[]}"#;
    let cp: recon::store::Checkpoint = serde_json::from_str(old).unwrap();
    assert_eq!(cp.audited, None);
}
