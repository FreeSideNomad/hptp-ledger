//! Status, results, the operator list and resume, retention, and the gauges (batch intake
//! spec, "The API", "Results, counts and retention", "Metrics").
mod support;

use axum::body::Body;
use axum::http::Request;
use axum::http::StatusCode;
use http_body_util::BodyExt;
use intake::batch::http::operator_router;
use intake::batch::monitor::{self, Stall};
use intake::batch::pass::PassEnd;
use intake::batch::retention;
use ledger::clock::Clock;
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use support::at;
use support::batch::*;
use tower::ServiceExt;
use uuid::Uuid;

#[tokio::test]
async fn status_counts_and_results_follow_the_batch() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let (app, api) = app(&db.url).await;
    let id = Uuid::now_v7();
    let lines = vec![
        line(Uuid::now_v7(), a, "deposit", "5.00", "2027-01-01"),
        line(Uuid::now_v7(), a, "withdrawal", "9.00", "2027-01-01"),
        line(Uuid::now_v7(), 999_999, "deposit", "1.00", "2027-01-01"),
    ];
    assert_eq!(put(&app, id, file(&lines)).await.0, StatusCode::ACCEPTED);
    let (s, _, body) = get(&app, &format!("/batches/{id}")).await;
    assert_eq!(s, StatusCode::OK);
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["state"], "queued");
    assert_eq!(
        v["counts"],
        json!({"accepted": 0, "rejected": 0, "txn_id_conflict": 0,
        "not_found": 0, "failed": 0, "pending": 3})
    );
    assert_eq!(v["parked_partitions"], 0);
    assert_eq!(v["finished_at"], Value::Null);
    let (s, _, body) = get(&app, &format!("/batches/{id}/results")).await;
    assert_eq!(s, StatusCode::CONFLICT);
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap()["status"],
        "batch_not_finished"
    );
    drain(&db.url, &decider(10), id, &db.client).await;
    let (_, _, body) = get(&app, &format!("/batches/{id}")).await;
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["state"], "finished");
    assert_eq!(
        v["counts"],
        json!({"accepted": 1, "rejected": 1, "txn_id_conflict": 0,
        "not_found": 1, "failed": 0, "pending": 0})
    );
    assert!(v["finished_at"].is_string());
    let (s, h, body) = get(&app, &format!("/batches/{id}/results")).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(h["content-type"], "application/x-ndjson");
    let rows: Vec<Value> = body
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["line"], 1);
    assert_eq!(rows[0]["status"], "accepted");
    assert!(rows[0]["booking_date"].is_string() && rows[0]["version"].is_i64());
    assert_eq!(rows[1]["status"], "rejected");
    assert_eq!(rows[1]["reason"], "insufficient_funds");
    assert_eq!(
        rows[2],
        json!({"line": 3, "txn_id": rows[2]["txn_id"], "status": "not_found"})
    );
    let (s, _, _) = get(&app, &format!("/batches/{}", Uuid::now_v7())).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    let ops = operator_router(api);
    let (s, _, body) = get(&ops, "/batches?state=finished").await;
    assert_eq!(s, StatusCode::OK);
    let list: Vec<Value> = serde_json::from_str(&body).unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0]["batch_id"], id.to_string());
    let (s, _, _) = get(&ops, "/batches?state=running").await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
}

async fn post(app: &axum::Router, uri: &str) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap()
        },
    )
}

#[tokio::test]
async fn a_parked_partition_keeps_the_batch_queued_and_the_operator_resumes_it() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let p = intake::batch::partition(a);
    let (app, api) = app(&db.url).await;
    let id = uploaded(
        &db.url,
        &[line(Uuid::now_v7(), a, "deposit", "1.00", "2027-01-01")],
    )
    .await;
    db.client
        .execute(
            "UPDATE batch_partition SET failed_passes = 5 WHERE batch_id = $1",
            &[&id],
        )
        .await
        .unwrap();
    let d = decider(10);
    let mut c = conn(&db.url, "batch-worker-parked").await;
    assert_eq!(once(&mut c, &d).await.end, PassEnd::Parked);
    let (_, _, body) = get(&app, &format!("/batches/{id}")).await;
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        (v["state"].clone(), v["parked_partitions"].clone()),
        (json!("queued"), json!(1))
    );
    // the operator finds the partition to resume in the status body, not in the logs
    assert_eq!(v["parked"], json!([p]));
    let (s, _, _) = get(&app, &format!("/batches/{id}/results")).await;
    assert_eq!(s, StatusCode::CONFLICT);
    let g = monitor::sample(&db.client, &mut Stall::default(), Instant::now())
        .await
        .unwrap();
    assert_eq!((g.partitions_open, g.partitions_parked), (0, 1));
    let ops = operator_router(api);
    let (s, v) = post(&ops, &format!("/batches/{id}/partitions/{p}/resume")).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(
        v,
        json!({"batch_id": id, "partition": p, "status": "resumed"})
    );
    let (s, v) = post(&ops, &format!("/batches/{id}/partitions/{p}/resume")).await;
    assert_eq!(
        (s, v["status"].clone()),
        (StatusCode::CONFLICT, json!("not_parked"))
    );
    let (s, _) = post(
        &ops,
        &format!("/batches/{}/partitions/{p}/resume", Uuid::now_v7()),
    )
    .await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    let (s, _) = post(&ops, &format!("/batches/{id}/partitions/64/resume")).await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    assert!(parked(&db.client).await.is_empty());
    drain(&db.url, &d, id, &db.client).await;
    let (_, _, body) = get(&app, &format!("/batches/{id}")).await;
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        (v["state"].clone(), v["parked_partitions"].clone()),
        (json!("finished"), json!(0))
    );
    assert_eq!(v["parked"], json!([]));
}

#[tokio::test]
async fn results_stream_page_by_page_in_line_order() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let lines: Vec<String> = (0..25_000)
        .map(|_| line(Uuid::now_v7(), a, "deposit", "1.00", "2027-01-01"))
        .collect();
    let id = uploaded(&db.url, &lines).await;
    drain(&db.url, &decider(50), id, &db.client).await;
    let (app, _) = app(&db.url).await;
    let (_, _, body) = get(&app, &format!("/batches/{id}/results")).await;
    let numbers: Vec<i64> = body
        .lines()
        .map(|l| {
            serde_json::from_str::<Value>(l).unwrap()["line"]
                .as_i64()
                .unwrap()
        })
        .collect();
    assert_eq!(numbers, (1..=25_000).collect::<Vec<_>>());
}

#[tokio::test]
async fn retention_expires_a_finished_batch_after_30_days_in_slices() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let lines: Vec<String> = (0..5)
        .map(|_| line(Uuid::now_v7(), a, "deposit", "1.00", "2027-01-01"))
        .collect();
    let (app, _) = app(&db.url).await;
    let id = Uuid::now_v7();
    put(&app, id, file(&lines)).await;
    drain(&db.url, &decider(10), id, &db.client).await;
    let c = ledger::db::connect(&db.url).await.unwrap();
    at(&db.client, "2027-01-30T09:00").await;
    assert_eq!(
        retention::sweep(&c, Clock::Simulated, 30, 2).await.unwrap(),
        0
    );
    at(&db.client, "2027-02-01T09:01").await;
    assert_eq!(
        retention::sweep(&c, Clock::Simulated, 30, 2).await.unwrap(),
        1
    );
    assert_eq!(rows(&db.client).await, [1, 0, 0, 0]);
    let (_, _, body) = get(&app, &format!("/batches/{id}")).await;
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap()["state"],
        "expired"
    );
    let (s, _, body) = get(&app, &format!("/batches/{id}/results")).await;
    assert_eq!(s, StatusCode::GONE);
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap()["status"],
        "results_expired"
    );
    // the same file again: 200, nothing written
    let (s, _, _) = put(&app, id, file(&lines)).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(rows(&db.client).await, [1, 0, 0, 0]);
}

#[test]
fn a_partition_whose_head_line_does_not_move_is_stalled_for_that_long() {
    let t0 = Instant::now();
    let (b, p) = (Uuid::now_v7(), 3i16);
    let mut s = Stall::default();
    assert_eq!(s.observe(t0, &[((b, p), Some(1))]), Duration::ZERO);
    assert_eq!(
        s.observe(t0 + Duration::from_secs(10), &[((b, p), Some(1))]),
        Duration::from_secs(10)
    );
    assert_eq!(
        s.observe(t0 + Duration::from_secs(12), &[((b, p), Some(5))]),
        Duration::ZERO
    );
    assert_eq!(s.observe(t0 + Duration::from_secs(20), &[]), Duration::ZERO);
}

#[tokio::test]
async fn the_gauges_count_batches_by_state_and_open_partitions() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    uploaded(
        &db.url,
        &[line(Uuid::now_v7(), a, "deposit", "1.00", "2027-01-01")],
    )
    .await;
    let c = ledger::db::connect(&db.url).await.unwrap();
    let g = monitor::sample(&c, &mut Stall::default(), Instant::now())
        .await
        .unwrap();
    assert_eq!((g.partitions_open, g.partitions_parked), (1, 0));
    assert!(g.batches.contains(&("queued".to_string(), 1)));
    assert!(g.batches.contains(&("finished".to_string(), 0)));
    assert!(g.batches.contains(&("expired".to_string(), 0)));
}

#[tokio::test]
async fn only_a_partition_whose_message_has_been_read_counts_as_stalled() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    uploaded(
        &db.url,
        &[line(Uuid::now_v7(), a, "deposit", "1.00", "2027-01-01")],
    )
    .await;
    let c = ledger::db::connect(&db.url).await.unwrap();
    let (t0, mut stall) = (Instant::now(), Stall::default());
    // queued, never read: open, but not stalled however long it waits
    monitor::sample(&c, &mut stall, t0).await.unwrap();
    let g = monitor::sample(&c, &mut stall, t0 + Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!((g.partitions_open, g.stalled), (1, Duration::ZERO));
    // read (a pass started) and its head line not moving: stalled from the first sample after
    c.execute("UPDATE pgmq.q_batch SET read_ct = 1", &[])
        .await
        .unwrap();
    monitor::sample(&c, &mut stall, t0 + Duration::from_secs(70))
        .await
        .unwrap();
    let g = monitor::sample(&c, &mut stall, t0 + Duration::from_secs(80))
        .await
        .unwrap();
    assert_eq!((g.partitions_open, g.stalled), (1, Duration::from_secs(10)));
}

/// A message the Done path left for its reader (its delete found it read again) outlives the
/// batch's rows unless retention removes it: a pass on it would end `Global` for ever.
#[tokio::test]
async fn retention_deletes_the_batchs_leftover_messages() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let id = uploaded(
        &db.url,
        &[line(Uuid::now_v7(), a, "deposit", "1.00", "2027-01-01")],
    )
    .await;
    let d = decider(10);
    drain(&db.url, &d, id, &db.client).await;
    let body = json!({"batch_id": id, "partition": intake::batch::partition(a)});
    db.client
        .execute("SELECT pgmq.send('batch', $1::jsonb)", &[&body])
        .await
        .unwrap();
    let c = ledger::db::connect(&db.url).await.unwrap();
    at(&db.client, "2027-02-01T09:01").await;
    assert_eq!(
        retention::sweep(&c, Clock::Simulated, 30, 2).await.unwrap(),
        1
    );
    let left: i64 = db
        .client
        .query_one("SELECT count(*) FROM pgmq.q_batch", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(left, 0);
    let mut w = conn(&db.url, "batch-worker-after-retention").await;
    assert_eq!(once(&mut w, &d).await.end, PassEnd::Empty);
}

/// A resume that lands while a park is under way (state set, TSQ entry not yet written) waits
/// for the parking pass's lease, then retries the entry: nothing is left hidden.
#[tokio::test]
async fn a_resume_during_a_park_waits_for_the_lease_and_leaves_nothing_hidden() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let p = intake::batch::partition(a);
    let (_, api) = app(&db.url).await;
    let id = uploaded(
        &db.url,
        &[line(Uuid::now_v7(), a, "deposit", "1.00", "2027-01-01")],
    )
    .await;
    // the parking worker: the lease, the message, the state; its TSQ entry not yet written
    let mut w = ledger::db::connect(&db.url).await.unwrap();
    w.execute(intake::batch::pass::LEASE_SQL, &[&i32::from(p)])
        .await
        .unwrap();
    let q = intake::db::batch_queue();
    let msg = q.read(&w, 60).await.unwrap().unwrap();
    w.execute(
        "UPDATE batch_partition SET state = 'parked' WHERE batch_id = $1 AND partition = $2",
        &[&id, &p],
    )
    .await
    .unwrap();
    let ops = operator_router(api);
    let uri = format!("/batches/{id}/partitions/{p}/resume");
    let resume = tokio::spawn(async move { post(&ops, &uri).await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        partition_states(&db.client, id).await,
        ["parked"],
        "resume did not wait"
    );
    assert!(!resume.is_finished());
    support::batch::put_in_tsq(&mut w, &msg, "test park").await;
    w.batch_execute("SELECT pg_advisory_unlock_all()")
        .await
        .unwrap();
    let (s, v) = resume.await.unwrap();
    assert_eq!((s, v["status"].clone()), (StatusCode::OK, json!("resumed")));
    assert!(parked(&db.client).await.is_empty());
    assert_eq!(partition_states(&db.client, id).await, ["open"]);
    drain(&db.url, &decider(10), id, &db.client).await;
}

#[tokio::test]
async fn a_results_stream_missing_a_line_breaks_the_body_instead_of_a_short_200() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let lines: Vec<String> = (0..3)
        .map(|_| line(Uuid::now_v7(), a, "deposit", "1.00", "2027-01-01"))
        .collect();
    let id = uploaded(&db.url, &lines).await;
    drain(&db.url, &decider(10), id, &db.client).await;
    let (app, _) = app(&db.url).await;
    // retention's ctid slices delete lines in no particular order; take one out mid-range
    for gone in ["line = 2", "line = 3"] {
        db.client
            .execute(
                &format!("DELETE FROM batch_line WHERE batch_id = $1 AND {gone}"),
                &[&id],
            )
            .await
            .unwrap();
        let req = Request::builder()
            .uri(format!("/batches/{id}/results"))
            .body(Body::empty())
            .unwrap();
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert!(
            res.into_body().collect().await.is_err(),
            "{gone} deleted: the body must break, not end as a complete-looking 200"
        );
    }
}
