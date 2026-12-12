//! `PUT /batches/{batch_id}` (batch intake spec, "The API", "Upload", "Testing: Upload").
mod support;

use axum::body::Body;
use axum::http::StatusCode;
use bytes::Bytes;
use futures::SinkExt;
use futures::channel::mpsc;
use intake::batch::http::router;
use intake::batch::{Limits, partition};
use serde_json::json;
use std::time::Duration;
use support::at;
use support::batch::{api_with, app, file, line, put, rows, until};
use uuid::Uuid;

type Chunk = Result<Bytes, std::io::Error>;

fn lines(n: usize) -> Vec<String> {
    (0..n)
        .map(|i| {
            line(
                Uuid::now_v7(),
                (i % 50 + 1) as i64,
                "deposit",
                "1.00",
                "2027-01-01",
            )
        })
        .collect()
}

#[tokio::test]
async fn an_upload_commits_its_lines_partitions_and_one_message_per_partition_in_order() {
    let db = support::start().await;
    at(&db.client, "2027-01-01T10:00").await;
    let (app, api) = app(&db.url).await;
    let id = Uuid::now_v7();
    let ls = lines(120);
    let (status, _, body) = put(&app, id, file(&ls)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["batch_id"], id.to_string());
    assert_eq!(body["lines"], 120);
    assert_eq!(body["uploaded_at"], "2027-01-01T15:00:00Z");
    let parts: std::collections::BTreeSet<i16> = (1..=50).map(partition).collect();
    let r = db
        .client
        .query_one(
            "SELECT state, lines, open_partitions FROM batches WHERE batch_id = $1",
            &[&id],
        )
        .await
        .unwrap();
    assert_eq!(r.get::<_, String>(0), "queued");
    assert_eq!(r.get::<_, i64>(1), 120);
    assert_eq!(r.get::<_, i32>(2) as usize, parts.len());
    let msgs = db
        .client
        .query(
            "SELECT message, headers->>'x-pgmq-group' FROM pgmq.q_batch ORDER BY msg_id",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(msgs.len(), parts.len());
    for (m, p) in msgs.iter().zip(&parts) {
        assert_eq!(
            m.get::<_, serde_json::Value>(0),
            json!({"batch_id": id, "partition": p})
        );
        assert_eq!(m.get::<_, String>(1), format!("batch:{p}"));
    }
    let lines_in: i64 = db
        .client
        .query_one(
            "SELECT count(*) FROM batch_line WHERE batch_id = $1 AND status IS NULL",
            &[&id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(lines_in, 120);
    // the spool is removed once the load commits
    assert_eq!(std::fs::read_dir(api.spool_dir()).unwrap().count(), 0);
}

#[tokio::test]
async fn a_bad_line_at_line_700000_gives_400_and_leaves_no_rows() {
    let db = support::start().await;
    at(&db.client, "2027-01-01T10:00").await;
    let (app, api) = app(&db.url).await;
    let id = Uuid::now_v7();
    let body = futures::stream::iter((0..700).map(|k| {
        let mut s = String::with_capacity(1000 * 130);
        for i in 0..1000 {
            let n = k * 1000 + i + 1;
            if n == 700_000 {
                s.push_str("{\"oops\":1}\n");
            } else {
                s.push_str(&line(Uuid::now_v7(), 1, "deposit", "1.00", "2027-01-01"));
                s.push('\n');
            }
        }
        Ok::<_, std::io::Error>(Bytes::from(s))
    }));
    let (status, _, body) = put(&app, id, Body::from_stream(body)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body["problems"][0]
            .as_str()
            .unwrap()
            .starts_with("line 700000: "),
        "{body}"
    );
    assert_eq!(rows(&db.client).await, [0, 0, 0, 0]);
    assert_eq!(std::fs::read_dir(api.spool_dir()).unwrap().count(), 0);
}

#[tokio::test]
async fn the_same_file_gives_200_and_writes_nothing_another_file_gives_409() {
    let db = support::start().await;
    at(&db.client, "2027-01-01T10:00").await;
    let (app, _) = app(&db.url).await;
    let id = Uuid::now_v7();
    let f = file(&lines(3));
    let (s1, _, b1) = put(&app, id, f.clone()).await;
    assert_eq!(s1, StatusCode::ACCEPTED);
    let before = rows(&db.client).await;
    let (s2, _, b2) = put(&app, id, f).await;
    assert_eq!(s2, StatusCode::OK);
    assert_eq!(b1, b2);
    assert_eq!(rows(&db.client).await, before);
    let (s3, _, b3) = put(&app, id, file(&lines(3))).await;
    assert_eq!(s3, StatusCode::CONFLICT);
    assert_eq!(b3, json!({"batch_id": id, "status": "batch_id_conflict"}));
    assert_eq!(rows(&db.client).await, before);
}

#[tokio::test]
async fn two_concurrent_uploads_of_one_id_do_not_wait_on_each_others_stream() {
    let db = support::start().await;
    at(&db.client, "2027-01-01T10:00").await;
    let (app, _) = app(&db.url).await;
    let id = Uuid::now_v7();
    let f = file(&lines(4));
    let (mut tx, rx) = mpsc::channel::<Chunk>(1);
    let slow = tokio::spawn({
        let app = app.clone();
        async move { put(&app, id, Body::from_stream(rx)).await }
    });
    let half = f.len() / 2;
    tx.send(Ok(Bytes::from(f[..half].to_string())))
        .await
        .unwrap();
    // the second upload of the same id commits while the first is still streaming
    let (s2, _, _) = tokio::time::timeout(Duration::from_secs(10), put(&app, id, f.clone()))
        .await
        .expect("the second upload did not wait for the first's stream");
    assert_eq!(s2, StatusCode::ACCEPTED);
    tx.send(Ok(Bytes::from(f[half..].to_string())))
        .await
        .unwrap();
    drop(tx);
    let (s1, _, _) = slow.await.unwrap();
    assert_eq!(s1, StatusCode::OK);
    assert_eq!(rows(&db.client).await[0], 1);
}

#[tokio::test]
async fn a_dropped_client_leaves_nothing_and_no_spool() {
    let db = support::start().await;
    at(&db.client, "2027-01-01T10:00").await;
    let (app, api) = app(&db.url).await;
    let (mut tx, rx) = mpsc::channel::<Chunk>(1);
    let call = tokio::spawn({
        let app = app.clone();
        async move { put(&app, Uuid::now_v7(), Body::from_stream(rx)).await }
    });
    tx.send(Ok(Bytes::from(file(&lines(10))))).await.unwrap();
    tx.send(Err(std::io::Error::other("connection reset")))
        .await
        .unwrap();
    let _ = call.await;
    assert_eq!(rows(&db.client).await, [0, 0, 0, 0]);
    assert_eq!(std::fs::read_dir(api.spool_dir()).unwrap().count(), 0);
}

#[tokio::test]
async fn no_transaction_is_open_while_the_body_streams() {
    let db = support::start().await;
    at(&db.client, "2027-01-01T10:00").await;
    let (app, _) = app(&db.url).await;
    let (mut tx, rx) = mpsc::channel::<Chunk>(1);
    let call = tokio::spawn({
        let app = app.clone();
        async move { put(&app, Uuid::now_v7(), Body::from_stream(rx)).await }
    });
    tx.send(Ok(Bytes::from(file(&lines(10))))).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let open: i64 = db
        .client
        .query_one(
            "SELECT count(*) FROM pg_stat_activity
          WHERE application_name LIKE 'batch-upload-test-%' AND xact_start IS NOT NULL",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(open, 0);
    drop(tx);
    assert_eq!(call.await.unwrap().0, StatusCode::ACCEPTED);
}

#[tokio::test]
async fn a_third_upload_while_two_run_is_503_with_retry_after_5() {
    let db = support::start().await;
    at(&db.client, "2027-01-01T10:00").await;
    let app = router(api_with(&db.url, Limits::default(), 2, Duration::from_secs(1800)).await);
    let mut senders = Vec::new();
    for _ in 0..2 {
        let (tx, rx) = mpsc::channel::<Chunk>(1);
        senders.push(tx);
        let app = app.clone();
        tokio::spawn(async move { put(&app, Uuid::now_v7(), Body::from_stream(rx)).await });
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (status, headers, _) = put(&app, Uuid::now_v7(), file(&lines(1))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers["retry-after"], "5");
}

#[tokio::test]
async fn past_the_deadline_is_408_and_past_the_limits_413() {
    let db = support::start().await;
    at(&db.client, "2027-01-01T10:00").await;
    let api = api_with(&db.url, Limits::default(), 2, Duration::from_millis(300)).await;
    let app = router(api.clone());
    let (mut tx, rx) = mpsc::channel::<Chunk>(1);
    tx.send(Ok(Bytes::from(file(&lines(2))))).await.unwrap();
    let (status, _, _) = put(&app, Uuid::now_v7(), Body::from_stream(rx)).await;
    assert_eq!(status, StatusCode::REQUEST_TIMEOUT);
    // the spool the deadline cut short is removed
    assert_eq!(std::fs::read_dir(api.spool_dir()).unwrap().count(), 0);
    let small = Limits {
        max_lines: 2,
        ..Limits::default()
    };
    let app = router(api_with(&db.url, small, 2, Duration::from_secs(10)).await);
    let (status, _, body) = put(&app, Uuid::now_v7(), file(&lines(3))).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");
    let (status, _, _) = put(&app, Uuid::now_v7(), "").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(rows(&db.client).await, [0, 0, 0, 0]);
}

#[tokio::test]
async fn loads_commit_one_at_a_time_and_only_the_first_is_released() {
    let db = support::start().await;
    at(&db.client, "2027-01-01T10:00").await;
    let (app, _) = app(&db.url).await;
    // several accounts, so each load sends several messages
    let ls = |n: i64| -> Vec<String> {
        (1..=n)
            .map(|acct| line(Uuid::now_v7(), acct, "deposit", "1.00", "2027-01-01"))
            .collect()
    };
    let (a, b) = (Uuid::now_v7(), Uuid::now_v7());
    // the test holds the commit lock, so both loads queue on it
    db.client
        .execute("SELECT pg_advisory_lock(hashtext('batch_commit'))", &[])
        .await
        .unwrap();
    let waiting = || async {
        db.client
            .query_one(
                "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
                  WHERE l.locktype = 'advisory' AND NOT l.granted AND l.objsubid = 1
                    AND l.objid = (hashtext('batch_commit')::bigint & 4294967295)::oid
                    AND s.application_name LIKE 'batch-upload-test-%'",
                &[],
            )
            .await
            .unwrap()
            .get::<_, i64>(0)
    };
    let upload = |id: Uuid, f: String| {
        let app = app.clone();
        tokio::spawn(async move { put(&app, id, f).await })
    };
    let first = upload(b, file(&ls(20)));
    until(
        Duration::from_secs(10),
        "B waits on the commit lock",
        || async { waiting().await == 1 },
    )
    .await;
    let second = upload(a, file(&ls(20)));
    until(
        Duration::from_secs(10),
        "A waits on the commit lock too",
        || async { waiting().await == 2 },
    )
    .await;
    db.client
        .execute("SELECT pg_advisory_unlock(hashtext('batch_commit'))", &[])
        .await
        .unwrap();
    assert_eq!(first.await.unwrap().0, StatusCode::ACCEPTED);
    assert_eq!(second.await.unwrap().0, StatusCode::ACCEPTED);
    // the lock's queue is FIFO: B commits first and is released; A waits behind it (released by
    // B's finish), so only B's messages are queued
    let order: Vec<Uuid> = db
        .client
        .query(
            "SELECT (message->>'batch_id')::uuid FROM pgmq.q_batch ORDER BY msg_id",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert!(
        order.len() > 1 && order.iter().all(|x| *x == b),
        "{order:?}"
    );
    let r = db
        .client
        .query_one(
            "SELECT (SELECT seq FROM batches WHERE batch_id = $1)
                  < (SELECT seq FROM batches WHERE batch_id = $2),
                    (SELECT released FROM batches WHERE batch_id = $1),
                    (SELECT released FROM batches WHERE batch_id = $2)",
            &[&b, &a],
        )
        .await
        .unwrap();
    assert_eq!(
        (
            r.get::<_, bool>(0),
            r.get::<_, bool>(1),
            r.get::<_, bool>(2)
        ),
        (true, true, false)
    );
}

#[tokio::test]
async fn no_connection_within_the_wait_is_503_with_retry_after_5_and_leaves_nothing() {
    let db = support::start().await;
    at(&db.client, "2027-01-01T10:00").await;
    let (app, api) = app(&db.url).await;
    // step 3: the body is spooled, then no connection is free
    let (mut tx, rx) = mpsc::channel::<Chunk>(1);
    let call = tokio::spawn({
        let app = app.clone();
        async move { put(&app, Uuid::now_v7(), Body::from_stream(rx)).await }
    });
    tx.send(Ok(Bytes::from(file(&lines(10))))).await.unwrap();
    let dir = api.spool_dir().to_path_buf();
    until(Duration::from_secs(5), "the spool exists", || async {
        std::fs::read_dir(&dir).unwrap().count() == 1
    })
    .await;
    let held = [api.pool.get(None).await, api.pool.get(None).await];
    drop(tx);
    let (status, headers, body) = call.await.unwrap();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(headers["retry-after"], "5");
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
    // step 1: no connection either
    let (status, headers, _) = put(&app, Uuid::now_v7(), file(&lines(1))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers["retry-after"], "5");
    drop(held);
    assert_eq!(rows(&db.client).await, [0, 0, 0, 0]);
}
