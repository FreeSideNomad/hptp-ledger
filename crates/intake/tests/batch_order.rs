//! One batch at a time (spec, "Mixed measurement", "One batch at a time"): batches drain in
//! commit order, one after another; a batch uploaded while another drains waits, then drains; a
//! parked partition blocks the batches after it until it is resumed; a stuck state (waiting
//! batches, none released) heals at the next load; concurrent loads and finishes release every
//! batch once, and never two at a time.
mod support;

use intake::batch::park::{self, Resume};
use intake::batch::read;
use intake::batch::worker::Session;
use ledger::faults;
use std::time::{Duration, Instant};
use support::at;
use support::batch::*;
use tokio_postgres::Client;
use uuid::Uuid;

fn dep(account: i64) -> String {
    line(Uuid::now_v7(), account, "deposit", "1.00", "2027-01-01")
}

/// `n` deposits, round-robin over `accounts`.
fn deposits(accounts: &[i64], n: usize) -> Vec<String> {
    (0..n).map(|i| dep(accounts[i % accounts.len()])).collect()
}

async fn accounts(c: &mut Client, n: usize) -> Vec<i64> {
    let mut v = Vec::new();
    for _ in 0..n {
        v.push(open_account(c, 1).await);
    }
    v
}

async fn released(c: &Client, id: Uuid) -> bool {
    c.query_one("SELECT released FROM batches WHERE batch_id = $1", &[&id])
        .await
        .unwrap()
        .get(0)
}

async fn messages_of(c: &Client, id: Uuid) -> i64 {
    c.query_one(
        "SELECT count(*) FROM pgmq.q_batch WHERE message->>'batch_id' = $1",
        &[&id.to_string()],
    )
    .await
    .unwrap()
    .get(0)
}

async fn seq(c: &Client, id: Uuid) -> i64 {
    c.query_one("SELECT seq FROM batches WHERE batch_id = $1", &[&id])
        .await
        .unwrap()
        .get(0)
}

/// In one snapshot: `second` has a decided line while `first` is not finished.
async fn overlapping(c: &Client, first: Uuid, second: Uuid) -> bool {
    c.query_one(
        "SELECT (SELECT state FROM batches WHERE batch_id = $1) <> 'finished'
            AND EXISTS (SELECT 1 FROM batch_line WHERE batch_id = $2 AND status IS NOT NULL)",
        &[&first, &second],
    )
    .await
    .unwrap()
    .get(0)
}

async fn both_finished(c: &Client, first: Uuid, second: Uuid) -> bool {
    finished(c, first).await && finished(c, second).await
}

#[tokio::test]
async fn two_batches_drain_one_after_the_other_in_commit_order() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let acc = accounts(&mut db.client, 8).await;
    let first = uploaded(&db.url, &deposits(&acc, 200)).await;
    let second = uploaded(&db.url, &deposits(&acc, 200)).await;
    assert!(released(&db.client, first).await);
    assert!(messages_of(&db.client, first).await > 1);
    // the second waits behind the first: not released, no message
    assert!(!released(&db.client, second).await);
    assert_eq!(messages_of(&db.client, second).await, 0);
    assert!(seq(&db.client, first).await < seq(&db.client, second).await);
    // the operator sees the order and who waits
    let st = read::status(&db.client, second).await.unwrap().unwrap();
    assert_eq!(
        (st.seq, st.waiting),
        (Some(seq(&db.client, second).await), true)
    );
    assert!(
        !read::status(&db.client, first)
            .await
            .unwrap()
            .unwrap()
            .waiting
    );
    let listed = read::list(&db.client, Some("queued"), 10).await.unwrap();
    let order: Vec<String> = listed
        .iter()
        .map(|v| v["batch_id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(order, [second.to_string(), first.to_string()]);
    assert_eq!(listed[0]["waiting"], true);
    let w = Workers::start(&db.url, decider(10), quick(), Session::default(), 4);
    let deadline = Instant::now() + Duration::from_secs(60);
    while !both_finished(&db.client, first, second).await {
        assert!(
            !overlapping(&db.client, first, second).await,
            "the second batch decided a line before the first finished"
        );
        assert!(Instant::now() < deadline, "not finished within 60 s");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    w.stop().await;
    decided_once(&db.client, first).await;
    decided_once(&db.client, second).await;
}

#[tokio::test]
async fn a_batch_uploaded_while_another_drains_waits_then_drains() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let acc = accounts(&mut db.client, 8).await;
    let first = uploaded(&db.url, &deposits(&acc, 100)).await;
    // hold the first batch's first group: it is draining when the second is uploaded
    let paused = faults::pause_at(first, "group.after_read");
    let w = Workers::start(&db.url, decider(10), quick(), Session::default(), 2);
    paused.reached(1).await;
    let second = uploaded(&db.url, &deposits(&acc, 50)).await;
    assert!(!released(&db.client, second).await);
    assert_eq!(messages_of(&db.client, second).await, 0);
    paused.release();
    until(Duration::from_secs(60), "both finished", || {
        both_finished(&db.client, first, second)
    })
    .await;
    w.stop().await;
    assert!(seq(&db.client, first).await < seq(&db.client, second).await);
    decided_once(&db.client, first).await;
    decided_once(&db.client, second).await;
}

#[tokio::test]
async fn a_parked_partition_blocks_the_batches_after_it_until_it_is_resumed() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let p = intake::batch::partition(a);
    let first = uploaded(&db.url, &[dep(a), dep(a)]).await;
    let second = uploaded(&db.url, &[dep(a)]).await;
    // the first batch's only partition marked parked: its next reader parks it in the TSQ
    db.client
        .execute(
            "UPDATE batch_partition SET state = 'parked' WHERE batch_id = $1",
            &[&first],
        )
        .await
        .unwrap();
    let w = Workers::start(&db.url, decider(10), quick(), Session::default(), 2);
    until(
        Duration::from_secs(30),
        "the partition in the TSQ",
        || async { parked(&db.client).await.len() == 1 },
    )
    .await;
    // the second batch waits behind the parked one: not released, nothing decided
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!released(&db.client, second).await);
    assert!(
        results(&db.client, second)
            .await
            .iter()
            .all(|(_, s, _)| s.is_none())
    );
    assert_eq!(
        park::resume(&mut db.client, first, p).await.unwrap(),
        Resume::Resumed
    );
    until(Duration::from_secs(60), "both finished", || {
        both_finished(&db.client, first, second)
    })
    .await;
    w.stop().await;
    decided_once(&db.client, first).await;
    decided_once(&db.client, second).await;
}

#[tokio::test]
async fn waiting_batches_with_none_released_are_released_by_the_next_load() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let acc = accounts(&mut db.client, 4).await;
    let first = uploaded(&db.url, &deposits(&acc, 20)).await;
    let second = uploaded(&db.url, &deposits(&acc, 20)).await;
    // the stuck state: the first finished without the release rule (an operator's SQL, an old
    // worker), its messages gone; the second waits and nothing is released
    db.client
        .execute(
            "DELETE FROM pgmq.q_batch WHERE message->>'batch_id' = $1",
            &[&first.to_string()],
        )
        .await
        .unwrap();
    db.client
        .execute(
            "UPDATE batches SET state = 'finished', finished_at = now() WHERE batch_id = $1",
            &[&first],
        )
        .await
        .unwrap();
    assert!(!released(&db.client, second).await);
    // the next load applies the rule: the oldest waiting batch is released, not the new one
    let third = uploaded(&db.url, &deposits(&acc, 20)).await;
    assert!(released(&db.client, second).await);
    assert!(messages_of(&db.client, second).await > 0);
    assert!(!released(&db.client, third).await);
    let w = Workers::start(&db.url, decider(10), quick(), Session::default(), 2);
    until(Duration::from_secs(60), "both finished", || {
        both_finished(&db.client, second, third)
    })
    .await;
    w.stop().await;
    decided_once(&db.client, second).await;
    decided_once(&db.client, third).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_loads_and_finishes_release_every_batch_once_and_one_at_a_time() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let acc = accounts(&mut db.client, 8).await;
    let w = Workers::start(&db.url, decider(10), quick(), Session::default(), 4);
    let mut uploads = Vec::new();
    for _ in 0..6 {
        let (url, lines) = (db.url.clone(), deposits(&acc, 30));
        uploads.push(tokio::spawn(async move { uploaded(&url, &lines).await }));
    }
    // every upload answered first: no batch can be loaded after the loop below ends
    let mut ids = Vec::new();
    for u in uploads {
        ids.push(u.await.unwrap());
    }
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let r = db
            .client
            .query_one(
                "SELECT count(*) FILTER (WHERE released), count(*) FROM batches WHERE state = 'queued'",
                &[],
            )
            .await
            .unwrap();
        let (released_open, open): (i64, i64) = (r.get(0), r.get(1));
        assert!(
            released_open <= 1,
            "{released_open} batches released and unfinished at once"
        );
        if open == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{open} batches unfinished after 90 s"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    w.stop().await;
    for id in ids {
        assert!(finished(&db.client, id).await);
        decided_once(&db.client, id).await;
    }
}
