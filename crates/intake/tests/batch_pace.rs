//! The batch rate cap (spec, "Mixed measurement", "The rate cap"): capped workers drain no
//! faster than the cap; uncapped ones are unaffected.
mod support;

use intake::batch::worker::{Session, WorkerSettings};
use std::time::{Duration, Instant};
use support::at;
use support::batch::*;
use uuid::Uuid;

const LINES: usize = 300;
const CAP: f64 = 100.0;
const WORKERS: usize = 2;

/// Seconds from the upload's answer until the batch is finished, each line costing `pace`.
async fn drain_secs(pace: Duration) -> f64 {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let mut accounts = Vec::new();
    for _ in 0..30 {
        accounts.push(open_account(&mut db.client, 1).await);
    }
    let lines: Vec<String> = (0..LINES)
        .map(|i| {
            let a = accounts[i % accounts.len()];
            line(Uuid::now_v7(), a, "deposit", "1.00", "2027-01-01")
        })
        .collect();
    let s = WorkerSettings { pace, ..quick() };
    let w = Workers::start(&db.url, decider(10), s, Session::default(), WORKERS);
    // longer than pace::IDLE: the workers save up no credit before the batch
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let id = uploaded(&db.url, &lines).await;
    let started = Instant::now();
    until(Duration::from_secs(60), "the batch finished", || {
        finished(&db.client, id)
    })
    .await;
    let secs = started.elapsed().as_secs_f64();
    w.stop().await;
    decided_once(&db.client, id).await;
    secs
}

#[tokio::test]
async fn a_capped_batch_drains_no_faster_than_the_cap_and_an_uncapped_one_is_unaffected() {
    // each worker's share: WORKERS / CAP seconds a line
    let capped = drain_secs(Duration::from_secs_f64(WORKERS as f64 / CAP)).await;
    let floor = LINES as f64 / CAP;
    assert!(
        capped >= floor * 0.95,
        "capped: {capped:.2} s; the cap allows {floor:.2} s at least"
    );
    assert!(
        capped <= floor * 1.5 + 2.0,
        "capped: {capped:.2} s, far slower than the cap"
    );
    let uncapped = drain_secs(Duration::ZERO).await;
    assert!(uncapped < floor * 0.5, "uncapped: {uncapped:.2} s");
}
