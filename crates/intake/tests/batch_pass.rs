//! One pass of a batch worker, steps 2–6 (batch intake spec, "The batch worker"; "Testing:
//! Order", "Failure takes the account", "Locks", "Leases and crashes", "The window",
//! "Idempotency").
mod support;

use intake::batch::park::{self, Resume};
use intake::batch::partition;
use intake::batch::pass::{LEASE_SQL, Leased, PassEnd, PassSettings, Stats, run_once};
use ledger::commands::{Kind, Posting};
use ledger::faults;
use ledger::prepared::Prepared;
use ledger::store::Stamps;
use rust_decimal_macros::dec;
use serde_json::json;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use support::batch::*;
use support::{SIM, at, broken_v2, d, v2};
use uuid::Uuid;

fn dep(account: i64, amount: &str, vd: &str) -> String {
    line(Uuid::now_v7(), account, "deposit", amount, vd)
}

fn status_of(
    r: &[(i64, Option<String>, Option<serde_json::Value>)],
    line: i64,
) -> (String, serde_json::Value) {
    let (_, s, v) = r.iter().find(|(l, _, _)| *l == line).unwrap();
    (s.clone().unwrap_or_default(), v.clone().unwrap_or_default())
}

/// Two accounts in one partition, so one pass decides both.
async fn same_partition(c: &mut tokio_postgres::Client) -> (i64, i64) {
    let a = open_account(c, 1).await;
    let mut b = open_account(c, 1).await;
    while partition(b) != partition(a) {
        b = open_account(c, 1).await;
    }
    (a, b)
}

#[tokio::test]
async fn an_accounts_3000_lines_are_decided_in_file_order() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let lines: Vec<String> = (0..3000).map(|_| dep(a, "1.00", "2027-01-01")).collect();
    let id = uploaded(&db.url, &lines).await;
    drain(&db.url, &decider(10), id, &db.client).await;
    let r = results(&db.client, id).await;
    let versions: Vec<i64> = r
        .iter()
        .map(|(_, s, v)| {
            assert_eq!(s.as_deref(), Some("accepted"));
            v.as_ref().unwrap()["version"].as_i64().unwrap()
        })
        .collect();
    assert!(
        versions.windows(2).all(|w| w[0] < w[1]),
        "versions follow line order"
    );
}

#[tokio::test]
async fn a_withdrawal_that_needs_an_earlier_deposit_is_accepted() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let id = uploaded(
        &db.url,
        &[
            dep(a, "50.00", "2027-01-01"),
            line(Uuid::now_v7(), a, "withdrawal", "50.00", "2027-01-01"),
        ],
    )
    .await;
    drain(&db.url, &decider(10), id, &db.client).await;
    let r = results(&db.client, id).await;
    assert_eq!(status_of(&r, 2).0, "accepted");
}

#[tokio::test]
async fn two_batches_decide_a_shared_account_in_commit_order_even_when_the_second_started_first() {
    use axum::body::Body;
    use bytes::Bytes;
    use futures::SinkExt;
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let (app, _) = app(&db.url).await;
    let (first, second) = (Uuid::now_v7(), Uuid::now_v7());
    let (mut tx, rx) = futures::channel::mpsc::channel::<Result<Bytes, std::io::Error>>(1);
    let late = tokio::spawn({
        let app = app.clone();
        async move { put(&app, second, Body::from_stream(rx)).await }
    });
    // the second file starts first: a withdrawal that needs the first file's deposit
    tx.send(Ok(Bytes::from(line(
        Uuid::now_v7(),
        a,
        "withdrawal",
        "70.00",
        "2027-01-01",
    ))))
    .await
    .unwrap();
    assert_eq!(
        put(&app, first, file(&[dep(a, "70.00", "2027-01-01")]))
            .await
            .0,
        axum::http::StatusCode::ACCEPTED
    );
    tx.send(Ok(Bytes::from("\n"))).await.unwrap();
    drop(tx);
    assert_eq!(late.await.unwrap().0, axum::http::StatusCode::ACCEPTED);
    let d = decider(10);
    drain(&db.url, &d, first, &db.client).await;
    drain(&db.url, &d, second, &db.client).await;
    assert_eq!(
        status_of(&results(&db.client, second).await, 1).0,
        "accepted"
    );
}

#[tokio::test]
async fn an_account_under_repair_fails_its_line_and_takes_its_later_lines() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let (x, y) = (
        open_account(&mut db.client, 1).await,
        open_account(&mut db.client, 1).await,
    );
    // x's day-end fails under the broken product: a balance over 900,000.00, then midnight
    let big = Posting {
        txn_id: Uuid::now_v7(),
        account_id: x,
        kind: Kind::Deposit,
        amount: dec!(950000.00),
        value_date: d(2027, 1, 1),
        accepted_on: None,
    };
    ledger::commands::post_with(
        &mut db.client,
        &Prepared::off(),
        &broken_v2(),
        SIM,
        &big,
        Stamps::NONE,
    )
    .await
    .unwrap();
    at(&db.client, "2027-01-02T09:00").await;
    let id = uploaded(
        &db.url,
        &[
            dep(x, "1.00", "2027-01-02"),
            dep(y, "1.00", "2027-01-02"),
            dep(x, "2.00", "2027-01-02"),
        ],
    )
    .await;
    drain(
        &db.url,
        &decider_with(
            broken_v2(),
            PassSettings {
                visibility_secs: 2,
                ..PassSettings::default()
            },
        ),
        id,
        &db.client,
    )
    .await;
    let r = results(&db.client, id).await;
    assert_eq!(
        status_of(&r, 1),
        ("failed".into(), json!({"reason": "account_under_repair"}))
    );
    assert_eq!(status_of(&r, 2).0, "accepted");
    assert_eq!(
        status_of(&r, 3),
        ("failed".into(), json!({"reason": "earlier_line_failed"}))
    );
    let failed: (i64, String) = {
        let row = db.client.query_one(
            "SELECT line, reason FROM batch_failed_accounts WHERE batch_id = $1 AND account_id = $2",
            &[&id, &x]).await.unwrap();
        (row.get(0), row.get(1))
    };
    assert_eq!(failed, (1, "account_under_repair".to_string()));
}

#[tokio::test]
async fn an_engine_error_fails_the_line_and_takes_its_later_lines() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let (x, y) = (
        open_account(&mut db.client, 1).await,
        open_account(&mut db.client, 1).await,
    );
    db.client
        .execute(
            "UPDATE account SET engine_state = '{\"broken\": true}' WHERE id = $1",
            &[&x],
        )
        .await
        .unwrap();
    let id = uploaded(
        &db.url,
        &[
            dep(x, "1.00", "2027-01-01"),
            dep(y, "1.00", "2027-01-01"),
            dep(x, "1.00", "2027-01-01"),
        ],
    )
    .await;
    drain(&db.url, &decider(10), id, &db.client).await;
    let r = results(&db.client, id).await;
    assert_eq!(
        status_of(&r, 1),
        ("failed".into(), json!({"reason": "engine"}))
    );
    assert_eq!(status_of(&r, 2).0, "accepted");
    assert_eq!(
        status_of(&r, 3),
        ("failed".into(), json!({"reason": "earlier_line_failed"}))
    );
}

#[tokio::test]
async fn a_100_ms_online_hold_retries_then_succeeds_before_the_accounts_later_lines() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let (a, b) = same_partition(&mut db.client).await;
    let id = uploaded(
        &db.url,
        &[
            dep(a, "1.00", "2027-01-01"),
            dep(b, "1.00", "2027-01-01"),
            dep(a, "2.00", "2027-01-01"),
        ],
    )
    .await;
    // the connection first, so the 100 ms hold is still on when the pass reaches line 1
    let mut c = conn(&db.url, "batch-worker-hold").await;
    let held = hold_account(&db.url, a, Duration::from_millis(100)).await;
    let stats = Stats::default();
    let e = run_once(&mut c, &decider(10), &Leased::default(), &stats).await;
    held.await.unwrap();
    assert!(matches!(e.end, PassEnd::Done { decided: 3 }), "{:?}", e.end);
    assert!(stats.lock_retries.load(Ordering::SeqCst) >= 1);
    let r = results(&db.client, id).await;
    let v = |l| status_of(&r, l).1["version"].as_i64().unwrap();
    assert!(r.iter().all(|(_, s, _)| s.as_deref() == Some("accepted")));
    assert!(v(1) < v(3), "line 1 before line 3");
}

#[tokio::test]
async fn a_5_s_hold_fails_the_line_with_lock_contention() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let (a, b) = same_partition(&mut db.client).await;
    let id = uploaded(
        &db.url,
        &[
            dep(a, "1.00", "2027-01-01"),
            dep(b, "1.00", "2027-01-01"),
            dep(a, "2.00", "2027-01-01"),
        ],
    )
    .await;
    let held = hold_account(&db.url, a, Duration::from_secs(5)).await;
    let t0 = Instant::now();
    let mut c = conn(&db.url, "batch-worker-hold").await;
    let e = once(&mut c, &decider(10)).await;
    assert!(matches!(e.end, PassEnd::Done { .. }), "{:?}", e.end);
    assert!(
        t0.elapsed() >= Duration::from_secs(2),
        "the lone try waited its 2 s"
    );
    held.await.unwrap();
    let r = results(&db.client, id).await;
    assert_eq!(
        status_of(&r, 1),
        ("failed".into(), json!({"reason": "lock_contention"}))
    );
    assert_eq!(status_of(&r, 2).0, "accepted");
    assert_eq!(
        status_of(&r, 3),
        ("failed".into(), json!({"reason": "earlier_line_failed"}))
    );
}

#[tokio::test]
async fn five_rollbacks_and_fifty_commands_never_exceed_fifty_live_subtransactions() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let mut accounts = Vec::new();
    for _ in 0..55 {
        accounts.push(open_account(&mut db.client, 1).await);
    }
    // every account in one partition, so one group of 50 holds them
    let p = partition(accounts[0]);
    let mut same: Vec<i64> = accounts
        .iter()
        .copied()
        .filter(|a| partition(*a) == p)
        .collect();
    while same.len() < 55 {
        let a = open_account(&mut db.client, 1).await;
        if partition(a) == p {
            same.push(a);
        }
    }
    let lines: Vec<String> = same
        .iter()
        .take(55)
        .map(|a| dep(*a, "1.00", "2027-01-01"))
        .collect();
    let id = uploaded(&db.url, &lines).await;
    let mut holds = Vec::new();
    for a in same.iter().take(5) {
        holds.push(hold_account(&db.url, *a, Duration::from_millis(300)).await);
    }
    let paused = faults::pause_at(id, "group.before_commit");
    let d = decider(50);
    let pass = tokio::spawn({
        let url = db.url.clone();
        async move {
            let mut c = conn(&url, "batch-worker-subx").await;
            once(&mut c, &d).await
        }
    });
    paused.reached(1).await;
    let pid = backend_pid(&db.client, "batch-worker-subx-1").await;
    let row = db
        .client
        .query_one(
            "SELECT s.subxact_count, s.subxact_overflowed
           FROM pg_stat_get_backend_idset() AS b(id), LATERAL pg_stat_get_backend_subxact(b.id) AS s
          WHERE pg_stat_get_backend_pid(b.id) = $1",
            &[&pid],
        )
        .await
        .unwrap();
    let (count, overflowed): (i32, bool) = (row.get(0), row.get(1));
    assert!(count <= 50, "{count} live subtransactions");
    assert!(!overflowed);
    paused.release();
    for h in holds {
        h.await.unwrap();
    }
    pass.await.unwrap();
    drain(&db.url, &decider(50), id, &db.client).await;
    assert!(
        results(&db.client, id)
            .await
            .iter()
            .all(|(_, s, _)| s.as_deref() == Some("accepted"))
    );
}

#[tokio::test]
async fn two_workers_given_one_partitions_message_one_decides_the_other_hides() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let id = uploaded(&db.url, &[dep(a, "1.00", "2027-01-01")]).await;
    let paused = faults::pause_at(id, "group.after_read");
    let d = decider(10);
    let first = tokio::spawn({
        let (url, d) = (db.url.clone(), d.clone());
        async move {
            let mut c = conn(&url, "batch-worker-a").await;
            once(&mut c, &d).await
        }
    });
    paused.reached(1).await;
    visible(&db.client).await; // as if the visibility timeout ran out mid-pass
    let mut b = conn(&db.url, "batch-worker-b").await;
    let e = once(&mut b, &d).await;
    assert_eq!(e.end, PassEnd::Hidden);
    let hidden: bool = db
        .client
        .query_one(
            "SELECT vt > clock_timestamp() + interval '25 seconds' FROM pgmq.q_batch",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(hidden, "hidden for 30 s");
    paused.release();
    assert!(matches!(
        first.await.unwrap().end,
        PassEnd::Done { decided: 1 }
    ));
    assert!(finished(&db.client, id).await);
}

#[tokio::test]
async fn after_a_global_error_on_a_live_connection_no_advisory_lock_is_held() {
    // C1 (review 5): a pass that ends on a global error, its connection alive, holds no lease
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let id = uploaded(&db.url, &[dep(a, "1.00", "2027-01-01")]).await;
    db.client
        .execute("UPDATE platform_clock SET instant = NULL", &[])
        .await
        .unwrap();
    let mut c = conn(&db.url, "batch-worker-global").await;
    let e = once(&mut c, &decider(10)).await;
    assert!(
        matches!(e.end, PassEnd::Global { decided: 0, .. }),
        "{:?}",
        e.end
    );
    assert!(e.connection_ok && !c.client.is_closed());
    let pid = backend_pid(&db.client, "batch-worker-global-1").await;
    assert_eq!(advisory_locks(&db.client, pid).await, 0);
    let in_tx: Option<String> = db
        .client
        .query_one("SELECT state FROM pg_stat_activity WHERE pid = $1", &[&pid])
        .await
        .unwrap()
        .get(0);
    assert_eq!(in_tx.as_deref(), Some("idle"));
    let other = ledger::db::connect(&db.url).await.unwrap();
    let got: bool = other
        .query_one(LEASE_SQL, &[&i32::from(partition(a))])
        .await
        .unwrap()
        .get(0);
    assert!(got, "another worker can take the partition");
    assert_eq!(results(&db.client, id).await[0].1, None, "nothing decided");
}

#[tokio::test]
async fn after_a_done_pass_on_a_live_connection_no_advisory_lock_is_held() {
    // C1 (review 5), the `Done` end: a worker keeps its connection after `Done`, so a lease it
    // kept would make every other worker hide the partition's next message
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let id = uploaded(&db.url, &[dep(a, "1.00", "2027-01-01")]).await;
    let mut c = conn(&db.url, "batch-worker-done").await;
    let e = once(&mut c, &decider(10)).await;
    assert!(matches!(e.end, PassEnd::Done { decided: 1 }), "{:?}", e.end);
    assert!(e.connection_ok && !c.client.is_closed());
    assert!(finished(&db.client, id).await);
    let pid = backend_pid(&db.client, "batch-worker-done-1").await;
    assert_eq!(advisory_locks(&db.client, pid).await, 0);
    let other = ledger::db::connect(&db.url).await.unwrap();
    let got: bool = other
        .query_one(LEASE_SQL, &[&i32::from(partition(a))])
        .await
        .unwrap()
        .get(0);
    assert!(got, "another worker can take the partition");
}

#[tokio::test]
async fn a_result_write_that_finds_the_line_decided_changes_nothing_and_ends_the_pass() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let id = uploaded(
        &db.url,
        &[dep(a, "1.00", "2027-01-01"), dep(a, "2.00", "2027-01-01")],
    )
    .await;
    let paused = faults::pause_at(id, "group.after_read");
    let pass = tokio::spawn({
        let url = db.url.clone();
        async move {
            let mut c = conn(&url, "batch-worker-guard").await;
            once(&mut c, &decider(10)).await
        }
    });
    paused.reached(1).await;
    db.client.execute(
        "UPDATE batch_line SET status = 'accepted', result = '{}' WHERE batch_id = $1 AND line = 2", &[&id])
        .await.unwrap();
    let before = snapshot(&db.client).await;
    paused.release();
    let e = pass.await.unwrap();
    assert!(
        matches!(e.end, PassEnd::Guard { line: 2, .. }),
        "{:?}",
        e.end
    );
    assert_eq!(snapshot(&db.client).await, before);
}

#[tokio::test]
async fn two_partitions_finishing_at_once_leave_the_batch_finished() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let mut b = open_account(&mut db.client, 1).await;
    while partition(b) == partition(a) {
        b = open_account(&mut db.client, 1).await;
    }
    let id = uploaded(
        &db.url,
        &[dep(a, "1.00", "2027-01-01"), dep(b, "1.00", "2027-01-01")],
    )
    .await;
    let paused = faults::pause_at(id, "finish.begin");
    let d = decider(10);
    let mut passes = Vec::new();
    for name in ["batch-worker-p", "batch-worker-q"] {
        let (url, d) = (db.url.clone(), d.clone());
        passes.push(tokio::spawn(async move {
            let mut c = conn(&url, name).await;
            once(&mut c, &d).await
        }));
    }
    paused.reached(2).await;
    paused.release();
    for p in passes {
        assert!(matches!(p.await.unwrap().end, PassEnd::Done { decided: 1 }));
    }
    let r = db.client.query_one(
        "SELECT state, open_partitions, finished_at IS NOT NULL FROM batches WHERE batch_id = $1", &[&id]).await.unwrap();
    assert_eq!(
        (
            r.get::<_, String>(0),
            r.get::<_, i32>(1),
            r.get::<_, bool>(2)
        ),
        ("finished".into(), 0, true)
    );
    let left: i64 = db
        .client
        .query_one("SELECT count(*) FROM pgmq.q_batch", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(left, 0);
}

#[tokio::test]
async fn a_partition_with_5_failed_passes_is_parked_whole_and_resume_sends_it_back() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let id = uploaded(
        &db.url,
        &[dep(a, "1.00", "2027-01-01"), dep(a, "2.00", "2027-01-01")],
    )
    .await;
    let p = partition(a);
    db.client
        .execute(
            "UPDATE batch_partition SET failed_passes = 5 WHERE batch_id = $1",
            &[&id],
        )
        .await
        .unwrap();
    let mut c = conn(&db.url, "batch-worker-park").await;
    let d = decider(10);
    // step 3: parked under the lease, no line failed or decided
    let e = once(&mut c, &d).await;
    assert_eq!(e.end, PassEnd::Parked);
    assert!(e.connection_ok);
    assert_eq!(partition_states(&db.client, id).await, ["parked"]);
    assert!(
        results(&db.client, id)
            .await
            .iter()
            .all(|(_, s, _)| s.is_none())
    );
    assert_eq!(
        parked(&db.client).await,
        vec![(
            json!({"batch_id": id, "partition": p}),
            Some(format!("batch:{p}"))
        )]
    );
    let forever: bool = db
        .client
        .query_one("SELECT vt = 'infinity' FROM pgmq.q_batch", &[])
        .await
        .unwrap()
        .get(0);
    assert!(
        forever,
        "the message is hidden for good; its FIFO group waits"
    );
    // the parked message is never read again
    assert_eq!(once(&mut c, &d).await.end, PassEnd::Empty);
    let mut op = ledger::db::connect(&db.url).await.unwrap();
    assert_eq!(
        park::resume(&mut op, id, (p + 1) % 64).await.unwrap(),
        Resume::NotFound
    );
    assert_eq!(park::resume(&mut op, id, p).await.unwrap(), Resume::Resumed);
    assert_eq!(
        park::resume(&mut op, id, p).await.unwrap(),
        Resume::NotParked
    );
    assert_eq!(
        (
            partition_states(&db.client, id).await,
            failed_passes(&db.client, id).await
        ),
        (vec!["open".to_string()], vec![0])
    );
    assert!(parked(&db.client).await.is_empty());
    let e = once(&mut c, &d).await;
    assert!(matches!(e.end, PassEnd::Done { decided: 2 }), "{:?}", e.end);
    assert!(finished(&db.client, id).await);
}

#[tokio::test]
async fn a_partition_marked_parked_whose_message_is_still_visible_is_parked_again() {
    // a park that set the state, then lost its connection before its TSQ put: the next reader
    // parks it again, so `parked` always ends with the message in the TSQ
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let id = uploaded(&db.url, &[dep(a, "1.00", "2027-01-01")]).await;
    db.client
        .execute(
            "UPDATE batch_partition SET state = 'parked' WHERE batch_id = $1",
            &[&id],
        )
        .await
        .unwrap();
    let mut c = conn(&db.url, "batch-worker-repark").await;
    assert_eq!(once(&mut c, &decider(10)).await.end, PassEnd::Parked);
    assert_eq!(parked(&db.client).await.len(), 1);
    assert_eq!(results(&db.client, id).await[0].1, None);
}

#[tokio::test]
async fn a_pass_that_decides_a_line_resets_failed_passes() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let id = uploaded(&db.url, &[dep(a, "1.00", "2027-01-01")]).await;
    db.client
        .execute(
            "UPDATE batch_partition SET failed_passes = 4 WHERE batch_id = $1",
            &[&id],
        )
        .await
        .unwrap();
    let mut c = conn(&db.url, "batch-worker-reset").await;
    assert!(matches!(
        once(&mut c, &decider(10)).await.end,
        PassEnd::Done { decided: 1 }
    ));
    assert_eq!(failed_passes(&db.client, id).await, vec![0]);
}

#[tokio::test]
async fn a_line_valid_at_upload_is_still_valid_4_days_later_after_open_day_has_rolled() {
    let mut db = support::start().await;
    at(&db.client, "2026-12-27T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    at(&db.client, "2027-01-01T10:00").await;
    // 4 days before the upload's day: inside the 5-day window at upload
    let id = uploaded(&db.url, &[dep(a, "1.00", "2026-12-28")]).await;
    at(&db.client, "2027-01-05T10:00").await;
    // the account's open day rolls to 5 January first
    let roll = Posting {
        txn_id: Uuid::now_v7(),
        account_id: a,
        kind: Kind::Deposit,
        amount: dec!(1.00),
        value_date: d(2027, 1, 5),
        accepted_on: None,
    };
    ledger::commands::post_with(
        &mut db.client,
        &Prepared::off(),
        &v2(),
        SIM,
        &roll,
        Stamps::NONE,
    )
    .await
    .unwrap();
    drain(&db.url, &decider(10), id, &db.client).await;
    let (s, v) = status_of(&results(&db.client, id).await, 1);
    assert_eq!(s, "accepted", "{v}");
    assert_eq!(v["booking_date"], "2027-01-05");
    // the outbox stamp accepted_at is the upload instant
    let stamp: Option<String> = db.client.query_one(
        "SELECT accepted_at::text FROM test.outbox WHERE payload::jsonb->>'txn_id' = (SELECT txn_id::text FROM batch_line WHERE batch_id = $1)
           AND payload::jsonb->>'event_type' = 'deposited'",
        &[&id]).await.unwrap().get(0);
    assert!(stamp.unwrap().starts_with("2027-01-01 15:00:00"));
}

#[tokio::test]
async fn a_line_value_dated_after_the_upload_date_in_its_zone_is_rejected() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    at(&db.client, "2027-01-01T10:00").await;
    let id = uploaded(&db.url, &[dep(a, "1.00", "2027-01-02")]).await;
    at(&db.client, "2027-01-03T10:00").await;
    drain(&db.url, &decider(10), id, &db.client).await;
    let (s, v) = status_of(&results(&db.client, id).await, 1);
    assert_eq!(s, "rejected");
    assert_eq!(v["reason"], "invalid_value_date");
}

#[tokio::test]
async fn a_tokyo_line_value_dated_tokyos_today_uploaded_during_torontos_previous_day_is_accepted() {
    let mut db = support::start().await;
    tokyo(&db.client).await;
    at(&db.client, "2026-12-30T10:00").await;
    let t = open_account(&mut db.client, TOKYO).await;
    // 11:00 in Toronto on 1 January is 01:00 on 2 January in Tokyo
    at(&db.client, "2027-01-01T11:00").await;
    let id = uploaded(&db.url, &[dep(t, "1.00", "2027-01-02")]).await;
    drain(&db.url, &decider(10), id, &db.client).await;
    assert_eq!(status_of(&results(&db.client, id).await, 1).0, "accepted");
}

#[tokio::test]
async fn a_line_already_posted_online_gets_its_stored_outcome_and_a_different_body_txn_id_conflict()
{
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let online = Posting {
        txn_id: Uuid::now_v7(),
        account_id: a,
        kind: Kind::Deposit,
        amount: dec!(10.00),
        value_date: d(2027, 1, 1),
        accepted_on: None,
    };
    let stored = ledger::commands::post_with(
        &mut db.client,
        &Prepared::off(),
        &v2(),
        SIM,
        &online,
        Stamps::NONE,
    )
    .await
    .unwrap();
    let id = uploaded(
        &db.url,
        &[line(online.txn_id, a, "deposit", "10.0", "2027-01-01")],
    )
    .await;
    let other = uploaded(
        &db.url,
        &[line(online.txn_id, a, "deposit", "11.00", "2027-01-01")],
    )
    .await;
    let d = decider(10);
    drain(&db.url, &d, id, &db.client).await;
    drain(&db.url, &d, other, &db.client).await;
    let (s, v) = status_of(&results(&db.client, id).await, 1);
    assert_eq!(s, "accepted");
    let ledger::commands::Outcome::Accepted { version, .. } = stored else {
        panic!()
    };
    assert_eq!(v["version"], version);
    assert_eq!(
        status_of(&results(&db.client, other).await, 1).0,
        "txn_id_conflict"
    );
}
