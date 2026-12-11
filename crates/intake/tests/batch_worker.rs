//! The worker loop under faults (batch intake spec, "The batch worker", "Failed passes and
//! outages", "Testing: Leases and crashes"). The mandatory tests of the plan: C1 (both halves;
//! the live-connection half is in `batch_pass.rs`), M1, M2, M3, M4, and the park-and-resume test.
mod support;

use intake::batch::park::{self, Resume};
use intake::batch::pass::PassSettings;
use intake::batch::worker::Session;
use ledger::faults;
use metrics::set_default_local_recorder;
use std::sync::atomic::Ordering;
use std::time::Duration;
use support::batch::*;
use support::{at, v2};
use uuid::Uuid;

fn dep(account: i64) -> String {
    line(Uuid::now_v7(), account, "deposit", "1.00", "2027-01-01")
}

async fn txn_of(c: &tokio_postgres::Client, id: Uuid, line: i64) -> Uuid {
    c.query_one(
        "SELECT txn_id FROM batch_line WHERE batch_id = $1 AND line = $2",
        &[&id, &line],
    )
    .await
    .unwrap()
    .get(0)
}

async fn all_accepted(c: &tokio_postgres::Client, id: Uuid) {
    for (l, s, _) in results(c, id).await {
        assert_eq!(s.as_deref(), Some("accepted"), "line {l}");
    }
}

async fn none_decided(c: &tokio_postgres::Client, id: Uuid) {
    for (l, s, _) in results(c, id).await {
        assert_eq!(s, None, "line {l}");
    }
}

fn slow_reads(visibility_secs: i32) -> std::sync::Arc<intake::batch::pass::Decider> {
    decider_with(
        v2(),
        PassSettings {
            visibility_secs,
            ..PassSettings::default()
        },
    )
}

/// Reads every `visibility_secs`, parking after `max_failed_passes`.
fn parking_after(
    max_failed_passes: i32,
    visibility_secs: i32,
) -> std::sync::Arc<intake::batch::pass::Decider> {
    decider_with(
        v2(),
        PassSettings {
            visibility_secs,
            max_failed_passes,
            ..PassSettings::default()
        },
    )
}

#[tokio::test]
async fn c1_a_worker_whose_connection_is_killed_mid_group_starts_again_from_step_one() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let id = uploaded(&db.url, &(0..30).map(|_| dep(a)).collect::<Vec<_>>()).await;
    let paused = faults::pause_at(id, "group.after_line");
    let w = Workers::start(&db.url, slow_reads(1), quick(), Session::default(), 2);
    paused.reached(1).await;
    // the worker inside the group: kill its connection, then let it run into the dead socket
    let killed = db
        .client
        .query_one(
            "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
          WHERE application_name LIKE 'batch-worker-test-%' AND xact_start IS NOT NULL",
            &[],
        )
        .await
        .unwrap()
        .get::<_, i64>(0);
    assert_eq!(killed, 1);
    paused.release();
    until(Duration::from_secs(30), "the batch finished", || {
        finished(&db.client, id)
    })
    .await;
    assert!(w.sum(|s| &s.global_restarts) >= 1);
    all_accepted(&db.client, id).await;
    decided_once(&db.client, id).await;
    // the failed pass was counted, and the next pass's decided lines reset the count
    assert_eq!(failed_passes(&db.client, id).await, vec![0]);
    w.stop().await;
}

#[tokio::test]
async fn m1_a_panic_between_two_statements_of_post_in_leaves_no_partial_posting() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    // b in a's partition: one message, so no other pass changes the snapshot first
    let mut b = open_account(&mut db.client, 1).await;
    while intake::batch::partition(b) != intake::batch::partition(a) {
        b = open_account(&mut db.client, 1).await;
    }
    let id = uploaded(&db.url, &[dep(a), dep(a), dep(b), dep(a)]).await;
    let x = txn_of(&db.client, id, 2).await;
    faults::panic_at(x, "post_in.after_update_account", 1);
    let before = snapshot(&db.client).await;
    // the pass that will panic: its backend, recorded at the group's read, before line 1
    let read = faults::pause_at(id, "group.after_read");
    // a long visibility timeout: nothing re-reads the message until the test says so
    let w = Workers::start(&db.url, slow_reads(600), quick(), Session::default(), 1);
    read.reached(1).await;
    let panicked_pid = backend_pid(&db.client, "batch-worker-test-1").await;
    read.release();
    until(
        Duration::from_secs(20),
        "one failed pass counted",
        || async { failed_passes(&db.client, id).await == vec![1] },
    )
    .await;
    assert_eq!(w.sum(|s| &s.panic_restarts), 1);
    // the panicked pass's connection is dropped, not reused (Transaction::drop would roll the
    // partial post_in back on a reused connection too, so the snapshot alone cannot tell)
    until(
        Duration::from_secs(2),
        "the panicked pass's connection gone",
        || async { !alive(&db.client, panicked_pid).await },
    )
    .await;
    // line 1 was decided inside the lost group: nothing of it, or of line 2, is left
    assert_eq!(snapshot(&db.client).await, before);
    // the next pass runs on a new backend
    let next = faults::pause_at(id, "group.after_read");
    visible(&db.client).await;
    next.reached(1).await;
    let next_pid = backend_pid(&db.client, "batch-worker-test-1").await;
    assert_ne!(
        next_pid, panicked_pid,
        "the next pass runs on a new connection"
    );
    next.release();
    until(Duration::from_secs(20), "the batch finished", || {
        finished(&db.client, id)
    })
    .await;
    all_accepted(&db.client, id).await;
    decided_once(&db.client, id).await;
    assert_eq!(failed_passes(&db.client, id).await, vec![0]);
    w.stop().await;
}

#[tokio::test]
async fn m2_a_panic_outside_a_line_leaves_state_consistent_and_counts_one_failed_pass() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let id = uploaded(&db.url, &[dep(a), dep(a), dep(a)]).await;
    faults::panic_at(id, "group.before_commit", 1);
    let before = snapshot(&db.client).await;
    let w = Workers::start(&db.url, slow_reads(600), quick(), Session::default(), 1);
    until(Duration::from_secs(20), "the panic, counted", || async {
        w.sum(|s| &s.panic_restarts) == 1 && failed_passes(&db.client, id).await == vec![1]
    })
    .await;
    // the group was lost whole: its three lines, their postings and the reset with them
    assert_eq!(snapshot(&db.client).await, before);
    none_decided(&db.client, id).await;
    assert_eq!(partition_states(&db.client, id).await, ["open"]);
    visible(&db.client).await;
    until(Duration::from_secs(20), "the batch finished", || {
        finished(&db.client, id)
    })
    .await;
    all_accepted(&db.client, id).await;
    decided_once(&db.client, id).await;
    assert_eq!(failed_passes(&db.client, id).await, vec![0]);
    w.stop().await;
}

#[tokio::test]
async fn five_failed_passes_park_the_partition_nothing_is_failed_and_resume_finishes_the_batch() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let id = uploaded(&db.url, &[dep(a), dep(a), dep(a)]).await;
    let p = intake::batch::partition(a);
    let x = txn_of(&db.client, id, 2).await;
    // the default limit, BATCH_MAX_FAILED_PASSES 5: five passes panic on line 2
    faults::panic_at(x, "post_in.after_lock_account", 5);
    let w = Workers::start(&db.url, slow_reads(1), quick(), Session::default(), 1);
    until(Duration::from_secs(60), "the partition parked", || async {
        partition_states(&db.client, id).await == ["parked"]
    })
    .await;
    assert_eq!(w.sum(|s| &s.panic_restarts), 5);
    assert_eq!(failed_passes(&db.client, id).await, vec![5]);
    // consistent and waiting: nothing failed or decided, the batch still queued, the message
    // in the TSQ on its FIFO group
    none_decided(&db.client, id).await;
    let state: String = db
        .client
        .query_one("SELECT state FROM batches WHERE batch_id = $1", &[&id])
        .await
        .unwrap()
        .get(0);
    assert_eq!(state, "queued");
    assert_eq!(
        parked(&db.client).await,
        vec![(
            serde_json::json!({"batch_id": id, "partition": p}),
            Some(format!("batch:{p}"))
        )]
    );
    // parked stays parked: no pass runs on it
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(w.sum(|s| &s.panic_restarts), 5);
    assert_eq!(partition_states(&db.client, id).await, ["parked"]);
    // the operator resumes it: the same worker finishes the batch
    let mut op = ledger::db::connect(&db.url).await.unwrap();
    assert_eq!(park::resume(&mut op, id, p).await.unwrap(), Resume::Resumed);
    until(Duration::from_secs(20), "the batch finished", || {
        finished(&db.client, id)
    })
    .await;
    all_accepted(&db.client, id).await;
    decided_once(&db.client, id).await;
    assert_eq!(failed_passes(&db.client, id).await, vec![0]);
    assert!(parked(&db.client).await.is_empty());
    let resolution: String = db
        .client
        .query_one(
            "SELECT resolution FROM reliable.tsq WHERE queue = 'batch'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(resolution, "retried");
    w.stop().await;
}

#[tokio::test]
async fn m3_the_pool_resumes_after_a_back_off_longer_than_idle_session_timeout() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let id = uploaded(&db.url, &[dep(a), dep(a)]).await;
    db.client
        .execute("UPDATE platform_clock SET instant = NULL", &[])
        .await
        .unwrap();
    // idle_session_timeout (3 s) is shorter than the back-off (8 s), so a held connection would
    // be dead when the back-off ends; and far longer than the 500 ms check below, so only the
    // worker's own drop can end its session in time
    let session = Session {
        idle_session: Duration::from_secs(3),
        ..Session::default()
    };
    let settings = intake::batch::worker::WorkerSettings {
        backoff: Duration::from_secs(8),
        ..quick()
    };
    // one worker; its backend recorded at the group's read, before the global error
    let read = faults::pause_at(id, "group.after_read");
    let w = Workers::start(&db.url, slow_reads(1), settings, session, 1);
    read.reached(1).await;
    let pid = backend_pid(&db.client, "batch-worker-test-1").await;
    read.release();
    until(
        Duration::from_secs(5),
        "the first global restart",
        || async { w.sum(|s| &s.global_restarts) == 1 },
    )
    .await;
    // within 1.5 s of the restart, well before the 3 s idle_session_timeout could end a held
    // session: the pass's backend is gone, the failed pass is counted on its own short-lived
    // connection, and no worker connection is open
    until(
        Duration::from_millis(1500),
        "no worker connection during the back-off",
        || async {
            !alive(&db.client, pid).await
                && worker_connections(&db.client).await == 0
                && failed_passes(&db.client, id).await == vec![1]
        },
    )
    .await;
    // the clock is back long before the back-off ends: the next pass succeeds
    at(&db.client, "2027-01-01T09:30").await;
    until(Duration::from_secs(30), "the batch finished", || {
        finished(&db.client, id)
    })
    .await;
    all_accepted(&db.client, id).await;
    assert_eq!(failed_passes(&db.client, id).await, vec![0]);
    assert_eq!(w.sum(|s| &s.global_restarts), 1);
    w.stop().await;
}

#[tokio::test(flavor = "current_thread")]
async fn m4_a_backend_crash_counts_one_failed_pass_and_the_partition_parks_at_the_limit() {
    let (recorder, handle) = telemetry::recorder(&[]);
    let _guard = set_default_local_recorder(&recorder);
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let id = uploaded(&db.url, &[dep(a), dep(a), dep(a)]).await;
    let p = intake::batch::partition(a);
    let x = txn_of(&db.client, id, 2).await;
    // a small limit keeps the test short: two crashes park the partition
    let w = Workers::start(&db.url, parking_after(2, 1), quick(), Session::default(), 1);
    for crash in 1..=2 {
        // line 2 holds its account's lock; its backend is killed, as a stand-in for a crash
        let paused = faults::pause_at(x, "post_in.after_lock_account");
        paused.reached(1).await;
        assert_eq!(kill(&db.client, "batch-worker-test-%").await, 1);
        paused.release();
        until(
            Duration::from_secs(10),
            &format!("crash {crash} counted"),
            || async { failed_passes(&db.client, id).await == vec![crash] },
        )
        .await;
    }
    until(Duration::from_secs(10), "the partition parked", || async {
        partition_states(&db.client, id).await == ["parked"]
    })
    .await;
    let text = handle.render();
    let global: f64 = text
        .lines()
        .find_map(|l| {
            l.strip_prefix("hptp_batch_pass_restarts_total{cause=\"global\"} ")
                .and_then(|v| v.parse().ok())
        })
        .unwrap_or(0.0);
    assert!(global >= 2.0, "{text}");
    assert!(!text.contains("cause=\"panic\""), "{text}");
    none_decided(&db.client, id).await;
    assert_eq!(parked(&db.client).await.len(), 1);
    let mut op = ledger::db::connect(&db.url).await.unwrap();
    assert_eq!(park::resume(&mut op, id, p).await.unwrap(), Resume::Resumed);
    until(Duration::from_secs(20), "the batch finished", || {
        finished(&db.client, id)
    })
    .await;
    all_accepted(&db.client, id).await;
    decided_once(&db.client, id).await;
    w.stop().await;
}

#[tokio::test]
async fn an_outage_mid_pass_fails_no_line_and_the_pass_resumes() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let id = uploaded(&db.url, &(0..20).map(|_| dep(a)).collect::<Vec<_>>()).await;
    // 53100 (disk full) on every result write, then a refused database, then both gone
    db.client.batch_execute(
        "CREATE FUNCTION test.full() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'disk full' USING ERRCODE = '53100'; END $$;
         CREATE TRIGGER lines_full BEFORE UPDATE ON batch_line FOR EACH ROW EXECUTE FUNCTION test.full();",
    ).await.unwrap();
    // a high limit: this test is about the outage, not the park (the test above)
    let w = Workers::start(
        &db.url,
        parking_after(1000, 1),
        quick(),
        Session::default(),
        2,
    );
    until(Duration::from_secs(10), "global restarts", || async {
        w.sum(|s| &s.global_restarts) >= 2
    })
    .await;
    // the failed passes are counted while the database answers
    assert!(failed_passes(&db.client, id).await[0] >= 1);
    w.refuse.store(true, Ordering::SeqCst);
    kill(&db.client, "batch-worker-test-%").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    db.client
        .batch_execute("DROP TRIGGER lines_full ON batch_line")
        .await
        .unwrap();
    w.refuse.store(false, Ordering::SeqCst);
    until(Duration::from_secs(30), "the batch finished", || {
        finished(&db.client, id)
    })
    .await;
    all_accepted(&db.client, id).await;
    assert_eq!(failed_passes(&db.client, id).await, vec![0]);
    w.stop().await;
}

/// How many reads of the batch queue the `test.reads` trigger saw.
async fn queue_reads(c: &tokio_postgres::Client) -> i64 {
    c.query_one(
        "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM test.reads",
        &[],
    )
    .await
    .unwrap()
    .get(0)
}

#[tokio::test]
async fn an_outage_on_the_queue_backs_off_the_read_and_counts_it() {
    // a read that fails on a live connection is global: backed off and counted in
    // `pass_restarts`. Only a lost connection reconnects at once; reconnecting at once here
    // would loop connect, prepare, read, fail with no pause through the whole outage. No lease
    // was taken, so no partition's failed passes are counted
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let id = uploaded(&db.url, &[dep(a), dep(a)]).await;
    // 53100 on every read (pgmq's read is an UPDATE of vt and read_ct); a sequence counts the
    // reads, since nextval survives the read's rollback
    db.client.batch_execute(
        "CREATE SEQUENCE test.reads;
         CREATE FUNCTION test.queue_full() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM nextval('test.reads'); RAISE EXCEPTION 'disk full' USING ERRCODE = '53100'; END $$;
         CREATE TRIGGER queue_full BEFORE UPDATE ON pgmq.q_batch FOR EACH ROW EXECUTE FUNCTION test.queue_full();",
    ).await.unwrap();
    let settings = intake::batch::worker::WorkerSettings {
        backoff: Duration::from_secs(1),
        ..quick()
    };
    let w = Workers::start(&db.url, slow_reads(1), settings, Session::default(), 1);
    until(Duration::from_secs(10), "a global restart", || async {
        w.sum(|s| &s.global_restarts) >= 1
    })
    .await;
    let r0 = queue_reads(&db.client).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let reads = queue_reads(&db.client).await - r0;
    // one read per 1 s back-off; a reconnect-and-read loop makes hundreds in 3 s
    assert!(reads <= 4, "{reads} reads in 3 s");
    assert!(
        w.sum(|s| &s.global_restarts) >= 2,
        "each failed read is counted"
    );
    assert_eq!(failed_passes(&db.client, id).await, vec![0]);
    db.client
        .batch_execute("DROP TRIGGER queue_full ON pgmq.q_batch")
        .await
        .unwrap();
    until(Duration::from_secs(30), "the batch finished", || {
        finished(&db.client, id)
    })
    .await;
    all_accepted(&db.client, id).await;
    w.stop().await;
}

#[tokio::test]
async fn each_pass_takes_a_fresh_lease_record_so_a_failed_read_counts_no_failed_pass() {
    // a pass that ends abnormally counts one failed pass for the partition it leased. A pass
    // whose read fails leased nothing, so it counts none: a lease record kept from an earlier
    // pass (hoisted out of the loop) would count the earlier partition again on every failed read
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let id = uploaded(&db.url, &[dep(a), dep(a)]).await;
    // first 53100 on every result write: a global error under the partition's lease
    db.client.batch_execute(
        "CREATE SEQUENCE test.reads;
         CREATE FUNCTION test.full() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'disk full' USING ERRCODE = '53100'; END $$;
         CREATE FUNCTION test.queue_full() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM nextval('test.reads'); RAISE EXCEPTION 'disk full' USING ERRCODE = '53100'; END $$;
         CREATE TRIGGER lines_full BEFORE UPDATE ON batch_line FOR EACH ROW EXECUTE FUNCTION test.full();",
    ).await.unwrap();
    let settings = intake::batch::worker::WorkerSettings {
        backoff: Duration::from_secs(2),
        ..quick()
    };
    // a high limit: no park; the message is visible again 1 s after each read
    let w = Workers::start(
        &db.url,
        parking_after(1000, 1),
        settings,
        Session::default(),
        1,
    );
    until(
        Duration::from_secs(10),
        "one failed pass under the lease",
        || async {
            w.sum(|s| &s.global_restarts) == 1 && failed_passes(&db.client, id).await == vec![1]
        },
    )
    .await;
    // within the 2 s back-off: now the queue's read fails instead, before any lease
    db.client
        .batch_execute(
            "DROP TRIGGER lines_full ON batch_line;
             CREATE TRIGGER queue_full BEFORE UPDATE ON pgmq.q_batch FOR EACH ROW EXECUTE FUNCTION test.queue_full();",
        )
        .await
        .unwrap();
    until(Duration::from_secs(15), "two failed reads", || async {
        w.sum(|s| &s.global_restarts) >= 3
    })
    .await;
    assert!(queue_reads(&db.client).await >= 2);
    assert_eq!(failed_passes(&db.client, id).await, vec![1]);
    db.client
        .batch_execute("DROP TRIGGER queue_full ON pgmq.q_batch")
        .await
        .unwrap();
    until(Duration::from_secs(30), "the batch finished", || {
        finished(&db.client, id)
    })
    .await;
    all_accepted(&db.client, id).await;
    assert_eq!(failed_passes(&db.client, id).await, vec![0]);
    w.stop().await;
}

#[tokio::test]
async fn two_workers_decide_two_batches_on_one_partition_one_after_the_other() {
    // C1 (review 5), the `Done` end in the worker loop: workers keep their connection after
    // `Done`; one that kept the partition's lease too would make the other worker hide the
    // partition's next message for 30 s, past this test's 20 s limit
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let w = Workers::start(&db.url, slow_reads(1), quick(), Session::default(), 2);
    for round in 1..=2 {
        let id = uploaded(&db.url, &[dep(a), dep(a)]).await;
        until(
            Duration::from_secs(20),
            &format!("batch {round} finished"),
            || finished(&db.client, id),
        )
        .await;
        all_accepted(&db.client, id).await;
        // after the pass's end (`ROLLBACK`, then `pg_advisory_unlock_all()`), on live connections
        until(
            Duration::from_secs(2),
            "no worker holds an advisory lock",
            || async { worker_advisory_locks(&db.client).await == 0 },
        )
        .await;
    }
    w.stop().await;
}

#[tokio::test]
async fn two_workers_decide_a_shared_account_in_commit_order_while_the_first_batchs_message_is_hidden()
 {
    // FIFO grouping under concurrency: the first batch's pass panics, so its message is hidden
    // for 3 s and its partition's lease is free. Only the FIFO group keeps either worker from
    // reading the second batch's message meanwhile and deciding its withdrawal first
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
        put(
            &app,
            first,
            file(&[line(Uuid::now_v7(), a, "deposit", "70.00", "2027-01-01")])
        )
        .await
        .0,
        axum::http::StatusCode::ACCEPTED
    );
    tx.send(Ok(Bytes::from("\n"))).await.unwrap();
    drop(tx);
    assert_eq!(late.await.unwrap().0, axum::http::StatusCode::ACCEPTED);
    faults::panic_at(first, "group.before_commit", 1);
    let w = Workers::start(&db.url, slow_reads(3), quick(), Session::default(), 2);
    // 20 s, under the 30 s hide: a wrong FIFO group that lets a second worker read and hide the
    // second batch's message fails here by 10 s, not by a fraction of a second
    until(Duration::from_secs(20), "both batches finished", || async {
        finished(&db.client, first).await && finished(&db.client, second).await
    })
    .await;
    assert_eq!(w.sum(|s| &s.panic_restarts), 1);
    all_accepted(&db.client, first).await;
    all_accepted(&db.client, second).await;
    w.stop().await;
}

#[tokio::test]
async fn worker_sessions_carry_the_specs_timeouts_and_keepalives() {
    let db = support::start().await;
    let c = worker_connect(&db.url, Session::default(), Default::default())(1)
        .await
        .unwrap();
    for (name, want) in [
        ("statement_timeout", "20s"),
        ("idle_in_transaction_session_timeout", "20s"),
        ("idle_session_timeout", "1min"),
        ("tcp_keepalives_idle", "10"),
        ("tcp_keepalives_interval", "5"),
        ("tcp_keepalives_count", "3"),
        // the tcp_* settings show the socket's value, a bare number (tcp_user_timeout in ms)
        ("tcp_user_timeout", "30000"),
    ] {
        let got: String = c
            .query_one(&format!("SHOW {name}"), &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(got, want, "{name}");
    }
}

#[tokio::test]
async fn a_worker_silent_inside_a_group_loses_its_session_and_lease_to_the_server() {
    // the spec's "worker host cut off mid-group": the server ends the silent session; here the
    // silence is a pause and the bound is the test's 1 s idle-in-transaction timeout
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = open_account(&mut db.client, 1).await;
    let id = uploaded(&db.url, &[dep(a), dep(a)]).await;
    let paused = faults::pause_at(id, "group.after_line");
    let session = Session {
        idle_in_transaction: Duration::from_secs(1),
        ..Session::default()
    };
    let w = Workers::start(&db.url, slow_reads(1), quick(), session, 1);
    paused.reached(1).await;
    until(Duration::from_secs(5), "the session ended by the server", || async {
        let n: i64 = db.client.query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name LIKE 'batch-worker-test-%'", &[])
            .await.unwrap().get(0);
        n == 0
    }).await;
    let other = ledger::db::connect(&db.url).await.unwrap();
    let got: bool = other
        .query_one(
            intake::batch::pass::LEASE_SQL,
            &[&i32::from(intake::batch::partition(a))],
        )
        .await
        .unwrap()
        .get(0);
    assert!(got, "the lease went with the session");
    other
        .execute("SELECT pg_advisory_unlock_all()", &[])
        .await
        .unwrap();
    paused.release();
    until(Duration::from_secs(30), "the batch finished", || {
        finished(&db.client, id)
    })
    .await;
    all_accepted(&db.client, id).await;
    w.stop().await;
}
