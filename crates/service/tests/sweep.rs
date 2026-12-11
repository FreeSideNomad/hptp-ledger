mod support;

use intake::handler::LedgerHandler;
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use rust_decimal_macros::dec;
use service::sweep::{self, PAGE, Pass};
use std::sync::Arc;
use std::time::{Duration, Instant};
use support::concurrency::{chain, head};
use support::{SIM, at, broken_v2, d, events, eventually, running, v2};
use tokio_postgres::Client;
use transaction_rules::AccountTypeRuntime;
use uuid::Uuid;

async fn open_in(c: &mut Client, rt: &AccountTypeRuntime, transit_id: i32) -> i64 {
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id,
    };
    open::open_account(c, rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id
}

/// The row version of account `id`: unchanged when nothing wrote the row.
async fn row_version(c: &Client, id: i64) -> String {
    c.query_one("SELECT xmin::text FROM account WHERE id = $1", &[&id])
        .await
        .unwrap()
        .get(0)
}

async fn closed_days(c: &Client, id: i64) -> Vec<(String, bool)> {
    events(c, id)
        .await
        .iter()
        .filter(|e| e["event_type"] == "day_closed")
        .map(|e| {
            (
                e["day"].as_str().unwrap().to_string(),
                e["late"].as_bool().unwrap(),
            )
        })
        .collect()
}

fn pass_of(rolled: usize, announced: usize, busy: usize) -> Pass {
    Pass {
        rolled,
        announced,
        busy,
        errors: 0,
    }
}

/// 00:30 in Toronto is 21:30 the day before in Vancouver: only Toronto's account rolls.
#[tokio::test]
async fn each_transit_rolls_after_its_own_midnight() {
    let mut db = support::start().await;
    let rt = v2();
    db.client
        .execute(
            "INSERT INTO transit (id, time_zone) VALUES (2, 'America/Vancouver')",
            &[],
        )
        .await
        .unwrap();
    at(&db.client, "2027-01-01T09:00").await;
    let toronto = open_in(&mut db.client, &rt, 1).await;
    let vancouver = open_in(&mut db.client, &rt, 2).await;
    let untouched = row_version(&db.client, vancouver).await;
    at(&db.client, "2027-01-02T00:30").await;
    let p = sweep::pass(&mut db.client, &rt, SIM, PAGE, &running())
        .await
        .unwrap();
    assert_eq!(p, pass_of(1, 0, 0));
    // not due: not even locked or rewritten
    assert_eq!(row_version(&db.client, vancouver).await, untouched);
    assert_eq!(
        closed_days(&db.client, toronto).await,
        [("2027-01-01".into(), false)]
    );
    assert!(closed_days(&db.client, vancouver).await.is_empty());
    // nothing left to do until Vancouver's midnight
    assert_eq!(
        sweep::pass(&mut db.client, &rt, SIM, PAGE, &running())
            .await
            .unwrap(),
        Pass::default()
    );
    at(&db.client, "2027-01-02T03:30").await;
    assert_eq!(
        sweep::pass(&mut db.client, &rt, SIM, PAGE, &running())
            .await
            .unwrap(),
        pass_of(1, 0, 0)
    );
    assert_eq!(
        closed_days(&db.client, vancouver).await,
        [("2027-01-01".into(), false)]
    );
}

/// A failed day-end is announced once, retried every pass, and the other accounts roll; once
/// the product is fixed, a pass repairs it and books its day late.
#[tokio::test]
async fn a_failure_is_announced_once_and_repaired_by_a_later_pass() {
    let mut db = support::start().await;
    let broken = broken_v2();
    at(&db.client, "2027-01-01T09:00").await;
    let failing = open_in(&mut db.client, &broken, 1).await;
    let healthy = open_in(&mut db.client, &broken, 1).await;
    let deposit = Posting {
        txn_id: Uuid::now_v7(),
        account_id: failing,
        kind: Kind::Deposit,
        amount: dec!(950000.00),
        value_date: d(2027, 1, 1),
        accepted_on: None,
    };
    commands::post(&mut db.client, &broken, SIM, &deposit, Stamps::NONE)
        .await
        .unwrap();
    at(&db.client, "2027-01-02T01:00").await;
    assert_eq!(
        sweep::pass(&mut db.client, &broken, SIM, PAGE, &running())
            .await
            .unwrap(),
        pass_of(1, 1, 0)
    );
    assert_eq!(
        sweep::pass(&mut db.client, &broken, SIM, PAGE, &running())
            .await
            .unwrap(),
        Pass::default()
    );
    let announced = events(&db.client, failing)
        .await
        .iter()
        .filter(|e| e["event_type"] == "day_end_failed")
        .count();
    assert_eq!(announced, 1);
    assert_eq!(
        closed_days(&db.client, healthy).await,
        [("2027-01-01".into(), false)]
    );
    // the fix is deployed
    assert_eq!(
        sweep::pass(&mut db.client, &v2(), SIM, PAGE, &running())
            .await
            .unwrap(),
        pass_of(1, 0, 0)
    );
    assert_eq!(
        closed_days(&db.client, failing).await,
        [("2027-01-01".into(), true)]
    );
}

/// An account a command holds is skipped after the lock timeout and rolled by the next pass.
#[tokio::test]
async fn a_held_account_is_left_to_the_next_pass() {
    let mut db = support::start().await;
    let rt = v2();
    at(&db.client, "2027-01-01T09:00").await;
    let held = open_in(&mut db.client, &rt, 1).await;
    let free = open_in(&mut db.client, &rt, 1).await;
    at(&db.client, "2027-01-02T01:00").await;
    let mut holder = ledger::db::connect(&db.url).await.unwrap();
    let tx = holder.transaction().await.unwrap();
    tx.query("SELECT 1 FROM account WHERE id = $1 FOR UPDATE", &[&held])
        .await
        .unwrap();
    let mut sweeper = service::db::sweep(&db.url).await.unwrap();
    assert_eq!(
        sweep::pass(&mut sweeper, &rt, SIM, PAGE, &running())
            .await
            .unwrap(),
        pass_of(1, 0, 1)
    );
    assert_eq!(closed_days(&db.client, free).await.len(), 1);
    tx.rollback().await.unwrap();
    assert_eq!(
        sweep::pass(&mut sweeper, &rt, SIM, PAGE, &running())
            .await
            .unwrap(),
        pass_of(1, 0, 0)
    );
    assert_eq!(closed_days(&db.client, held).await.len(), 1);
}

#[tokio::test]
async fn a_pass_reads_page_after_page() {
    let mut db = support::start().await;
    let rt = v2();
    at(&db.client, "2027-01-01T09:00").await;
    for _ in 0..5 {
        open_in(&mut db.client, &rt, 1).await;
    }
    at(&db.client, "2027-01-02T01:00").await;
    assert_eq!(
        sweep::pass(&mut db.client, &rt, SIM, 2, &running())
            .await
            .unwrap(),
        pass_of(5, 0, 0)
    );
}

/// A stop during a long pass ends it before the next account, not after the whole pass.
#[tokio::test]
async fn a_stop_ends_the_sweep_within_one_account() {
    let mut db = support::start().await;
    let rt = v2();
    at(&db.client, "2027-01-01T09:00").await;
    for _ in 0..40 {
        open_in(&mut db.client, &rt, 1).await;
    }
    // two years dormant: each account rolls 731 days
    at(&db.client, "2029-01-01T01:00").await;
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let handler = Arc::new(LedgerHandler { rt, clock: SIM });
    let sweep = tokio::spawn(sweep::run(
        db.url.clone(),
        handler,
        Duration::from_secs(60),
        30,
        stopped,
    ));
    eventually(|| support::event(&db.client, "day_closed", |_| true)).await;
    let asked = Instant::now();
    stop.send(true).unwrap();
    sweep.await.unwrap();
    assert!(
        asked.elapsed() < Duration::from_secs(3),
        "{:?}",
        asked.elapsed()
    );
    let due: i64 = db
        .client
        .query_one(
            "SELECT count(*) FROM account WHERE open_day < '2029-01-01'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(due > 0, "the whole pass ran");
}

/// The sweep's connection killed mid-pass: the pass ends with the error at once, and the
/// accounts it had not reached are still due for the next pass.
#[tokio::test]
async fn a_lost_connection_ends_the_pass() {
    let mut db = support::start().await;
    let rt = v2();
    at(&db.client, "2027-01-01T09:00").await;
    for _ in 0..40 {
        open_in(&mut db.client, &rt, 1).await;
    }
    at(&db.client, "2029-01-01T01:00").await;
    let mut sweeper = service::db::sweep(&db.url).await.unwrap();
    let pass =
        tokio::spawn(async move { sweep::pass(&mut sweeper, &v2(), SIM, PAGE, &running()).await });
    eventually(|| support::event(&db.client, "day_closed", |_| true)).await;
    let killed = db
        .client
        .execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
             WHERE application_name = 'sweep'",
            &[],
        )
        .await
        .unwrap();
    assert!(killed >= 1, "no sweep connection to kill");
    let ended = tokio::time::timeout(Duration::from_secs(3), pass).await;
    assert!(matches!(ended, Ok(Ok(Err(_)))), "{ended:?}");
    let due: i64 = db
        .client
        .query_one(
            "SELECT count(*) FROM account WHERE open_day < '2029-01-01'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(due > 0);
}

/// An account that fails with an ordinary database error is counted in `errors`, not `busy`,
/// and the pass goes on with the others.
#[tokio::test]
async fn an_account_error_is_counted_and_the_pass_goes_on() {
    let mut db = support::start().await;
    let rt = v2();
    at(&db.client, "2027-01-01T09:00").await;
    let held = open_in(&mut db.client, &rt, 1).await;
    let free = open_in(&mut db.client, &rt, 1).await;
    at(&db.client, "2027-01-02T01:00").await;
    let mut holder = ledger::db::connect(&db.url).await.unwrap();
    let tx = holder.transaction().await.unwrap();
    tx.query("SELECT 1 FROM account WHERE id = $1 FOR UPDATE", &[&held])
        .await
        .unwrap();
    // no lock timeout: the held account fails on the statement timeout instead
    let mut sweeper = ledger::db::connect(&db.url).await.unwrap();
    sweeper
        .batch_execute("SET lock_timeout = 0; SET statement_timeout = '500ms'")
        .await
        .unwrap();
    let p = sweep::pass(&mut sweeper, &rt, SIM, PAGE, &running())
        .await
        .unwrap();
    assert_eq!(
        p,
        Pass {
            rolled: 1,
            announced: 0,
            busy: 0,
            errors: 1
        }
    );
    assert_eq!(closed_days(&db.client, free).await.len(), 1);
    tx.rollback().await.unwrap();
}

/// A transit whose time zone is unknown is counted in `errors`; the other transits roll.
#[tokio::test]
async fn a_transit_with_an_unknown_time_zone_is_counted_and_skipped() {
    let mut db = support::start().await;
    let rt = v2();
    db.client
        .execute(
            "INSERT INTO transit (id, time_zone) VALUES (3, 'Nowhere/Nope')",
            &[],
        )
        .await
        .unwrap();
    at(&db.client, "2027-01-01T09:00").await;
    let toronto = open_in(&mut db.client, &rt, 1).await;
    at(&db.client, "2027-01-02T01:00").await;
    let p = sweep::pass(&mut db.client, &rt, SIM, PAGE, &running())
        .await
        .unwrap();
    assert_eq!(
        p,
        Pass {
            rolled: 1,
            announced: 0,
            busy: 0,
            errors: 1
        }
    );
    assert_eq!(closed_days(&db.client, toronto).await.len(), 1);
}

/// Spec test 9: two passes at once on two connections roll each account once. 200 accounts on
/// day D, one of them flagged; at D + 2 each healthy account closes D and D + 1 once, and the
/// flagged one is announced once (`day = D + 1`), with the state one pass leaves.
#[tokio::test]
async fn two_sweeps_do_not_double_roll() {
    let mut db = support::start().await;
    let broken = broken_v2();
    at(&db.client, "2027-01-01T09:00").await;
    let flagged = open_in(&mut db.client, &broken, 1).await;
    let deposit = Posting {
        txn_id: Uuid::now_v7(),
        account_id: flagged,
        kind: Kind::Deposit,
        amount: dec!(950000.00),
        value_date: d(2027, 1, 1),
        accepted_on: None,
    };
    commands::post(&mut db.client, &broken, SIM, &deposit, Stamps::NONE)
        .await
        .unwrap();
    let mut accounts = vec![flagged];
    for _ in 1..200 {
        accounts.push(open_in(&mut db.client, &broken, 1).await);
    }
    let mut before = Vec::new();
    for id in &accounts {
        before.push(head(&db.client, *id).await);
    }

    at(&db.client, "2027-01-03T01:00").await;
    let mut one = service::db::sweep(&db.url).await.unwrap();
    let mut two = service::db::sweep(&db.url).await.unwrap();
    let stop = running();
    let (p1, p2) = tokio::join!(
        sweep::pass(&mut one, &broken, SIM, PAGE, &stop),
        sweep::pass(&mut two, &broken, SIM, PAGE, &stop)
    );
    let (p1, p2) = (p1.unwrap(), p2.unwrap());
    assert_eq!(p1.announced + p2.announced, 1, "{p1:?} {p2:?}");
    assert_eq!(p1.errors + p2.errors, 0, "{p1:?} {p2:?}");

    for (id, from) in accounts.iter().zip(before) {
        // the chain from the recorded head through the new events is unbroken, and the
        // account's version rose by their count
        let new = chain(&db.client, *id, from).await;
        let kinds: Vec<(&str, &str)> = new
            .iter()
            .map(|e| {
                (
                    e["event_type"].as_str().unwrap(),
                    e["day"].as_str().unwrap(),
                )
            })
            .collect();
        let r = db
            .client
            .query_one(
                "SELECT open_day::text, day_end_failed::text, failed_through::text
                 FROM account WHERE id = $1",
                &[id],
            )
            .await
            .unwrap();
        let state: (String, Option<String>, Option<String>) = (r.get(0), r.get(1), r.get(2));
        if *id == flagged {
            assert_eq!(kinds, [("day_end_failed", "2027-01-02")], "flagged");
            assert_eq!(
                state,
                (
                    "2027-01-01".into(),
                    Some("2027-01-01".into()),
                    Some("2027-01-02".into())
                ),
                "flagged"
            );
        } else {
            assert_eq!(
                kinds,
                [("day_closed", "2027-01-01"), ("day_closed", "2027-01-02")],
                "account {id}"
            );
            assert_eq!(state, ("2027-01-03".into(), None, None), "account {id}");
        }
    }
}

/// The value of `name{stage="..."}_count` in a rendered histogram (0 when it has none).
fn stage_count(text: &str, name: &str, stage: &str) -> f64 {
    let series = format!("{name}_count{{stage=\"{stage}\"}}");
    text.lines()
        .find_map(|l| {
            l.strip_prefix(series.as_str())
                .and_then(|r| r.trim().parse().ok())
        })
        .unwrap_or(0.0)
}

/// A pass records `catch_up` once, and `roll` once per account rolled; it records no api stage.
#[tokio::test]
async fn a_pass_records_catch_up_once_and_roll_per_account_rolled() {
    let mut db = support::start().await;
    let rt = v2();
    at(&db.client, "2027-01-01T09:00").await;
    for _ in 0..3 {
        open_in(&mut db.client, &rt, 1).await;
    }
    at(&db.client, "2027-01-02T00:30").await;
    let (recorder, handle) = service::metrics::recorder();
    let _guard = ::metrics::set_default_local_recorder(&recorder);
    let p = sweep::pass(&mut db.client, &rt, SIM, PAGE, &running())
        .await
        .unwrap();
    assert_eq!(p, pass_of(3, 0, 0));
    let text = handle.render();
    assert_eq!(
        stage_count(&text, "hptp_sweep_stage_seconds", "catch_up"),
        1.0,
        "{text}"
    );
    assert_eq!(
        stage_count(&text, "hptp_sweep_stage_seconds", "roll"),
        3.0,
        "{text}"
    );
    assert!(!text.contains("hptp_api_stage_seconds"), "{text}");
    // an idle pass is still a pass
    sweep::pass(&mut db.client, &rt, SIM, PAGE, &running())
        .await
        .unwrap();
    let text = handle.render();
    assert_eq!(
        stage_count(&text, "hptp_sweep_stage_seconds", "catch_up"),
        2.0,
        "{text}"
    );
    assert_eq!(
        stage_count(&text, "hptp_sweep_stage_seconds", "roll"),
        3.0,
        "{text}"
    );
}

/// The sweep runs batch retention after each pass: a batch finished more than
/// `BATCH_RETENTION_DAYS` ago is expired, a newer one is kept.
#[tokio::test]
async fn the_sweep_expires_batches_past_their_retention() {
    let db = support::start().await;
    at(&db.client, "2027-01-10T09:00").await;
    let (old, new) = (Uuid::now_v7(), Uuid::now_v7());
    for (id, finished) in [(old, "2027-01-05T00:00Z"), (new, "2027-01-09T23:00Z")] {
        db.client
            .execute(
                "INSERT INTO batches (batch_id, state, lines, file_sha256, uploaded_at,
                                      open_partitions, finished_at)
                 VALUES ($1, 'finished', 1, '\\x00', $2::text::timestamptz, 0,
                         $2::text::timestamptz)",
                &[&id, &finished],
            )
            .await
            .unwrap();
    }
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let handler = Arc::new(LedgerHandler {
        rt: v2(),
        clock: SIM,
    });
    let sweep = tokio::spawn(sweep::run(
        db.url.clone(),
        handler,
        Duration::from_millis(100),
        2,
        stopped,
    ));
    let state = |id: Uuid| {
        let c = &db.client;
        async move {
            c.query_one("SELECT state FROM batches WHERE batch_id = $1", &[&id])
                .await
                .unwrap()
                .get::<_, String>(0)
        }
    };
    eventually(|| async { (state(old).await == "expired").then_some(()) }).await;
    assert_eq!(state(new).await, "finished");
    stop.send(true).unwrap();
    sweep.await.unwrap();
}
