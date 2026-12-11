//! Mechanism A (sync-posting spec, "A. Decide in the request"): the api decides each command in
//! its request, on a pool of exclusive connections, one request per account at a time.
//!
//! The concurrency tests hold the account's row (`FOR UPDATE`) in a second session rather than
//! sleeping, so what waits where is decided by the locks.
mod support;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use intake::direct::{Connect, DirectPath, Pool};
use intake::handler::LedgerHandler;
use intake::http::command_router;
use ledger::catch_up;
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use service::sweep::{self, PAGE};
use std::sync::Arc;
use std::time::{Duration, Instant};
use support::concurrency::{backend_pid, outcomes, within};
use support::{Db, SIM, at, broken_v2, d, events, running, v2};
use tokio_postgres::Client;
use tower::ServiceExt;
use transaction_rules::AccountTypeRuntime;
use uuid::Uuid;

/// Cargo runs one file's tests at once; these time what waits, so they run one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const DAY: &str = "2027-01-01";
/// The pool's size in these tests.
const S: usize = 4;

/// The service's connector for the pool: `api-<host>-<i>`, with the transaction settings.
fn connect(url: &str) -> Connect {
    let url = url.to_string();
    Arc::new(move |i| {
        let url = url.clone();
        Box::pin(async move {
            service::db::api_transactions(&url, i, 20)
                .await
                .map_err(|e| e.to_string())
        })
    })
}

/// A's path over a pool of `s` connections, with `rt`, and the command API over it.
async fn direct(
    db: &Db,
    s: usize,
    rt: AccountTypeRuntime,
    deadline: Duration,
) -> (Arc<DirectPath>, axum::Router) {
    direct_at(&db.url, s, rt, deadline).await
}

/// [`direct`], its pool connecting to `url`.
async fn direct_at(
    url: &str,
    s: usize,
    rt: AccountTypeRuntime,
    deadline: Duration,
) -> (Arc<DirectPath>, axum::Router) {
    let pool = Pool::open(s, false, Duration::from_millis(200), connect(url))
        .await
        .unwrap();
    let handler = Arc::new(LedgerHandler { rt, clock: SIM });
    let path = Arc::new(DirectPath::new(pool, handler));
    (path.clone(), command_router(path, deadline))
}

async fn open_account(c: &mut Client) -> i64 {
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    open::open_account(c, &v2(), SIM, &cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id
}

/// POST `body` to `uri`: the status and the body's bytes.
async fn post(app: &axum::Router, uri: &str, body: &Value) -> (StatusCode, Vec<u8>) {
    let req = Request::post(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (status, bytes.to_vec())
}

fn json_of(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

fn deposit_body(txn_id: Uuid, amount: &str) -> Value {
    json!({ "txn_id": txn_id, "amount": amount, "value_date": DAY })
}

fn deposits(id: i64) -> String {
    format!("/accounts/{id}/deposits")
}

/// The pids of the pool's sessions (`api-%`) that wait on a lock `holder` holds.
async fn blocked_api_sessions(c: &Client, holder: i32) -> i64 {
    c.query_one(
        "SELECT count(*) FROM pg_stat_activity
         WHERE application_name LIKE 'api-%' AND $1 = ANY(pg_blocking_pids(pid))",
        &[&holder],
    )
    .await
    .unwrap()
    .get(0)
}

/// The pool's sessions (`api-%`) inside a transaction.
async fn api_sessions_in_transaction(c: &Client) -> i64 {
    c.query_one(
        "SELECT count(*) FROM pg_stat_activity
         WHERE application_name LIKE 'api-%' AND xact_start IS NOT NULL",
        &[],
    )
    .await
    .unwrap()
    .get(0)
}

/// The pool's sessions (`api-%`): their pids.
async fn api_pids(c: &Client) -> Vec<i32> {
    c.query(
        "SELECT pid FROM pg_stat_activity WHERE application_name LIKE 'api-%' ORDER BY pid",
        &[],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| r.get(0))
    .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_request_per_account_at_a_time() {
    let _serial = SERIAL.lock().await;
    let mut db = support::start().await;
    at(&db.client, &format!("{DAY}T09:00")).await;
    let id = open_account(&mut db.client).await;
    let (path, app) = direct(&db, S, v2(), Duration::from_secs(5)).await;
    let before = events(&db.client, id).await.len();

    let sends: Vec<_> = (0..20)
        .map(|_| {
            let app = app.clone();
            tokio::spawn(async move {
                post(&app, &deposits(id), &deposit_body(Uuid::now_v7(), "1.00")).await
            })
        })
        .collect();
    for s in sends {
        let (status, body) = s.await.unwrap();
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    }

    let all = events(&db.client, id).await;
    let deposited: Vec<i64> = all[before..]
        .iter()
        .filter(|e| e["event_type"] == "deposited")
        .map(|e| e["version"].as_i64().unwrap())
        .collect();
    assert_eq!(deposited.len(), 20);
    assert!(
        deposited.windows(2).all(|w| w[1] == w[0] + 1),
        "{deposited:?}"
    );
    assert_eq!(
        path.admissions().peak(),
        1,
        "two requests ran for one account"
    );
    assert_eq!(path.admissions().accounts(), 0, "the admission is removed");
    assert_eq!(path.pool().free(), S);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_pool_stays_free_for_others() {
    let _serial = SERIAL.lock().await;
    let mut db = support::start().await;
    at(&db.client, &format!("{DAY}T09:00")).await;
    let a = open_account(&mut db.client).await;
    let b = open_account(&mut db.client).await;
    let (path, app) = direct(&db, S, v2(), Duration::from_secs(10)).await;

    let mut row = ledger::db::connect(&db.url).await.unwrap();
    let holder = backend_pid(&row).await;
    let tx = row.transaction().await.unwrap();
    tx.query("SELECT 1 FROM account WHERE id = $1 FOR UPDATE", &[&a])
        .await
        .unwrap();
    let sends: Vec<_> = (0..8)
        .map(|_| {
            let app = app.clone();
            tokio::spawn(async move {
                post(&app, &deposits(a), &deposit_body(Uuid::now_v7(), "1.00")).await
            })
        })
        .collect();
    let c = &db.client;
    within(
        Duration::from_secs(10),
        "one of A's requests on the row",
        || async move { (blocked_api_sessions(c, holder).await == 1).then_some(()) },
    )
    .await;
    within(
        Duration::from_secs(10),
        "A's other 7 waiting in admission",
        || async { (path.admissions().holders(a) == 8).then_some(()) },
    )
    .await;
    assert_eq!(path.pool().free(), S - 1);

    let t0 = Instant::now();
    let (status, body) = post(&app, &deposits(b), &deposit_body(Uuid::now_v7(), "1.00")).await;
    let took = t0.elapsed();
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert!(took < Duration::from_millis(200), "B answered in {took:?}");

    tx.commit().await.unwrap();
    for s in sends {
        assert_eq!(s.await.unwrap().0, StatusCode::OK);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_same_txn_id_at_once() {
    let _serial = SERIAL.lock().await;
    let mut db = support::start().await;
    at(&db.client, &format!("{DAY}T09:00")).await;
    let a = open_account(&mut db.client).await;
    let b = open_account(&mut db.client).await;
    let (_, app) = direct(&db, S, v2(), Duration::from_secs(5)).await;

    // identical: byte-identical 200s. Admission is per process, so one process sends one at a
    // time per account; three processes (three paths, as replicas) reach the database at once
    // and contend in lock_command, which a second session holds until all three wait on it.
    let txn = Uuid::now_v7();
    let mut replicas = vec![app.clone()];
    for _ in 0..2 {
        replicas.push(direct(&db, S, v2(), Duration::from_secs(5)).await.1);
    }
    let mut holder = ledger::db::connect(&db.url).await.unwrap();
    let holder_pid = backend_pid(&holder).await;
    let tx = holder.transaction().await.unwrap();
    tx.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))",
        &[&txn.to_string()],
    )
    .await
    .unwrap();
    let sends: Vec<_> = (0..6)
        .map(|i| {
            let app = replicas[i % 3].clone();
            tokio::spawn(async move { post(&app, &deposits(a), &deposit_body(txn, "5.00")).await })
        })
        .collect();
    let c = &db.client;
    within(
        Duration::from_secs(10),
        "one request of each replica waiting in lock_command",
        || async move { (blocked_api_sessions(c, holder_pid).await == 3).then_some(()) },
    )
    .await;
    tx.commit().await.unwrap();
    let mut answers = Vec::new();
    for s in sends {
        answers.push(s.await.unwrap());
    }
    assert!(
        answers.iter().all(|(s, _)| *s == StatusCode::OK),
        "{answers:?}"
    );
    assert!(
        answers.windows(2).all(|w| w[0].1 == w[1].1),
        "byte-identical"
    );
    assert_eq!(outcomes(&db.client, txn).await, 1);

    // different, to two accounts so that both reach the database at once: one decision, one 409
    let txn = Uuid::now_v7();
    let (uri_a, uri_b) = (deposits(a), deposits(b));
    let (body_a, body_b) = (deposit_body(txn, "7.00"), deposit_body(txn, "8.00"));
    let (one, other) = tokio::join!(post(&app, &uri_a, &body_a), post(&app, &uri_b, &body_b));
    let mut statuses = [one.0, other.0];
    statuses.sort();
    assert_eq!(
        statuses,
        [StatusCode::OK, StatusCode::CONFLICT],
        "{one:?} {other:?}"
    );
    let conflict = if one.0 == StatusCode::CONFLICT {
        &one.1
    } else {
        &other.1
    };
    assert_eq!(json_of(conflict)["status"], "txn_id_conflict");
    assert_eq!(outcomes(&db.client, txn).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_deadline_mid_transaction() {
    let _serial = SERIAL.lock().await;
    let mut db = support::start().await;
    at(&db.client, &format!("{DAY}T09:00")).await;
    let a = open_account(&mut db.client).await;
    let (path, app) = direct(&db, S, v2(), Duration::from_millis(1000)).await;

    let mut row = ledger::db::connect(&db.url).await.unwrap();
    let holder = backend_pid(&row).await;
    let tx = row.transaction().await.unwrap();
    tx.query("SELECT 1 FROM account WHERE id = $1 FOR UPDATE", &[&a])
        .await
        .unwrap();

    let txn = Uuid::now_v7();
    let body = deposit_body(txn, "3.00");
    let (status, first) = post(&app, &deposits(a), &body).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(json_of(&first)["status"], "unknown");

    // the abandoned transaction still waits on the row: its slot is out of the pool and its
    // admission is held; a resend waits in admission, not in the pool
    let resend = {
        let (app, body) = (app.clone(), body.clone());
        tokio::spawn(async move { post(&app, &deposits(a), &body).await })
    };
    within(
        Duration::from_secs(5),
        "the resend waiting in admission",
        || async { (path.admissions().holders(a) == 2).then_some(()) },
    )
    .await;
    assert_eq!(
        path.admissions().inside(a),
        1,
        "only the abandoned one is admitted"
    );
    assert_eq!(path.pool().free(), S - 1);
    assert_eq!(blocked_api_sessions(&db.client, holder).await, 1);
    assert_eq!(api_sessions_in_transaction(&db.client).await, 1);

    tx.commit().await.unwrap();
    let (status, answer) = resend.await.unwrap();
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&answer)
    );
    let c = &db.client;
    within(Duration::from_secs(5), "the slot free again", || async {
        (path.pool().free() == S).then_some(())
    })
    .await;
    assert_eq!(api_sessions_in_transaction(c).await, 0);
    assert_eq!(outcomes(c, txn).await, 1);
    let deposited = events(c, a)
        .await
        .into_iter()
        .filter(|e| e["event_type"] == "deposited")
        .count();
    assert_eq!(deposited, 1);
}

/// A TCP proxy to `upstream` that holds each chunk the client sends for `delay` before passing
/// it on, in order; what the server sends comes back at once. Returns the proxy's port.
async fn delaying_proxy(upstream: u16, delay: Duration) -> u16 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((client, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let Ok(server) = tokio::net::TcpStream::connect(("127.0.0.1", upstream)).await
                else {
                    return;
                };
                let (mut cr, mut cw) = client.into_split();
                let (mut sr, mut sw) = server.into_split();
                let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(Instant, Vec<u8>)>();
                tokio::spawn(async move {
                    let mut buf = vec![0; 64 * 1024];
                    while let Ok(n) = cr.read(&mut buf).await {
                        if n == 0
                            || tx
                                .send((Instant::now() + delay, buf[..n].to_vec()))
                                .is_err()
                        {
                            return;
                        }
                    }
                });
                tokio::spawn(async move {
                    while let Some((due, bytes)) = rx.recv().await {
                        tokio::time::sleep_until(due.into()).await;
                        if sw.write_all(&bytes).await.is_err() {
                            return;
                        }
                    }
                });
                let _ = tokio::io::copy(&mut sr, &mut cw).await;
            });
        }
    });
    port
}

/// The request's answer once the slot is free and the command's advisory lock released, on
/// both early returns that write nothing: a stored outcome and a conflict. The pool reaches the
/// database through a proxy that delays what it sends, so a ROLLBACK queued but not awaited
/// reaches the server well after the answer, and a second session sees the lock still held.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_early_return_ends_the_transaction_before_the_answer() {
    let _serial = SERIAL.lock().await;
    let mut db = support::start().await;
    at(&db.client, &format!("{DAY}T09:00")).await;
    let a = open_account(&mut db.client).await;
    let upstream: u16 = db.url.rsplit(':').next().unwrap()[..]
        .split('/')
        .next()
        .unwrap()
        .parse()
        .unwrap();
    let port = delaying_proxy(upstream, Duration::from_millis(300)).await;
    let slow = db
        .url
        .replace(&format!(":{upstream}/"), &format!(":{port}/"));
    let (path, app) = direct_at(&slow, 1, v2(), Duration::from_secs(30)).await;
    // the second session goes straight to the database
    let other = ledger::db::connect(&db.url).await.unwrap();
    let try_lock = async |txn: Uuid| -> bool {
        let got: bool = other
            .query_one(
                "SELECT pg_try_advisory_lock(hashtextextended($1::text, 0))",
                &[&txn.to_string()],
            )
            .await
            .unwrap()
            .get(0);
        if got {
            other
                .execute(
                    "SELECT pg_advisory_unlock(hashtextextended($1::text, 0))",
                    &[&txn.to_string()],
                )
                .await
                .unwrap();
        }
        got
    };

    let txn = Uuid::now_v7();
    let (first, _) = post(&app, &deposits(a), &deposit_body(txn, "2.00")).await;
    assert_eq!(first, StatusCode::OK);
    for _ in 0..2 {
        // the stored outcome
        let (status, _) = post(&app, &deposits(a), &deposit_body(txn, "2.00")).await;
        assert_eq!(status, StatusCode::OK);
        assert!(try_lock(txn).await, "the advisory lock is still held");
        assert_eq!(api_sessions_in_transaction(&db.client).await, 0);
        assert_eq!(path.pool().free(), 1);
        // a conflict
        let (status, _) = post(&app, &deposits(a), &deposit_body(txn, "9.00")).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert!(try_lock(txn).await, "the advisory lock is still held");
        assert_eq!(api_sessions_in_transaction(&db.client).await, 0);
        assert_eq!(path.pool().free(), 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn insufficient_funds_is_a_422() {
    let _serial = SERIAL.lock().await;
    let mut db = support::start().await;
    at(&db.client, &format!("{DAY}T09:00")).await;
    let a = open_account(&mut db.client).await;
    let (_, app) = direct(&db, S, v2(), Duration::from_secs(5)).await;
    let txn = Uuid::now_v7();
    let (status, body) = post(
        &app,
        &format!("/accounts/{a}/withdrawals"),
        &deposit_body(txn, "10.00"),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let v = json_of(&body);
    assert_eq!(v["status"], "rejected");
    assert_eq!(v["reason"], "insufficient_funds");
    assert_eq!(v["rule"], "non_negative_balance");
    assert_eq!(outcomes(&db.client, txn).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_invalid_amount_is_a_400_and_records_nothing() {
    let _serial = SERIAL.lock().await;
    let mut db = support::start().await;
    at(&db.client, &format!("{DAY}T09:00")).await;
    let a = open_account(&mut db.client).await;
    let (_, app) = direct(&db, S, v2(), Duration::from_secs(5)).await;
    let txn = Uuid::now_v7();
    let (status, _) = post(&app, &deposits(a), &deposit_body(txn, "0")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(outcomes(&db.client, txn).await, 0);
}

/// An account whose day-end fails (the poison product): `503 account_under_repair` with the
/// day, and nothing recorded; after the repair (the operator's roll on the fixed product) the
/// resend is decided.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_account_under_repair_then_repaired() {
    let _serial = SERIAL.lock().await;
    let mut db = support::start().await;
    at(&db.client, &format!("{DAY}T09:00")).await;
    let broken = broken_v2();
    let x = {
        let cmd = OpenAccount {
            txn_id: Uuid::now_v7(),
            transit_id: 1,
        };
        open::open_account(&mut db.client, &broken, SIM, &cmd, Stamps::NONE)
            .await
            .unwrap()
            .account_id
    };
    let big = Posting {
        txn_id: Uuid::now_v7(),
        account_id: x,
        kind: Kind::Deposit,
        amount: Decimal::new(95_000_000, 2),
        value_date: d(2027, 1, 1),
        accepted_on: None,
    };
    commands::post(&mut db.client, &broken, SIM, &big, Stamps::NONE)
        .await
        .unwrap();
    at(&db.client, "2027-01-02T01:00").await;
    let p = sweep::pass(&mut db.client, &broken, SIM, PAGE, &running())
        .await
        .unwrap();
    assert_eq!(p.announced, 1, "{p:?}");

    let (_, app) = direct(&db, S, broken, Duration::from_secs(5)).await;
    let txn = Uuid::now_v7();
    let body = json!({ "txn_id": txn, "amount": "1.00", "value_date": "2027-01-02" });
    let (status, answer) = post(&app, &deposits(x), &body).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let v = json_of(&answer);
    assert_eq!(v["status"], "account_under_repair");
    assert_eq!(v["day"], "2027-01-01");
    assert_eq!(outcomes(&db.client, txn).await, 0);

    catch_up::catch_up(&mut db.client, &v2(), SIM, x)
        .await
        .unwrap();
    let (status, answer) = post(&app, &deposits(x), &body).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&answer)
    );
    assert_eq!(outcomes(&db.client, txn).await, 1);
}

/// The `all` role in-process, on a pool of `S`: `pg_terminate_backend` of one pool connection.
/// The process keeps serving (the watchdog does not exit on one closed connection), the slot
/// is replaced within 2 s, and a request that met the dead connection is decided on resend.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_killed_connection_is_replaced() {
    let _serial = SERIAL.lock().await;
    let mut db = support::start().await;
    at(&db.client, &format!("{DAY}T09:00")).await;
    let a = open_account(&mut db.client).await;
    let command = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let operator = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", command.local_addr().unwrap());
    let config = service::config::Config {
        database_url: db.url.clone(),
        product_path: support::product_path(),
        command_addr: command.local_addr().unwrap(),
        operator_addr: operator.local_addr().unwrap(),
        operator_token: support::process::OPERATOR_TOKEN.into(),
        workers: 4,
        clock: SIM,
        sweep_interval: Duration::from_secs(60),
        lease: service::config::Lease::default(),
        metrics_addr: None,
        api_db_connections: S,
        prepared_statements: true,
        deadline: Duration::from_secs(5),
        query_addr: None,
        query_database_url: None,
        batch: service::config::BatchConfig::default(),
        upload: support::upload(),
    };
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(service::app::serve(config, command, operator, async {
        let _ = stopped.await;
    }));
    let http = reqwest::Client::new();
    let send = |txn: Uuid| {
        let (http, base) = (http.clone(), base.clone());
        async move {
            let r = http
                .post(format!("{base}{}", deposits(a)))
                .json(&deposit_body(txn, "1.00"))
                .send()
                .await
                .unwrap();
            let status = r.status().as_u16();
            (status, r.json::<Value>().await.unwrap())
        }
    };
    // decided until 200, resending after `unknown`
    let decided = |txn: Uuid| {
        let send = &send;
        async move {
            for _ in 0..10 {
                let (status, v) = send(txn).await;
                match status {
                    200 => return,
                    503 | 500 => assert_eq!(v["status"], "unknown", "{v}"),
                    s => panic!("{s}: {v}"),
                }
            }
            panic!("not decided in 10 sends");
        }
    };
    let c = &db.client;
    let pids = within(Duration::from_secs(10), "the pool open", || async {
        let p = api_pids(c).await;
        (p.len() == S).then_some(p)
    })
    .await;
    decided(Uuid::now_v7()).await;

    let killed = pids[0];
    c.execute("SELECT pg_terminate_backend($1)", &[&killed])
        .await
        .unwrap();
    let t0 = Instant::now();
    // requests meanwhile: each decided, resent after an `unknown`
    for _ in 0..8 {
        decided(Uuid::now_v7()).await;
    }
    within(Duration::from_secs(2), "the slot replaced", || async {
        let p = api_pids(c).await;
        (p.len() == S && !p.contains(&killed)).then_some(())
    })
    .await;
    assert!(t0.elapsed() < Duration::from_secs(3), "{:?}", t0.elapsed());
    // past the watchdog's period: still serving
    tokio::time::sleep(service::app::WATCH_EVERY * 2).await;
    assert!(!serving.is_finished(), "the process exited");
    decided(Uuid::now_v7()).await;
    let _ = stop.send(());
    serving.await.unwrap().unwrap();
}
