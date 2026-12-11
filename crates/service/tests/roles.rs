//! The roles as processes: `migrate`, `api`, `batch-worker` and `sweep` against one database;
//! the schema wait, health, the `listening` lines and SIGTERM.
mod support;

use ledger::store::Stamps;
use rust_decimal::Decimal;
use serde_json::json;
use std::time::{Duration, Instant};
use support::{Db, Proc, SIM, at, event, eventually, v2};
use tokio::task::JoinSet;
use tokio_postgres::Client;
use transaction_rules::AccountTypeRuntime;
use uuid::Uuid;

/// Cargo runs one file's tests at once; these share the Docker host and time windows, so they
/// run one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn url(db: &Db) -> (&'static str, String) {
    ("DATABASE_URL", db.url.clone())
}

/// Run `migrate` as a process: it exits 0 within 30 s.
async fn migrate(db: &Db) {
    let mut m = Proc::start("migrate", &[url(db)]);
    let status = m.wait(Duration::from_secs(30)).await.expect("migrate ends");
    assert!(status.success(), "migrate: {status}; {}", m.stderr());
}

/// Wait up to `within` for `p` to answer `/health` with `status`.
async fn health_within(p: &Proc, status: u16, within: Duration) {
    let deadline = Instant::now() + within;
    loop {
        let h = p.health().await;
        if h == Some(status) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "health {h:?}, not {status} within {within:?}; stderr:\n{}",
            p.stderr()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// `p` exits within `within`; its status.
async fn exits(p: &mut Proc, within: Duration) -> std::process::ExitStatus {
    match p.wait(within).await {
        Some(s) => s,
        None => panic!("still running after {within:?}; stderr:\n{}", p.stderr()),
    }
}

async fn is_null(db: &Db, sql: &str) -> bool {
    db.client
        .query_one(&format!("SELECT ({sql}) IS NULL"), &[])
        .await
        .unwrap()
        .get(0)
}

/// Spec test 6: `api` and `batch-worker` wait for the schema, then serve once `migrate` has run.
#[tokio::test]
async fn api_and_worker_wait_for_migrate() {
    let _serial = SERIAL.lock().await;
    let db = support::start_empty().await;
    let wait = ("SCHEMA_WAIT_SECS", "60".to_string());
    let mut api = Proc::start("api", &[url(&db), wait.clone()]);
    let mut worker = Proc::start("batch-worker", &[url(&db), wait]);
    let base = format!("http://{}", api.addr("command").await);
    worker.addr("health").await;

    let waiting = Instant::now() + Duration::from_secs(3);
    while Instant::now() < waiting {
        assert_ne!(api.health().await, Some(200), "api before migrate");
        assert_ne!(
            worker.health().await,
            Some(200),
            "batch-worker before migrate"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(is_null(&db, "to_regclass('public.schema_migration')").await);
    assert!(is_null(&db, "to_regnamespace('reliable')").await);

    migrate(&db).await;
    support::prepare_after_migrate(&db).await;
    health_within(&api, 200, Duration::from_secs(10)).await;
    health_within(&worker, 200, Duration::from_secs(10)).await;

    at(&db.client, "2027-01-01T09:00").await;
    let http = reqwest::Client::new();
    let txn = Uuid::now_v7();
    let r = http
        .post(format!("{base}/accounts"))
        .json(&json!({ "txn_id": txn, "transit_id": 1 }))
        .send()
        .await
        .unwrap();
    // decided in the request (mechanism A): the answer carries the account
    assert_eq!(r.status(), 201);
    let id = r.json::<serde_json::Value>().await.unwrap()["account_id"]
        .as_i64()
        .unwrap();
    let opened = eventually(|| {
        event(&db.client, "account_opened", |e| {
            e["txn_id"] == txn.to_string()
        })
    })
    .await;
    assert_eq!(opened["account_id"], id);
    let r = http
        .post(format!("{base}/accounts/{id}/deposits"))
        .json(&json!({ "txn_id": Uuid::now_v7(), "amount": "10.00", "value_date": "2027-01-01" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    eventually(|| {
        event(&db.client, "deposited", |e| {
            e["account_id"] == id && e["amount"] == "10.00"
        })
    })
    .await;
}

/// Spec test 7: on a database never migrated, `api` gives up after its wait, naming the
/// ledger's first migration.
#[tokio::test]
async fn api_gives_up_naming_what_is_missing() {
    let _serial = SERIAL.lock().await;
    let db = support::start_empty().await;
    let mut api = Proc::start("api", &[url(&db), ("SCHEMA_WAIT_SECS", "2".into())]);
    let status = exits(&mut api, Duration::from_secs(10)).await;
    assert!(!status.success());
    assert!(api.stderr().contains("0001_ledger"), "{}", api.stderr());
}

/// Spec test 8: two `migrate` at once both succeed, and each migration is applied once.
#[tokio::test]
async fn two_migrates_at_once() {
    let _serial = SERIAL.lock().await;
    let db = support::start_empty().await;
    let mut a = Proc::start("migrate", &[url(&db)]);
    let mut b = Proc::start("migrate", &[url(&db)]);
    for m in [&mut a, &mut b] {
        let status = exits(m, Duration::from_secs(30)).await;
        assert!(status.success(), "{status}: {}", m.stderr());
    }
    let state = ledger::db::check(&db.client).await.unwrap();
    assert!(
        state.missing.is_empty() && state.unknown.is_empty(),
        "{state:?}"
    );
    let one_each = |sql: &'static str| {
        let c = &db.client;
        async move {
            let r = c.query_one(sql, &[]).await.unwrap();
            let (rows, distinct): (i64, i64) = (r.get(0), r.get(1));
            assert!(
                rows > 0 && rows == distinct,
                "{sql}: {rows} rows, {distinct} distinct"
            );
        }
    };
    one_each("SELECT count(*), count(DISTINCT name) FROM schema_migration").await;
    one_each("SELECT count(*), count(DISTINCT version) FROM reliable.schema_history").await;
    let queues: i64 = db
        .client
        .query_one(
            "SELECT count(*) FROM pgmq.meta WHERE queue_name = 'batch'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(queues, 1);
}

/// Spec test 8b: a ledger migration the binary does not know stops `batch-worker` at once, however
/// long its wait, and `migrate` too.
#[tokio::test]
async fn an_older_binary_refuses_a_newer_schema() {
    let _serial = SERIAL.lock().await;
    let db = support::start_empty().await;
    migrate(&db).await;
    db.client
        .execute(
            "INSERT INTO schema_migration (name) VALUES ('9999_future')",
            &[],
        )
        .await
        .unwrap();
    let mut worker = Proc::start(
        "batch-worker",
        &[url(&db), ("SCHEMA_WAIT_SECS", "60".into())],
    );
    let status = exits(&mut worker, Duration::from_secs(10)).await;
    assert!(!status.success());
    assert!(
        worker.stderr().contains("9999_future"),
        "{}",
        worker.stderr()
    );
    let mut m = Proc::start("migrate", &[url(&db)]);
    let status = exits(&mut m, Duration::from_secs(30)).await;
    assert!(!status.success());
    assert!(m.stderr().contains("9999_future"), "{}", m.stderr());
}

/// Each long-running role exits 0 on SIGTERM: while it waits for the schema, and idle and
/// healthy.
#[tokio::test]
async fn sigterm_stops_each_role_cleanly() {
    let _serial = SERIAL.lock().await;
    let db = support::start_empty().await;
    let listener = |role| match role {
        "api" => "command",
        _ => "health",
    };
    for role in ["api", "batch-worker", "sweep"] {
        let mut p = Proc::start(role, &[url(&db), ("SCHEMA_WAIT_SECS", "60".into())]);
        p.addr(listener(role)).await;
        assert_ne!(p.health().await, Some(200), "{role} before migrate");
        p.term();
        let status = exits(&mut p, Duration::from_secs(10)).await;
        assert!(status.success(), "{role} waiting: {status}; {}", p.stderr());
    }

    migrate(&db).await;
    support::prepare_after_migrate(&db).await;
    for role in ["api", "batch-worker", "sweep"] {
        let mut p = Proc::start(role, &[url(&db)]);
        p.addr(listener(role)).await;
        health_within(&p, 200, Duration::from_secs(10)).await;
        p.term();
        let status = exits(&mut p, Duration::from_secs(10)).await;
        assert!(status.success(), "{role} healthy: {status}; {}", p.stderr());
    }
}

/// Each listener a role prints is its real port, and it answers there.
#[tokio::test]
async fn the_listening_lines_name_real_ports() {
    let _serial = SERIAL.lock().await;
    let db = support::start().await;
    let mut api = Proc::start("api", &[url(&db)]);
    let mut worker = Proc::start("batch-worker", &[url(&db)]);
    let mut sweep = Proc::start("sweep", &[url(&db)]);
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(1))
        .build()
        .unwrap();
    let wanted: [(&mut Proc, &[&str]); 3] = [
        (&mut api, &["command", "operator"]),
        (&mut worker, &["health"]),
        (&mut sweep, &["health"]),
    ];
    for (p, names) in wanted {
        for name in names {
            let addr = p.addr(name).await;
            assert_ne!(addr.port(), 0, "{name}");
            let path = if *name == "operator" {
                "accounts/flagged"
            } else {
                "health"
            };
            // the operator listener answers, refusing a request without its token
            let expected = if *name == "operator" { 401 } else { 200 };
            eventually(|| async {
                let r = http
                    .get(format!("http://{addr}/{path}"))
                    .send()
                    .await
                    .ok()?;
                (r.status().as_u16() == expected).then_some(())
            })
            .await;
        }
        let printed = p.addrs();
        assert_eq!(printed.len(), names.len(), "{printed:?}");
        assert!(printed.values().all(|a| a.port() != 0), "{printed:?}");
    }
}

/// With `QUERY_ADDR`, the api serves the query API on a listener of its own, and the command
/// listener still knows none of its routes (account UI spec, D1).
#[tokio::test]
async fn the_api_serves_the_query_api_on_its_own_listener_when_asked() {
    let _serial = SERIAL.lock().await;
    let db = support::start().await;
    let mut api = Proc::start("api", &[url(&db), ("QUERY_ADDR", "127.0.0.1:0".into())]);
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let query = api.addr("query").await;
    let command = api.addr("command").await;
    assert_ne!(query.port(), 0);
    let product = eventually(|| async {
        let r = http
            .get(format!("http://{query}/product"))
            .send()
            .await
            .ok()?;
        (r.status() == 200).then_some(())?;
        r.json::<serde_json::Value>().await.ok()
    })
    .await;
    assert_eq!(product["product"]["name"], "everyday_savings");
    let r = http
        .get(format!("http://{command}/product"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);
    assert_eq!(api.addrs().len(), 3);
}

/// The day of the test below.
const DAY: &str = "2027-01-01";

async fn open(c: &mut Client, rt: &AccountTypeRuntime) -> i64 {
    let cmd = ledger::open::OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: support::TRANSIT,
    };
    ledger::open::open_account(c, rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id
}

/// How many rows of `table` carry `txn_id`.
async fn rows_of(c: &Client, table: &str, txn_id: Uuid) -> i64 {
    c.query_one(
        &format!("SELECT count(*) FROM {table} WHERE txn_id = $1"),
        &[&txn_id],
    )
    .await
    .unwrap()
    .get(0)
}

/// The `txn_id`s of account `id`'s ledger entries, by `sequence`.
async fn entry_order(c: &Client, id: i64) -> Vec<Uuid> {
    c.query(
        "SELECT txn_id FROM ledger_entry WHERE account_id = $1 AND txn_id IS NOT NULL
         ORDER BY sequence",
        &[&id],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| r.get(0))
    .collect()
}

/// Spec test 10: two `api` processes on one database, each deciding its commands in the
/// request: a duplicate across replicas, and concurrent sends for one account.
#[tokio::test]
async fn two_api_replicas() {
    let _serial = SERIAL.lock().await;
    let mut db = support::start().await;
    at(&db.client, &format!("{DAY}T09:00")).await;
    let m = open(&mut db.client, &v2()).await;
    let z = open(&mut db.client, &v2()).await;
    let c = &db.client;
    let today = DAY;

    let mut a = Proc::start("api", &[url(&db)]);
    let mut b = Proc::start("api", &[url(&db)]);
    let ca = format!("http://{}", a.addr("command").await);
    let cb = format!("http://{}", b.addr("command").await);
    let http = reqwest::Client::new();
    let client = http.clone();
    let send_answer = move |base: String, account: i64, body: serde_json::Value| {
        let http = client.clone();
        async move {
            let r = http
                .post(format!("{base}/accounts/{account}/deposits"))
                .json(&body)
                .send()
                .await
                .unwrap();
            (r.status().as_u16(), r.bytes().await.unwrap())
        }
    };
    let sender = send_answer.clone();
    let send = move |base: String, account: i64, body: serde_json::Value| {
        let send_answer = sender.clone();
        async move { send_answer(base, account, body).await.0 }
    };

    // a duplicate across replicas: the same answer from each
    let t = Uuid::now_v7();
    let body = json!({ "txn_id": t, "amount": "5.00", "value_date": today });
    let first = send_answer(ca.clone(), m, body.clone()).await;
    let again = send_answer(cb.clone(), m, body).await;
    assert_eq!(first.0, 200);
    assert_eq!(first, again);
    assert!(
        event(c, "deposited", |e| e["txn_id"] == t.to_string())
            .await
            .is_some()
    );
    assert_eq!(rows_of(c, "ledger_entry", t).await, 1);
    let other = json!({ "txn_id": t, "amount": "6.00", "value_date": today });
    assert_eq!(send(cb.clone(), m, other).await, 409);

    // concurrent sends for one account, alternately through A and B
    let mut sends = JoinSet::new();
    let mut sent = Vec::new();
    for i in 0..20i64 {
        let txn = Uuid::now_v7();
        sent.push(txn);
        let base = if i % 2 == 0 { ca.clone() } else { cb.clone() };
        let amount = Decimal::new(101 + i, 2).to_string();
        let body = json!({ "txn_id": txn, "amount": amount, "value_date": today });
        sends.spawn(send(base, z, body));
    }
    while let Some(status) = sends.join_next().await {
        assert_eq!(status.unwrap(), 200);
    }
    for txn in sent.iter().chain([&t]) {
        assert_eq!(rows_of(c, "command_outcome", *txn).await, 1, "{txn}");
        assert_eq!(rows_of(c, "ledger_entry", *txn).await, 1, "{txn}");
    }
    let mut applied = entry_order(c, z).await;
    applied.sort();
    sent.sort();
    assert_eq!(applied, sent);
    for account in [m, z] {
        support::chain(c, account, (0, None)).await;
    }
}
