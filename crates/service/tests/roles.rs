//! The roles as processes: `migrate`, `api`, `worker` and `sweep` against one database; the
//! schema wait, health, the `listening` lines and SIGTERM.
mod support;

use serde_json::json;
use std::time::{Duration, Instant};
use support::{Db, Proc, at, event, eventually};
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

/// Spec test 6: `api` and `worker` wait for the schema, then serve once `migrate` has run.
#[tokio::test]
async fn api_and_worker_wait_for_migrate() {
    let _serial = SERIAL.lock().await;
    let db = support::start_empty().await;
    let wait = ("SCHEMA_WAIT_SECS", "60".to_string());
    let mut api = Proc::start("api", &[url(&db), wait.clone()]);
    let mut worker = Proc::start("worker", &[url(&db), wait]);
    let base = format!("http://{}", api.addr("command").await);
    worker.addr("health").await;

    let waiting = Instant::now() + Duration::from_secs(3);
    while Instant::now() < waiting {
        assert_ne!(api.health().await, Some(200), "api before migrate");
        assert_ne!(worker.health().await, Some(200), "worker before migrate");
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
    assert_eq!(r.status(), 202);
    let opened = eventually(|| {
        event(&db.client, "account_opened", |e| {
            e["txn_id"] == txn.to_string()
        })
    })
    .await;
    let id = opened["account_id"].as_i64().unwrap();
    let r = http
        .post(format!("{base}/accounts/{id}/deposits"))
        .json(&json!({ "txn_id": Uuid::now_v7(), "amount": "10.00", "value_date": "2027-01-01" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 202);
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
            "SELECT count(*) FROM pgmq.meta WHERE queue_name = 'ledger_commands'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(queues, 1);
}

/// Spec test 8b: a ledger migration the binary does not know stops `worker` at once, however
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
    let mut worker = Proc::start("worker", &[url(&db), ("SCHEMA_WAIT_SECS", "60".into())]);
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

/// `worker`'s health is 200 only while each of its workers holds a connection.
#[tokio::test]
async fn worker_health_counts_connections() {
    let _serial = SERIAL.lock().await;
    let db = support::start().await;
    let mut worker = Proc::start("worker", &[url(&db), ("WORKERS", "3".into())]);
    worker.addr("health").await;
    health_within(&worker, 200, Duration::from_secs(10)).await;

    // PostgreSQL refuses to disallow connections to the database a session is on: the test
    // does it from template1, and kills the workers' backends from there too.
    let template1 = format!("{}/template1", db.url.strip_suffix("/postgres").unwrap());
    let admin = ledger::db::connect(&template1).await.unwrap();
    admin
        .batch_execute("ALTER DATABASE postgres ALLOW_CONNECTIONS false")
        .await
        .unwrap();
    let killed: i64 = admin
        .query_one(
            "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
             WHERE application_name = 'hptp-ledger worker'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(killed, 3);
    health_within(&worker, 503, Duration::from_secs(10)).await;
    for _ in 0..3 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(worker.health().await, Some(503));
    }

    admin
        .batch_execute("ALTER DATABASE postgres ALLOW_CONNECTIONS true")
        .await
        .unwrap();
    health_within(&worker, 200, Duration::from_secs(10)).await;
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
    for role in ["api", "worker", "sweep"] {
        let mut p = Proc::start(role, &[url(&db), ("SCHEMA_WAIT_SECS", "60".into())]);
        p.addr(listener(role)).await;
        assert_ne!(p.health().await, Some(200), "{role} before migrate");
        p.term();
        let status = exits(&mut p, Duration::from_secs(10)).await;
        assert!(status.success(), "{role} waiting: {status}; {}", p.stderr());
    }

    migrate(&db).await;
    support::prepare_after_migrate(&db).await;
    for role in ["api", "worker", "sweep"] {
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
    let mut worker = Proc::start("worker", &[url(&db)]);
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
            let path = if *name == "operator" { "tsq" } else { "health" };
            // the operator listener answers, refusing a request without its token; a worker
            // answers 503 until its workers are connected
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
