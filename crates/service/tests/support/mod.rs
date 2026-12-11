#![allow(dead_code)]

use jiff::civil::Date;
use ledger::clock::{self, Clock};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use tokio::sync::watch;
use tokio_postgres::Client;
use transaction_rules::{AccountType, AccountTypeRuntime};

pub const TRANSIT: i32 = 1;
pub const TIME_ZONE: &str = "America/Toronto";
pub const SIM: Clock = Clock::Simulated;

pub struct Db {
    pub client: Client,
    pub url: String,
    _container: ContainerAsync<Postgres>,
}

pub mod process;
#[allow(unused_imports)]
pub use process::Proc;

/// PostgreSQL 17 with pgmq 1.13.2, migrated, with transit 1 in Toronto.
pub async fn start() -> Db {
    let mut db = start_empty().await;
    intake::db::migrate(&mut db.client).await.unwrap();
    prepare_after_migrate(&db).await;
    db
}

/// PostgreSQL 17 with pgmq 1.13.2 and nothing applied: no schema, no transit, no outbox
/// capture.
pub async fn start_empty() -> Db {
    let container = Postgres::default()
        .with_name("ghcr.io/pgmq/pg17-pgmq")
        .with_tag("v1.13.2")
        .start()
        .await
        .unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    let client = ledger::db::connect(&url).await.unwrap();
    Db {
        client,
        url,
        _container: container,
    }
}

/// Once the database is migrated: transit 1 in Toronto, and the outbox capture.
pub async fn prepare_after_migrate(db: &Db) {
    ledger::testing::capture_outbox(&db.client).await.unwrap();
    db.client
        .execute(
            "INSERT INTO transit (id, time_zone) VALUES ($1, $2)",
            &[&TRANSIT, &TIME_ZONE],
        )
        .await
        .unwrap();
}

/// A spool directory of the test's own (`BATCH_SPOOL_DIR`): a service opening its spooler
/// removes what is in its host's directory, so parallel tests on this host must not share one.
pub fn spool_dir() -> std::path::PathBuf {
    std::env::temp_dir().join(format!("hptp-batch-spool-test-{}", uuid::Uuid::now_v7()))
}

/// The upload defaults, with a spool directory of the test's own.
pub fn upload() -> service::config::UploadConfig {
    service::config::UploadConfig {
        spool_dir: spool_dir(),
        ..service::config::UploadConfig::default()
    }
}

/// A stop signal that never turns true: for calling `sweep::pass` directly.
pub fn running() -> watch::Receiver<bool> {
    watch::channel(false).1
}

pub fn d(y: i16, m: i8, day: i8) -> Date {
    Date::new(y, m, day).unwrap()
}

pub fn product_path() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../products/everyday_savings.v2.json")
}

/// Everyday Savings version 2.
pub fn v2() -> AccountTypeRuntime {
    ledger::product::load(&product_path()).unwrap()
}

/// Version 2 with a broken accrual: its day-end fails while the balance is over 900,000.00.
pub fn broken_v2() -> AccountTypeRuntime {
    let json = std::fs::read_to_string(product_path()).unwrap();
    let mut p: serde_json::Value = serde_json::from_str(&json).unwrap();
    for s in p["scheduled_transactions"].as_array_mut().unwrap() {
        if s["transaction_type"] == "accrual" {
            let e = s["amount_expression"].as_str().unwrap().to_string();
            s["amount_expression"] = format!("{e} / (account.balance > 900000 ? 0 : 1)").into();
        }
    }
    let p: AccountType = serde_json::from_value(p).unwrap();
    AccountTypeRuntime::new(p).unwrap()
}

/// Set the simulated clock to `local` (`YYYY-MM-DDTHH:MM`) in Toronto.
pub async fn at(c: &Client, local: &str) {
    let instant = format!("{local}:00[{TIME_ZONE}]")
        .parse::<jiff::ZonedDateTime>()
        .unwrap()
        .timestamp();
    clock::set(c, instant).await.unwrap();
}

/// The outbox payloads of an account, in version order.
pub async fn events(c: &Client, account_id: i64) -> Vec<serde_json::Value> {
    c.query(
        "SELECT payload::jsonb FROM test.outbox WHERE account_id = $1 ORDER BY (payload::jsonb->>'version')::bigint",
        &[&account_id],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| r.get(0))
    .collect()
}

/// Wait up to 20 s for `f` to return `Some`.
pub async fn eventually<T, F, Fut>(mut f: F) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    for _ in 0..200 {
        if let Some(v) = f().await {
            return v;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("not within 20 s");
}

/// The first outbox payload of type `event_type` matching `pred`.
pub async fn event(
    c: &Client,
    event_type: &str,
    pred: impl Fn(&serde_json::Value) -> bool,
) -> Option<serde_json::Value> {
    c.query(
        "SELECT payload::jsonb FROM test.outbox WHERE payload::jsonb->>'event_type' = $1 ORDER BY id",
        &[&event_type],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| r.get::<_, serde_json::Value>(0))
    .find(|e| pred(e))
}

/// Account `id`'s version and last hash.
pub async fn head(c: &Client, id: i64) -> (i64, Option<String>) {
    let r = c
        .query_one(
            "SELECT version, last_hash FROM account WHERE id = $1",
            &[&id],
        )
        .await
        .unwrap();
    (r.get(0), r.get(1))
}

/// Account `id`'s events after `version`, as published (the payload text), in version order.
/// Fails unless they continue the chain from `(version, last_hash)`: versions one apart, each
/// `prev_hash` the hash of the previous event's bytes, and the account's `version` and
/// `last_hash` those of the last.
pub async fn chain(c: &Client, id: i64, from: (i64, Option<String>)) -> Vec<serde_json::Value> {
    let rows = c
        .query(
            "SELECT payload FROM test.outbox WHERE account_id = $1
               AND (payload::jsonb->>'version')::bigint > $2
             ORDER BY (payload::jsonb->>'version')::bigint",
            &[&id, &from.0],
        )
        .await
        .unwrap();
    let (mut version, mut hash) = from;
    let mut events = Vec::new();
    for r in rows {
        let bytes: String = r.get(0);
        let e: serde_json::Value = serde_json::from_str(&bytes).unwrap();
        assert_eq!(e["version"], version + 1, "account {id}: {e}");
        assert_eq!(e["prev_hash"], serde_json::json!(hash), "account {id}: {e}");
        version += 1;
        hash = Some(ledger::events::hash(bytes.as_bytes()));
        events.push(e);
    }
    assert_eq!(head(c, id).await, (version, hash), "account {id}'s head");
    events
}

/// The backend's pid of `c`.
pub async fn backend_pid(c: &Client) -> i32 {
    c.query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0)
}

/// How many `command_outcome` rows `txn_id` has.
pub async fn outcomes(c: &Client, txn_id: uuid::Uuid) -> i64 {
    c.query_one(
        "SELECT count(*) FROM command_outcome WHERE txn_id = $1",
        &[&txn_id],
    )
    .await
    .unwrap()
    .get(0)
}

/// Poll `f` every 50 ms until it returns `Some`, or fail naming `what` after `within`.
pub async fn within<T, F, Fut>(within: std::time::Duration, what: &str, mut f: F) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let deadline = std::time::Instant::now() + within;
    loop {
        if let Some(v) = f().await {
            return v;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{what}: not within {within:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}
