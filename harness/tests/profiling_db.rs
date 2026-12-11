//! The run's database setup (profiling plan, Task 10) against PostgreSQL 17 with pgmq, started
//! as the deployed stack starts it: `pg_stat_statements` and `auto_explain` preloaded, and
//! `pg_stat_statements` created. One container for every step: `ALTER SYSTEM` is the server's,
//! so the steps run in order.

use harness::profile::Profiling;
use harness::profiling::db;
use harness::profiling::sampler;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use tokio_postgres::Client;

/// The deployed stack's list (compose.yaml: the image's own, `pg_stat_statements`, plus
/// `auto_explain`).
const PRELOAD: &str = "shared_preload_libraries=pg_stat_statements,pg_partman_bgw,auto_explain";

async fn postgres() -> (ContainerAsync<Postgres>, String) {
    let c = Postgres::default()
        .with_name("ghcr.io/pgmq/pg17-pgmq")
        .with_tag("v1.13.2")
        .with_cmd(["postgres", "-c", PRELOAD])
        .start()
        .await
        .expect("PostgreSQL starts");
    let port = c.get_host_port_ipv4(5432).await.unwrap();
    (
        c,
        format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres"),
    )
}

async fn setting(c: &Client, name: &str) -> String {
    c.query_one("SELECT setting FROM pg_settings WHERE name = $1", &[&name])
        .await
        .unwrap()
        .get(0)
}

/// The run's settings as `ALTER SYSTEM` left them in `postgresql.auto.conf`.
async fn altered(c: &Client) -> i64 {
    c.query_one(
        "SELECT count(*) FROM pg_file_settings
          WHERE name LIKE 'auto_explain.%' OR name = 'pg_stat_statements.track_planning'",
        &[],
    )
    .await
    .unwrap()
    .get(0)
}

async fn marked(c: &Client) -> i64 {
    c.query_one(
        "SELECT count(*) FROM pg_stat_statements WHERE query LIKE '%profiling_marker%'",
        &[],
    )
    .await
    .unwrap()
    .get(0)
}

#[tokio::test]
async fn the_runs_database_setup_sets_reads_and_resets() {
    let (_pg, url) = postgres().await;
    let c = harness::db::connect(&url).await.unwrap();
    c.batch_execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
        .await
        .unwrap();

    let on = Profiling {
        enabled: true,
        auto_explain_ms: 7,
        auto_explain_sample: 0.5,
        ..Profiling::default()
    };
    let off = Profiling::default();

    // 1. a previous run left the extras on; this run's are off: off after its setup
    db::setup(&c, &on).await.unwrap();
    assert_eq!(db::current(&c).await.unwrap(), ("7".into(), "on".into()));
    db::setup(&c, &off).await.unwrap();
    assert_eq!(db::current(&c).await.unwrap(), ("-1".into(), "off".into()));
    // a new session (as the stack's) sees the same
    let other = harness::db::connect(&url).await.unwrap();
    assert_eq!(setting(&other, "auto_explain.log_min_duration").await, "-1");
    assert_eq!(
        setting(&other, "pg_stat_statements.track_planning").await,
        "off"
    );

    // 2. on: the run's values, and the end resets them
    db::setup(&c, &on).await.unwrap();
    assert_eq!(setting(&other, "auto_explain.log_min_duration").await, "7");
    assert_eq!(setting(&other, "auto_explain.sample_rate").await, "0.5");
    assert_eq!(setting(&other, "auto_explain.log_analyze").await, "on");
    assert_eq!(setting(&other, "auto_explain.log_timing").await, "off");
    assert_eq!(
        setting(&other, "auto_explain.log_nested_statements").await,
        "on"
    );
    assert_eq!(
        setting(&other, "pg_stat_statements.track_planning").await,
        "on"
    );
    assert!(altered(&c).await > 0);
    other.batch_execute("SELECT pg_sleep(0.01)").await.unwrap();
    let (top, reset) = db::finish(&c).await;
    reset.unwrap();
    let top = top.unwrap();
    assert!(!top.is_empty() && top.len() <= 20, "{top:?}");
    assert!(top.iter().any(|s| s.query.contains("pg_sleep")), "{top:?}");
    let shares: f64 = top.iter().map(|s| s.share).sum();
    assert!(shares > 0.0 && shares <= 1.0 + 1e-9, "{shares}");
    assert_eq!(db::current(&c).await.unwrap(), ("-1".into(), "off".into()));
    assert_eq!(
        altered(&c).await,
        0,
        "ALTER SYSTEM RESET leaves nothing set"
    );

    // 3. the statements reset empties pg_stat_statements (marked by a column alias: constants
    // are normalised to $1, an alias is kept)
    c.batch_execute("SELECT 1 AS profiling_marker")
        .await
        .unwrap();
    assert!(marked(&c).await > 0);
    db::setup(&c, &off).await.unwrap();
    assert_eq!(marked(&c).await, 0);

    // 4. the sampler's own backend is not counted; the others are, by name
    let mut config: tokio_postgres::Config = url.parse().unwrap();
    config.application_name("worker-h-1");
    let _worker = ledger::db::connect_with(&config).await.unwrap();
    let sampler_conn = harness::db::connect(&url).await.unwrap();
    // close the other harness connections: the sampler's must be the only one left
    drop(c);
    drop(other);
    let mut tries = 0;
    let rows = loop {
        let rows = sampler::sample_activity(&sampler_conn).await.unwrap();
        if !rows.iter().any(|r| r.name == "harness") {
            break rows;
        }
        // a dropped connection's backend leaves shortly after
        tries += 1;
        assert!(
            tries < 200,
            "a harness backend stays besides the sampler's: {rows:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    };
    assert!(rows.iter().any(|r| r.name == "worker-h-1"), "{rows:?}");
    // and the self-exclusion is what leaves it out: the same query without it counts it
    let me: i64 = sampler_conn
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE pid = pg_backend_pid()
                AND application_name = 'harness'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(me, 1);
}

/// Sync-posting, "What is measured": `pg_stat_wal`'s three counters are read by the admin
/// connection (the deployed stack's PostgreSQL 17) and move with writes.
#[tokio::test]
async fn the_wal_counters_are_read_and_move_with_writes() {
    let (_c, url) = postgres().await;
    let admin = harness::db::connect(&url).await.unwrap();
    let before = harness::db::wal_mark(&admin).await.unwrap();
    admin
        .batch_execute(
            "CREATE TABLE wal_probe(n int); INSERT INTO wal_probe SELECT generate_series(1, 1000)",
        )
        .await
        .unwrap();
    // a backend's statistics reach the shared ones when it goes idle, at most once a second
    // (`PGSTAT_MIN_INTERVAL`): negligible against a window of minutes
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    let after = harness::db::wal_mark(&admin).await.unwrap();
    assert!(after.records > before.records, "{before:?} {after:?}");
    assert!(after.bytes > before.bytes, "{before:?} {after:?}");
    assert!(after.syncs >= before.syncs);
}
