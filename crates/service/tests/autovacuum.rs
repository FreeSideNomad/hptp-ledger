//! The profiling runs' autovacuum settings on the two tables that churn: the outbox (ledger
//! migration 0006) and the command queue (`intake::db::queue_autovacuum`, after the queue is
//! created), on a fresh database and on one migrated before them.
mod support;

use std::time::Duration;
use support::{Db, Proc};

/// The settings both tables get, as `pg_class.reloptions` lists them.
const WANT: [&str; 4] = [
    "autovacuum_vacuum_scale_factor=0",
    "autovacuum_vacuum_threshold=1000",
    "autovacuum_vacuum_cost_delay=0",
    "autovacuum_vacuum_insert_scale_factor=0",
];

const TABLES: [&str; 2] = ["public.outbox", "pgmq.q_ledger_commands"];

/// `table`'s reloptions, sorted.
async fn reloptions(db: &Db, table: &str) -> Vec<String> {
    let mut got: Vec<String> = db
        .client
        .query_one(
            "SELECT coalesce(reloptions, '{}') FROM pg_class WHERE oid = $1::text::regclass",
            &[&table],
        )
        .await
        .unwrap()
        .get(0);
    got.sort();
    got
}

fn want() -> Vec<String> {
    let mut w: Vec<String> = WANT.iter().map(|s| s.to_string()).collect();
    w.sort();
    w
}

/// Run `migrate` as a process, as the stack does: it exits 0 within 30 s.
async fn migrate(db: &Db) {
    let mut m = Proc::start("migrate", &[("DATABASE_URL", db.url.clone())]);
    let status = m.wait(Duration::from_secs(30)).await.expect("migrate ends");
    assert!(status.success(), "migrate: {status}; {}", m.stderr());
}

#[tokio::test]
async fn the_outbox_and_the_queue_get_their_autovacuum_settings_fresh_and_existing() {
    // a fresh database, through the `migrate` role
    let db = support::start_empty().await;
    migrate(&db).await;
    for t in TABLES {
        assert_eq!(reloptions(&db, t).await, want(), "{t} on a fresh database");
    }

    // a database migrated before them: 0006 not applied, the queue without its settings
    db.client
        .batch_execute(
            "DELETE FROM schema_migration WHERE name = '0006_outbox_autovacuum';
             ALTER TABLE outbox RESET (autovacuum_vacuum_scale_factor,
                 autovacuum_vacuum_threshold, autovacuum_vacuum_cost_delay,
                 autovacuum_vacuum_insert_scale_factor);
             ALTER TABLE pgmq.q_ledger_commands RESET (autovacuum_vacuum_scale_factor,
                 autovacuum_vacuum_threshold, autovacuum_vacuum_cost_delay,
                 autovacuum_vacuum_insert_scale_factor);",
        )
        .await
        .unwrap();
    for t in TABLES {
        assert!(reloptions(&db, t).await.is_empty(), "{t} reset");
    }
    migrate(&db).await;
    for t in TABLES {
        assert_eq!(
            reloptions(&db, t).await,
            want(),
            "{t} on an existing database"
        );
    }
    // and again: nothing changes
    migrate(&db).await;
    for t in TABLES {
        assert_eq!(
            reloptions(&db, t).await,
            want(),
            "{t} after a second migrate"
        );
    }
}
