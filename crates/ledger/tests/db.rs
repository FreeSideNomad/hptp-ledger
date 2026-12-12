mod support;

#[tokio::test]
async fn migrate_creates_the_tables_and_runs_again_without_change() {
    let mut db = support::start().await;
    ledger::db::migrate(&mut db.client).await.unwrap();
    let tables: Vec<String> = db
        .client
        .query(
            "SELECT table_name::text FROM information_schema.tables
             WHERE table_schema = 'public' ORDER BY table_name",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(
        tables,
        [
            "account",
            "batch_failed_accounts",
            "batch_line",
            "batch_partition",
            "batches",
            "command_outcome",
            "ledger_entry",
            "outbox",
            "platform_clock",
            "schema_migration",
            "transit"
        ]
    );
    let applied: i64 = db
        .client
        .query_one("SELECT count(*) FROM schema_migration", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(applied, 9);
}

#[tokio::test]
async fn an_account_cannot_be_flagged_and_hold_a_pending_day_end() {
    let db = support::start().await;
    let err = db
        .client
        .execute(
            "INSERT INTO account (transit_id, product, product_version, opened_on, open_day,
                                  engine_state, pending, version, day_end_failed)
             VALUES (1, 'p', 2, '2027-01-01', '2027-01-01', '{}', '{}', 0, '2027-01-01')",
            &[],
        )
        .await
        .unwrap_err();
    assert_eq!(
        err.code(),
        Some(&tokio_postgres::error::SqlState::CHECK_VIOLATION),
        "{err:?}"
    );
}

#[tokio::test]
async fn migrations_run_at_once_from_eight_connections_on_a_fresh_database() {
    let db = support::start().await;
    for round in 0..3 {
        db.client
            .batch_execute(&format!("CREATE DATABASE fresh{round}"))
            .await
            .unwrap();
        let url = format!("{}fresh{round}", db.url.trim_end_matches("postgres"));
        let mut clients = Vec::new();
        for _ in 0..8 {
            clients.push(ledger::db::connect(&url).await.unwrap());
        }
        let runs: Vec<_> = clients
            .into_iter()
            .map(|mut c| tokio::spawn(async move { ledger::db::migrate(&mut c).await }))
            .collect();
        for run in runs {
            run.await.unwrap().unwrap();
        }
        let c = ledger::db::connect(&url).await.unwrap();
        let applied: i64 = c
            .query_one("SELECT count(*) FROM schema_migration", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(applied, 9);
    }
}

const MIGRATION_NAMES: [&str; 9] = [
    "0001_ledger",
    "0002_outbox_cdc",
    "0003_event_chain",
    "0004_failed_through",
    "0005_outbox_stamps",
    "0006_outbox_autovacuum",
    "0007_account_booking",
    "0008_batch",
    "0009_batch_order",
];

#[tokio::test]
async fn check_on_an_empty_database_reports_every_migration_missing() {
    let db = support::start().await;
    db.client
        .batch_execute("CREATE DATABASE empty_one")
        .await
        .unwrap();
    let url = format!("{}empty_one", db.url.trim_end_matches("postgres"));
    let c = ledger::db::connect(&url).await.unwrap();
    let state = ledger::db::check(&c).await.unwrap();
    assert_eq!(state.missing, MIGRATION_NAMES);
    assert!(state.unknown.is_empty());
}

#[tokio::test]
async fn check_after_migrate_finds_nothing_missing_or_unknown() {
    let db = support::start().await;
    let state = ledger::db::check(&db.client).await.unwrap();
    assert!(state.missing.is_empty(), "{:?}", state.missing);
    assert!(state.unknown.is_empty(), "{:?}", state.unknown);
}

#[tokio::test]
async fn an_unknown_migration_is_reported_and_migrate_refuses_it_applying_nothing() {
    let mut db = support::start().await;
    db.client
        .execute(
            "INSERT INTO schema_migration (name) VALUES ('9999_future')",
            &[],
        )
        .await
        .unwrap();
    let state = ledger::db::check(&db.client).await.unwrap();
    assert!(state.missing.is_empty());
    assert_eq!(state.unknown, ["9999_future"]);

    // a database that also lacks one of ours: migrate must apply nothing
    db.client
        .execute(
            "DELETE FROM schema_migration WHERE name = '0004_failed_through'",
            &[],
        )
        .await
        .unwrap();
    let before = count(&db.client).await;
    let err = ledger::db::migrate(&mut db.client).await.unwrap_err();
    match &err {
        ledger::db::MigrateError::Unknown(names) => assert_eq!(names, &["9999_future"]),
        other => panic!("{other:?}"),
    }
    assert!(err.to_string().contains("9999_future"), "{err}");
    assert_eq!(count(&db.client).await, before);
}

async fn count(c: &tokio_postgres::Client) -> i64 {
    c.query_one("SELECT count(*) FROM schema_migration", &[])
        .await
        .unwrap()
        .get(0)
}

/// Recon reads a day's postings and the postings after a date per account, by index (plan 9b).
#[tokio::test]
async fn migrations_add_the_account_booking_index() {
    let db = support::start().await;
    let def: String = db
        .client
        .query_one(
            "SELECT indexdef FROM pg_indexes WHERE indexname = 'ledger_entry_account_booking'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(def.contains("(account_id, booking_date)"), "{def}");
}

#[tokio::test]
async fn the_outbox_has_its_autovacuum_settings() {
    let db = support::start().await;
    let opts: Vec<String> = db
        .client
        .query_one(
            "SELECT reloptions FROM pg_class WHERE oid = 'public.outbox'::regclass",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    let mut opts = opts;
    opts.sort();
    assert_eq!(
        opts,
        vec![
            "autovacuum_vacuum_cost_delay=0",
            "autovacuum_vacuum_insert_scale_factor=0",
            "autovacuum_vacuum_scale_factor=0",
            "autovacuum_vacuum_threshold=1000",
        ]
    );
}
