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
    assert_eq!(applied, 4);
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
        assert_eq!(applied, 4);
    }
}
