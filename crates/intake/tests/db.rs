//! The intake's schema: the ledger's migrations, reliable-command's, and the batch queue.
mod support;

#[tokio::test]
async fn migrate_creates_the_batch_queue_and_no_command_queue() {
    let mut db = support::start().await;
    let queues: Vec<String> = db
        .client
        .query(
            "SELECT queue_name::text FROM pgmq.list_queues() ORDER BY 1",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(queues, vec!["batch".to_string()]);
    assert!(
        intake::db::batch_queue()
            .has_fifo_index(&db.client)
            .await
            .unwrap()
    );
    intake::db::migrate(&mut db.client).await.unwrap();
}

#[tokio::test]
async fn migrations_run_at_once_from_eight_connections_on_a_fresh_database() {
    let db = support::start().await;
    db.client
        .batch_execute("CREATE DATABASE fresh")
        .await
        .unwrap();
    let url = format!("{}fresh", db.url.trim_end_matches("postgres"));
    let mut clients = Vec::new();
    for _ in 0..8 {
        clients.push(ledger::db::connect(&url).await.unwrap());
    }
    let runs: Vec<_> = clients
        .into_iter()
        .map(|mut c| tokio::spawn(async move { intake::db::migrate(&mut c).await }))
        .collect();
    for run in runs {
        run.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn migrate_refuses_a_migration_the_ledger_does_not_know() {
    let mut db = support::start().await;
    db.client
        .execute(
            "INSERT INTO schema_migration (name) VALUES ('9999_future')",
            &[],
        )
        .await
        .unwrap();
    let err = intake::db::migrate(&mut db.client).await.unwrap_err();
    match &err {
        intake::db::MigrateError::Ledger(ledger::db::MigrateError::Unknown(names)) => {
            assert_eq!(names, &["9999_future"])
        }
        other => panic!("{other:?}"),
    }
    assert!(err.to_string().contains("9999_future"), "{err}");
}
