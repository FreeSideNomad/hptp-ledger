//! The batch tables, indexes and queue (batch intake spec, "Storage").
mod support;

use intake::db;

async fn names(c: &tokio_postgres::Client, sql: &str) -> Vec<String> {
    let mut v: Vec<String> = c
        .query(sql, &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    v.sort();
    v
}

#[tokio::test]
async fn the_batch_tables_indexes_and_queue_exist_after_migrate() {
    let mut db = support::start().await;
    let tables = names(
        &db.client,
        "SELECT table_name::text FROM information_schema.tables
          WHERE table_schema = 'public' AND table_name LIKE 'batch%'",
    )
    .await;
    assert_eq!(
        tables,
        [
            "batch_failed_accounts",
            "batch_line",
            "batch_partition",
            "batches"
        ]
    );
    let indexes = names(
        &db.client,
        "SELECT indexdef FROM pg_indexes WHERE tablename = 'batch_line'",
    )
    .await;
    let joined = indexes.join("\n");
    assert!(
        joined.contains(
            "UNIQUE INDEX batch_line_txn ON public.batch_line USING btree (batch_id, txn_id)"
        ),
        "{joined}"
    );
    assert!(
        joined.contains(
            "INDEX batch_line_status ON public.batch_line USING btree (batch_id, status)"
        ),
        "{joined}"
    );
    assert!(joined.contains("INDEX batch_line_pending ON public.batch_line USING btree (batch_id, partition, line) WHERE (status IS NULL)"), "{joined}");
    let failed_passes_default: String = db
        .client
        .query_one(
            "SELECT column_default FROM information_schema.columns
              WHERE table_name = 'batch_partition' AND column_name = 'failed_passes'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(failed_passes_default, "0");
    let line_columns = names(
        &db.client,
        "SELECT column_name::text FROM information_schema.columns WHERE table_name = 'batch_line'",
    )
    .await;
    assert!(
        !line_columns.contains(&"panics".to_string()),
        "{line_columns:?}"
    );
    let states: String = db
        .client
        .query_one(
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint
              WHERE conrelid = 'batch_partition'::regclass AND contype = 'c' AND conname LIKE '%state%'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(states.contains("'parked'"), "{states}");
    let queues = names(
        &db.client,
        "SELECT queue_name::text FROM pgmq.list_queues()",
    )
    .await;
    assert!(queues.contains(&db::BATCH_QUEUE.to_string()), "{queues:?}");
    assert!(db::batch_queue().has_fifo_index(&db.client).await.unwrap());
    // again: nothing changes, nothing fails
    db::migrate(&mut db.client).await.unwrap();
}
