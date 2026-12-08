//! Connecting and migrating.
use tokio_postgres::{Client, Config, NoTls};

const MIGRATIONS: &[(&str, &str)] = &[
    ("0001_ledger", include_str!("../migrations/0001_ledger.sql")),
    (
        "0002_outbox_cdc",
        include_str!("../migrations/0002_outbox_cdc.sql"),
    ),
    (
        "0003_event_chain",
        include_str!("../migrations/0003_event_chain.sql"),
    ),
    (
        "0004_failed_through",
        include_str!("../migrations/0004_failed_through.sql"),
    ),
];

/// A connection with ISO dates and UTC, its driver task spawned on the current runtime.
pub async fn connect(url: &str) -> Result<Client, tokio_postgres::Error> {
    connect_with(&url.parse()?).await
}

/// [`connect`] with settings beyond the URL's (timeouts, keepalives).
pub async fn connect_with(config: &Config) -> Result<Client, tokio_postgres::Error> {
    let (client, connection) = config.connect(NoTls).await?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            tracing::warn!("connection closed: {e}");
        }
    });
    client
        .batch_execute("SET DateStyle = ISO; SET TimeZone = 'UTC'")
        .await?;
    Ok(client)
}

/// The advisory lock key that serialises migrations.
const MIGRATION_LOCK: i64 = 0x6c65_6467_6572; // "ledger"

/// Apply the migrations not applied yet, each in its own transaction. Safe to run concurrently:
/// each transaction first takes an advisory lock, so the bookkeeping table is created once.
pub async fn migrate(c: &mut Client) -> Result<(), tokio_postgres::Error> {
    for (name, sql) in MIGRATIONS {
        let tx = c.transaction().await?;
        tx.execute("SELECT pg_advisory_xact_lock($1)", &[&MIGRATION_LOCK])
            .await?;
        tx.batch_execute(
            "CREATE TABLE IF NOT EXISTS schema_migration (
                 name text PRIMARY KEY,
                 applied_at timestamptz NOT NULL DEFAULT clock_timestamp())",
        )
        .await?;
        let applied = tx
            .query_opt("SELECT 1 FROM schema_migration WHERE name = $1", &[name])
            .await?
            .is_some();
        if !applied {
            tx.batch_execute(sql).await?;
            tx.execute("INSERT INTO schema_migration (name) VALUES ($1)", &[name])
                .await?;
        }
        tx.commit().await?;
    }
    Ok(())
}
