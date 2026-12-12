//! Connecting and migrating.
use tokio_postgres::{Client, Config, GenericClient, NoTls};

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
    (
        "0005_outbox_stamps",
        include_str!("../migrations/0005_outbox_stamps.sql"),
    ),
    (
        "0006_outbox_autovacuum",
        include_str!("../migrations/0006_outbox_autovacuum.sql"),
    ),
    (
        "0007_account_booking",
        include_str!("../migrations/0007_account_booking.sql"),
    ),
    ("0008_batch", include_str!("../migrations/0008_batch.sql")),
    (
        "0009_batch_order",
        include_str!("../migrations/0009_batch_order.sql"),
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

/// The advisory lock key that serialises migrations. Public so that other session locks on the
/// ledger's database (recon's) can be shown not to collide with it.
pub const MIGRATION_LOCK: i64 = 0x6c65_6467_6572; // "ledger"

/// Which of the ledger's migrations a database lacks, and which it has that this binary
/// does not know (it was migrated by a newer one).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaState {
    /// Names in the binary's list that `schema_migration` lacks.
    pub missing: Vec<&'static str>,
    /// Names in `schema_migration` that the binary's list lacks.
    pub unknown: Vec<String>,
}

/// Compare the database's `schema_migration` with this binary's migrations. A database without
/// the table has every migration missing: the catalog is asked first, so a role that cannot
/// read the table, or a database that has none, does not error.
pub async fn check(c: &impl GenericClient) -> Result<SchemaState, tokio_postgres::Error> {
    let exists: bool = c
        .query_one(
            "SELECT to_regclass('public.schema_migration') IS NOT NULL",
            &[],
        )
        .await?
        .get(0);
    let applied: Vec<String> = if exists {
        c.query("SELECT name FROM schema_migration", &[])
            .await?
            .iter()
            .map(|r| r.get(0))
            .collect()
    } else {
        Vec::new()
    };
    let missing = MIGRATIONS
        .iter()
        .map(|(name, _)| *name)
        .filter(|name| !applied.iter().any(|a| a == name))
        .collect();
    let mut unknown: Vec<String> = applied
        .into_iter()
        .filter(|a| !MIGRATIONS.iter().any(|(name, _)| name == a))
        .collect();
    unknown.sort();
    Ok(SchemaState { missing, unknown })
}

/// Why [`migrate`] stopped.
#[derive(Debug)]
pub enum MigrateError {
    /// The database failed.
    Db(tokio_postgres::Error),
    /// The database has migrations this binary does not know: it is newer. Nothing was applied.
    Unknown(Vec<String>),
}

impl std::fmt::Display for MigrateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Db(e) => write!(f, "{e}"),
            Self::Unknown(names) => write!(
                f,
                "the database has migrations this version does not know: {}",
                names.join(", ")
            ),
        }
    }
}

impl std::error::Error for MigrateError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Db(e) => Some(e),
            Self::Unknown(_) => None,
        }
    }
}

impl From<tokio_postgres::Error> for MigrateError {
    fn from(e: tokio_postgres::Error) -> Self {
        Self::Db(e)
    }
}

/// Apply the migrations not applied yet, each in its own transaction. Safe to run concurrently:
/// each transaction first takes an advisory lock, so the bookkeeping table is created once.
/// A database with a migration this binary does not know is refused, with nothing applied.
pub async fn migrate(c: &mut Client) -> Result<(), MigrateError> {
    for (i, (name, sql)) in MIGRATIONS.iter().enumerate() {
        let tx = c.transaction().await?;
        tx.execute("SELECT pg_advisory_xact_lock($1)", &[&MIGRATION_LOCK])
            .await?;
        if i == 0 {
            let state = check(&tx).await?;
            if !state.unknown.is_empty() {
                return Err(MigrateError::Unknown(state.unknown));
            }
        }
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
