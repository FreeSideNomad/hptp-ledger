//! The intake's schema: the ledger's, then reliable-command's, then the command and batch
//! queues.
use reliable_command::queue::Queue;
use reliable_command::schema::{self, OnStart, SchemaError};
use tokio_postgres::Client;

/// The name of the pgmq queue every command goes through.
pub const QUEUE: &str = "ledger_commands";

/// The command queue.
pub fn queue() -> Queue {
    Queue::new(QUEUE).expect("a valid queue name")
}

/// The pgmq queue of batch work: one message `{batch_id, partition}` per partition of a batch,
/// on FIFO group `batch:{partition}` (batch intake spec, "Upload", step 3).
pub const BATCH_QUEUE: &str = "batch";

/// The batch queue.
pub fn batch_queue() -> Queue {
    Queue::new(BATCH_QUEUE).expect("a valid queue name")
}

/// Why [`migrate`] stopped.
#[derive(Debug)]
pub enum MigrateError {
    /// The ledger's migrations failed, or the database has one this version does not know.
    Ledger(ledger::db::MigrateError),
    /// reliable-command's schema or the queue failed.
    Schema(SchemaError),
    /// The queue's autovacuum settings failed ([`queue_autovacuum`]).
    Queue(tokio_postgres::Error),
}

impl std::fmt::Display for MigrateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ledger(e) => write!(f, "{e}"),
            Self::Schema(e) => write!(f, "{e}"),
            Self::Queue(e) => write!(f, "the queue's autovacuum settings: {e}"),
        }
    }
}

impl std::error::Error for MigrateError {}

impl From<ledger::db::MigrateError> for MigrateError {
    fn from(e: ledger::db::MigrateError) -> Self {
        Self::Ledger(e)
    }
}

impl From<SchemaError> for MigrateError {
    fn from(e: SchemaError) -> Self {
        Self::Schema(e)
    }
}

/// The command queue's autovacuum settings (the profiling runs; the outbox gets the same in
/// ledger migration 0006): vacuum after every 1,000 dead or inserted rows, not a share of the
/// table, and without the cost delay. Idempotent. Applied after the queue is created, which
/// happens after the ledger's migrations, so not a migration of its own.
pub fn queue_autovacuum() -> String {
    format!(
        "ALTER TABLE pgmq.q_{QUEUE} SET (
             autovacuum_vacuum_scale_factor = 0,
             autovacuum_vacuum_threshold = 1000,
             autovacuum_vacuum_cost_delay = 0,
             autovacuum_vacuum_insert_scale_factor = 0
         )"
    )
}

/// The ledger's migrations, reliable-command's (schema `reliable`, pgmq if missing), the
/// command queue, and the queue's autovacuum settings ([`queue_autovacuum`]). Safe to run
/// concurrently. A database migrated by a newer ledger is refused.
pub async fn migrate(c: &mut Client) -> Result<(), MigrateError> {
    ledger::db::migrate(c).await?;
    schema::prepare(c, OnStart::Migrate, &[&queue(), &batch_queue()]).await?;
    c.batch_execute(&queue_autovacuum())
        .await
        .map_err(MigrateError::Queue)?;
    Ok(())
}
