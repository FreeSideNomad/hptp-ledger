//! The intake's schema: the ledger's, then reliable-command's, then the command queue.
use reliable_command::queue::Queue;
use reliable_command::schema::{self, OnStart, SchemaError};
use tokio_postgres::Client;

/// The name of the pgmq queue every command goes through.
pub const QUEUE: &str = "ledger_commands";

/// The command queue.
pub fn queue() -> Queue {
    Queue::new(QUEUE).expect("a valid queue name")
}

/// Why [`migrate`] stopped.
#[derive(Debug)]
pub enum MigrateError {
    /// The ledger's migrations failed, or the database has one this version does not know.
    Ledger(ledger::db::MigrateError),
    /// reliable-command's schema or the queue failed.
    Schema(SchemaError),
}

impl std::fmt::Display for MigrateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ledger(e) => write!(f, "{e}"),
            Self::Schema(e) => write!(f, "{e}"),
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

/// The ledger's migrations, reliable-command's (schema `reliable`, pgmq if missing), and the
/// command queue. Safe to run concurrently. A database migrated by a newer ledger is refused.
pub async fn migrate(c: &mut Client) -> Result<(), MigrateError> {
    ledger::db::migrate(c).await?;
    schema::prepare(c, OnStart::Migrate, &[&queue()]).await?;
    Ok(())
}
