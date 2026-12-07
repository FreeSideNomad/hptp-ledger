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

/// The ledger's migrations, reliable-command's (schema `reliable`, pgmq if missing), and the
/// command queue. Safe to run concurrently.
pub async fn migrate(c: &mut Client) -> Result<(), SchemaError> {
    ledger::db::migrate(c).await?;
    schema::prepare(c, OnStart::Migrate, &[&queue()]).await?;
    Ok(())
}
