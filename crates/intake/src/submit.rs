//! Check a command and queue it: the checks the HTTP API makes before answering 202.
use crate::command::Command;
use crate::db;
use ledger::commands;
use tokio_postgres::GenericClient;

/// Why a command was not queued.
#[derive(Debug)]
pub enum SubmitError {
    /// The command's syntax or values are wrong; nothing was queued.
    Invalid(Vec<String>),
    UnknownAccount(i64),
    UnknownTransit(i32),
    /// The `txn_id` already ran as a different command.
    Conflict(uuid::Uuid),
    Db(tokio_postgres::Error),
}

impl From<tokio_postgres::Error> for SubmitError {
    fn from(e: tokio_postgres::Error) -> Self {
        SubmitError::Db(e)
    }
}

/// Check a command and queue it at the end of its FIFO group: its syntax and values, that its
/// account (or, for an opening, its transit) exists, and that its `txn_id` did not already run
/// as a different command. Returns the pgmq message id.
///
/// Two different commands sent with one `txn_id` before either runs both pass; the second then
/// fails in the ledger and is parked in the TSQ for an operator.
pub async fn submit(c: &impl GenericClient, cmd: &Command) -> Result<i64, SubmitError> {
    let problems = cmd.problems();
    if !problems.is_empty() {
        return Err(SubmitError::Invalid(problems));
    }
    let (exists, canonical) = match cmd {
        Command::Open(o) => (
            c.query_opt("SELECT 1 FROM transit WHERE id = $1", &[&o.transit_id])
                .await?,
            serde_json::to_value(o).expect("a command serialises"),
        ),
        Command::Post(p) => (
            c.query_opt("SELECT 1 FROM account WHERE id = $1", &[&p.account_id])
                .await?,
            commands::canonical(p),
        ),
    };
    if exists.is_none() {
        return Err(match cmd {
            Command::Open(o) => SubmitError::UnknownTransit(o.transit_id),
            Command::Post(p) => SubmitError::UnknownAccount(p.account_id),
        });
    }
    let stored = c
        .query_opt(
            "SELECT command FROM command_outcome WHERE txn_id = $1",
            &[&cmd.txn_id()],
        )
        .await?;
    if stored.is_some_and(|r| r.get::<_, serde_json::Value>(0) != canonical) {
        return Err(SubmitError::Conflict(cmd.txn_id()));
    }
    let body = serde_json::to_value(cmd).expect("a command serialises");
    Ok(db::queue().send(c, &body, &cmd.fifo_group()).await?)
}
