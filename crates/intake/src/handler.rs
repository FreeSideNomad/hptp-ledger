//! The ledger as a [`reliable_command`] handler: run each command, and say which failures are
//! worth retrying.
use crate::command::Command;
use ledger::LedgerError;
use ledger::clock::Clock;
use ledger::commands::{self, Outcome};
use ledger::{open, store};
use reliable_command::worker::{Failure, Handler};
use serde_json::Value;
use tokio_postgres::{Client, Transaction};
use transaction_rules::AccountTypeRuntime;

/// Runs commands through the ledger.
pub struct LedgerHandler {
    pub rt: AccountTypeRuntime,
    pub clock: Clock,
}

/// What a command's result means for its message.
///
/// - Finished (accepted, rejected by a business rule, opened): done; the event is the result.
/// - The account is under repair: parked; the account's later commands wait for the repair.
/// - A transient database error, or a clock not yet set: retried.
/// - Anything else (another database error, the engine, an unknown account or time zone, a
///   `txn_id` used for another command): parked.
pub fn classify(result: &Result<Option<Outcome>, LedgerError>) -> Result<(), Failure> {
    match result {
        Ok(Some(Outcome::UnderRepair { day })) => Err(Failure::Permanent(format!(
            "account_under_repair: day-end failed for {day}"
        ))),
        Ok(_) => Ok(()),
        Err(LedgerError::Db(e)) if reliable_command::is_transient(e) => {
            Err(Failure::Transient(format!("database: {e}")))
        }
        Err(e @ LedgerError::Clock(_)) => Err(Failure::Transient(e.to_string())),
        Err(e) => Err(Failure::Permanent(e.to_string())),
    }
}

impl LedgerHandler {
    /// Run one command: the posting's outcome, or `None` for an opening.
    pub async fn execute(
        &self,
        c: &mut Client,
        cmd: &Command,
    ) -> Result<Option<Outcome>, LedgerError> {
        match cmd {
            Command::Open(o) => open::open_account(c, &self.rt, self.clock, o)
                .await
                .map(|_| None),
            Command::Post(p) => commands::post(c, &self.rt, self.clock, p).await.map(Some),
        }
    }
}

impl Handler for LedgerHandler {
    async fn handle(&self, c: &mut Client, body: &Value) -> Result<(), Failure> {
        let cmd: Command = serde_json::from_value(body.clone())
            .map_err(|e| Failure::Permanent(format!("malformed command: {e}")))?;
        classify(&self.execute(c, &cmd).await)
    }

    /// A cancelled posting gets a `transaction_rejected` event (reason
    /// `cancelled_by_operator`). A cancelled opening has no account to tell: nothing, unless
    /// this opening ran after all (its worker lost the message afterwards): then the cancel is
    /// refused. An opening whose `txn_id` belongs to another command never ran: cancelled.
    async fn cancelled(&self, tx: &Transaction<'_>, body: &Value) -> Result<(), String> {
        match serde_json::from_value::<Command>(body.clone()) {
            Ok(Command::Post(p)) => commands::cancel(tx, self.clock, &p)
                .await
                .map(|_| ())
                .map_err(|e| e.to_string()),
            Ok(Command::Open(o)) => {
                store::lock_command(tx, o.txn_id)
                    .await
                    .map_err(|e| e.to_string())?;
                let stored = store::outcome(tx, o.txn_id)
                    .await
                    .map_err(|e| e.to_string())?;
                let this = serde_json::to_value(&o).map_err(|e| e.to_string())?;
                match stored {
                    Some((command, outcome)) if command == this => {
                        Err(format!("already opened account {}", outcome["account_id"]))
                    }
                    _ => Ok(()),
                }
            }
            Err(_) => Ok(()),
        }
    }
}
