//! The ledger as a [`reliable_command`] handler: run each command, and say which failures are
//! worth retrying.
use crate::answer::Decided;
use crate::command::Command;
use jiff::Timestamp;
use ledger::LedgerError;
use ledger::clock::Clock;
use ledger::commands::{self, Outcome, Posting};
use ledger::open;
use ledger::prepared::Prepared;
use ledger::store::Stamps;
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
        stamps: Stamps,
    ) -> Result<Option<Outcome>, LedgerError> {
        self.execute_with(c, &Prepared::off(), cmd, stamps).await
    }

    /// [`LedgerHandler::execute`] through `prep`, `c`'s statement cache
    /// (`PREPARED_STATEMENTS`).
    pub async fn execute_with(
        &self,
        c: &mut Client,
        prep: &Prepared,
        cmd: &Command,
        stamps: Stamps,
    ) -> Result<Option<Outcome>, LedgerError> {
        self.decide(c, prep, cmd, stamps)
            .await
            .map(|decided| match decided {
                Decided::Opened(_) => None,
                Decided::Posting(outcome) => Some(outcome),
            })
    }

    /// Run one command and return the ledger's raw result, for [`crate::answer::answer`]: an
    /// opening's `Opened`, a posting's `Outcome` (a rejection and an account under repair
    /// are outcomes), or the ledger's error. A posting is decided with `accepted_on: None`,
    /// whatever the command carries: its accepted day is the business date on which it is
    /// decided. This is what a mechanism that answers calls; [`Handler::handle`] classifies the
    /// same result for the workers' retries.
    pub async fn decide(
        &self,
        c: &mut Client,
        prep: &Prepared,
        cmd: &Command,
        stamps: Stamps,
    ) -> Result<Decided, LedgerError> {
        match cmd {
            Command::Open(o) => open::open_account_with(c, prep, &self.rt, self.clock, o, stamps)
                .await
                .map(Decided::Opened),
            Command::Post(p) => {
                let p = Posting {
                    accepted_on: None,
                    ..p.clone()
                };
                commands::post_with(c, prep, &self.rt, self.clock, &p, stamps)
                    .await
                    .map(Decided::Posting)
            }
        }
    }
}

/// The stamps of a queued body: its `accepted_at` (microseconds since the epoch, put there by
/// the intake) and `handled_at`, when the handler began. A body without a valid `accepted_at`
/// (queued by an older api, or by hand) gets [`Stamps::NONE`], and so no headers.
pub fn stamps_of(body: &Value, handled_at: Timestamp) -> Stamps {
    let accepted_at = body
        .get("accepted_at")
        .and_then(Value::as_i64)
        .filter(|us| *us != 0)
        .and_then(|us| Timestamp::from_microsecond(us).ok());
    match accepted_at {
        Some(a) => Stamps {
            accepted_at: Some(a),
            handled_at: Some(handled_at),
        },
        None => Stamps::NONE,
    }
}

impl LedgerHandler {
    /// [`Handler::handle`]'s result, with the posting's outcome when it got that far (for
    /// telling a rejection from an acceptance, which both end `Ok`).
    pub async fn handle_detailed(
        &self,
        c: &mut Client,
        body: &Value,
    ) -> (Result<(), Failure>, Option<Outcome>) {
        self.handle_detailed_with(c, &Prepared::off(), body).await
    }

    /// [`LedgerHandler::handle_detailed`] through `prep`, `c`'s statement cache.
    pub async fn handle_detailed_with(
        &self,
        c: &mut Client,
        prep: &Prepared,
        body: &Value,
    ) -> (Result<(), Failure>, Option<Outcome>) {
        self.handle_detailed_at(c, prep, body, Timestamp::now())
            .await
    }

    /// [`LedgerHandler::handle_detailed_with`] for a handler that began at `handled_at`: the
    /// event's `handled_at` stamp (the worker's `queue_wait` is read from the same instant).
    pub async fn handle_detailed_at(
        &self,
        c: &mut Client,
        prep: &Prepared,
        body: &Value,
        handled_at: Timestamp,
    ) -> (Result<(), Failure>, Option<Outcome>) {
        let cmd: Command = match serde_json::from_value(body.clone()) {
            Ok(cmd) => cmd,
            Err(e) => {
                return (
                    Err(Failure::Permanent(format!("malformed command: {e}"))),
                    None,
                );
            }
        };
        let result = self
            .execute_with(c, prep, &cmd, stamps_of(body, handled_at))
            .await;
        (classify(&result), result.ok().flatten())
    }
}

impl Handler for LedgerHandler {
    async fn handle(&self, c: &mut Client, body: &Value) -> Result<(), Failure> {
        self.handle_detailed(c, body).await.0
    }

    /// A cancelled posting gets a `transaction_rejected` event (reason
    /// `cancelled_by_operator`). A cancelled opening has no account to tell: nothing; its
    /// message is deleted. That does not stop a copy of it still queued, or a worker that read
    /// it and stalled, from opening the account later, and it may have run already: before
    /// telling the client, the operator looks the account up by the `txn_id` that
    /// `account_opened` carries (an accepted gap, code review of plan 3b, round 3).
    async fn cancelled(&self, tx: &Transaction<'_>, body: &Value) -> Result<(), String> {
        match serde_json::from_value::<Command>(body.clone()) {
            Ok(Command::Post(p)) => commands::cancel(tx, self.clock, &p)
                .await
                .map(|_| ())
                .map_err(|e| e.to_string()),
            Ok(Command::Open(_)) | Err(_) => Ok(()),
        }
    }
}
