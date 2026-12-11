//! Check a command and queue it: the checks the HTTP API makes before answering 202.
use crate::answer::Decided;
use crate::command::Command;
use crate::db;
use jiff::Timestamp;
use ledger::LedgerError;
use ledger::commands;
use ledger::prepared::Prepared;
use std::time::Instant;
use tokio_postgres::{GenericClient, Row, types::ToSql};

/// The intake's statements, as sent (the harness's profiling report matches
/// `pg_stat_statements` on these texts): an opening's transit check,
pub const TRANSIT_LOOKUP: &str = "SELECT 1 FROM transit WHERE id = $1";
/// a posting's account and time zone,
pub const ACCOUNT_LOOKUP: &str =
    "SELECT t.time_zone FROM account a JOIN transit t ON t.id = a.transit_id
                     WHERE a.id = $1";
/// and the stored outcome and command of a `txn_id`. The columns are in this order so that the
/// text differs from the ledger's own (`store::outcome`, `SELECT command, outcome ...`):
/// `pg_stat_statements` then keeps the api's and the workers' lookups apart, and the profiling
/// report matches the api's by its text.
pub const OUTCOME_LOOKUP: &str = "SELECT outcome, command FROM command_outcome WHERE txn_id = $1";

/// Run `fut`, recording its time under api stage `stage`.
async fn timed<T>(stage: &'static str, fut: impl Future<Output = T>) -> T {
    let t0 = Instant::now();
    let out = fut.await;
    stages::record(stages::API_STAGE, stage, t0.elapsed());
    out
}

/// The intake's one way to run a statement: prepare it, then execute it, each timed into
/// `hptp_api_stage_seconds` as `prepare` and `execute` (the same two round trips as passing the
/// `&str` to `query`, split). The statement cache `p` replaces the prepare here, and nowhere
/// else: on a hit nothing is prepared and no `prepare` is recorded. With `p` off every call
/// prepares, as before.
async fn query(
    c: &impl GenericClient,
    p: &Prepared,
    sql: &'static str,
    params: &[&(dyn ToSql + Sync)],
) -> Result<Vec<Row>, tokio_postgres::Error> {
    let stmt = match p.cached(sql) {
        Some(stmt) => stmt,
        None => timed("prepare", p.prepare(c, sql)).await?,
    };
    timed("execute", c.query(&stmt, params)).await
}

/// [`query`] for at most one row.
async fn query_opt(
    c: &impl GenericClient,
    p: &Prepared,
    sql: &'static str,
    params: &[&(dyn ToSql + Sync)],
) -> Result<Option<Row>, tokio_postgres::Error> {
    Ok(query(c, p, sql, params).await?.into_iter().next())
}

/// Why a command was not queued.
#[derive(Debug)]
pub enum SubmitError {
    /// The command's syntax or values are wrong; nothing was queued.
    Invalid(Vec<String>),
    UnknownAccount(i64),
    UnknownTransit(i32),
    /// The `txn_id` has a recorded outcome for a different command.
    Conflict(uuid::Uuid),
    Db(tokio_postgres::Error),
    /// The stored outcome of the `txn_id` does not decode.
    Stored(String),
}

impl From<tokio_postgres::Error> for SubmitError {
    fn from(e: tokio_postgres::Error) -> Self {
        SubmitError::Db(e)
    }
}

impl SubmitError {
    /// The ledger's error for it, which [`crate::answer::answer`] turns into an answer.
    pub fn into_ledger(self) -> LedgerError {
        match self {
            SubmitError::Invalid(p) => LedgerError::Engine(format!("invalid command: {p:?}")),
            SubmitError::UnknownAccount(id) => LedgerError::NotFound(format!("account {id}")),
            SubmitError::UnknownTransit(id) => LedgerError::NotFound(format!("transit {id}")),
            SubmitError::Conflict(id) => {
                LedgerError::Conflict(format!("{id} was a different command"))
            }
            SubmitError::Db(e) => LedgerError::Db(e),
            SubmitError::Stored(m) => LedgerError::Engine(m),
        }
    }
}

/// What [`check_with`] found.
#[derive(Debug, Clone, PartialEq)]
pub enum Checked {
    /// No outcome is stored for the `txn_id`, and the account (or transit) exists: queue it.
    New,
    /// The same command already ran: this is its outcome, to answer with. Nothing is queued.
    Stored(Decided),
}

/// Check a command before it is queued, in the ledger's order (`post_with`: the stored outcome,
/// then the account): its syntax and values; then the `txn_id`'s stored outcome, which is
/// [`Checked::Stored`] for the same command and [`SubmitError::Conflict`] for a different one,
/// whether or not the account exists; then that the account (or, for an opening, the transit)
/// exists. It reads no clock: the posting's accepted day is the day it is decided.
pub async fn check_with(
    c: &impl GenericClient,
    prep: &Prepared,
    cmd: &Command,
) -> Result<Checked, SubmitError> {
    let problems = cmd.problems();
    if !problems.is_empty() {
        return Err(SubmitError::Invalid(problems));
    }
    let canonical = match cmd {
        Command::Open(o) => serde_json::to_value(o).expect("a command serialises"),
        Command::Post(p) => commands::canonical(p),
    };
    if let Some(row) = query_opt(c, prep, OUTCOME_LOOKUP, &[&cmd.txn_id()]).await? {
        if row.get::<_, serde_json::Value>(1) != canonical {
            return Err(SubmitError::Conflict(cmd.txn_id()));
        }
        let outcome: serde_json::Value = row.get(0);
        let stored = |e: serde_json::Error| {
            SubmitError::Stored(format!("the stored outcome of {}: {e}", cmd.txn_id()))
        };
        return Ok(Checked::Stored(match cmd {
            Command::Open(_) => Decided::Opened(serde_json::from_value(outcome).map_err(stored)?),
            Command::Post(_) => Decided::Posting(serde_json::from_value(outcome).map_err(stored)?),
        }));
    }
    match cmd {
        Command::Open(o) => {
            query_opt(c, prep, TRANSIT_LOOKUP, &[&o.transit_id])
                .await?
                .ok_or(SubmitError::UnknownTransit(o.transit_id))?;
        }
        Command::Post(p) => {
            query_opt(c, prep, ACCOUNT_LOOKUP, &[&p.account_id])
                .await?
                .ok_or(SubmitError::UnknownAccount(p.account_id))?;
        }
    }
    Ok(Checked::New)
}

/// Queue a checked command at the end of its FIFO group. Returns the pgmq message id. The
/// command is queued as it is: the accepted day is not set here but by whoever decides it. The
/// queue's `send` is `reliable_command`'s and stays unprepared (see `ledger::prepared`).
pub async fn send_with(c: &impl GenericClient, cmd: &Command) -> Result<i64, SubmitError> {
    let body = queued_body(cmd, Timestamp::now());
    Ok(timed("send", db::queue().send(c, &body, &cmd.fifo_group())).await?)
}

/// [`check_with`] then [`send_with`]: queue a command that has no stored outcome, and return its
/// pgmq message id; `None` when the command already ran (nothing is queued).
pub async fn submit(c: &impl GenericClient, cmd: &Command) -> Result<Option<i64>, SubmitError> {
    submit_with(c, &Prepared::off(), cmd).await
}

/// [`submit`] through `prep`, `c`'s statement cache (`PREPARED_STATEMENTS`).
pub async fn submit_with(
    c: &impl GenericClient,
    prep: &Prepared,
    cmd: &Command,
) -> Result<Option<i64>, SubmitError> {
    match check_with(c, prep, cmd).await? {
        Checked::New => Ok(Some(send_with(c, cmd).await?)),
        Checked::Stored(_) => Ok(None),
    }
}

/// The body that is queued: the command as the ledger's types serialise it, plus `accepted_at`
/// (wall clock, microseconds since the epoch), which the worker's handler reads and turns into
/// the stamp on the command's events. It lives outside `Command`, so `canonical()` and the
/// idempotency comparison do not see it.
pub fn queued_body(cmd: &Command, accepted_at: Timestamp) -> serde_json::Value {
    let mut body = serde_json::to_value(cmd).expect("a command serialises");
    body["accepted_at"] = accepted_at.as_microsecond().into();
    body
}
