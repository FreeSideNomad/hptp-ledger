//! Check a command and queue it: the checks the HTTP API makes before answering 202.
use crate::command::Command;
use crate::db;
use jiff::Timestamp;
use ledger::LedgerError;
use ledger::clock::{self, Clock};
use ledger::commands::{self, Posting};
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
/// and the stored outcome of a `txn_id`.
pub const OUTCOME_LOOKUP: &str = "SELECT command FROM command_outcome WHERE txn_id = $1";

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
    /// The `txn_id` already ran as a different command.
    Conflict(uuid::Uuid),
    Db(tokio_postgres::Error),
    /// The platform clock could not be read, or the transit's time zone is unknown.
    Clock(String),
}

impl From<LedgerError> for SubmitError {
    fn from(e: LedgerError) -> Self {
        match e {
            LedgerError::Db(e) => SubmitError::Db(e),
            e => SubmitError::Clock(e.to_string()),
        }
    }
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
/// A posting is queued with `accepted_on` set to today in its transit's time zone, whatever
/// the sender put there: its value-date window counts from the day it was accepted, however
/// long it then waits in the queue (docs/business/deposit-account.md, "Deposit").
///
/// Two different commands sent with one `txn_id` before either runs both pass; the second then
/// fails in the ledger and is parked in the TSQ for an operator.
pub async fn submit(
    c: &impl GenericClient,
    clock: Clock,
    cmd: &Command,
) -> Result<i64, SubmitError> {
    submit_with(c, &Prepared::off(), clock, cmd).await
}

/// [`submit`] through `prep`, `c`'s statement cache (`PREPARED_STATEMENTS`). The queue's `send`
/// is `reliable_command`'s and stays unprepared (see `ledger::prepared`).
pub async fn submit_with(
    c: &impl GenericClient,
    prep: &Prepared,
    clock: Clock,
    cmd: &Command,
) -> Result<i64, SubmitError> {
    let problems = cmd.problems();
    if !problems.is_empty() {
        return Err(SubmitError::Invalid(problems));
    }
    let (cmd, canonical) = match cmd {
        Command::Open(o) => {
            query_opt(c, prep, TRANSIT_LOOKUP, &[&o.transit_id])
                .await?
                .ok_or(SubmitError::UnknownTransit(o.transit_id))?;
            (
                cmd.clone(),
                serde_json::to_value(o).expect("a command serialises"),
            )
        }
        Command::Post(p) => {
            let time_zone: String = query_opt(c, prep, ACCOUNT_LOOKUP, &[&p.account_id])
                .await?
                .ok_or(SubmitError::UnknownAccount(p.account_id))?
                .get(0);
            let clock_row = query_opt(c, prep, clock::sql(clock), &[])
                .await?
                .ok_or_else(|| SubmitError::Clock("the clock returned no row".into()))?;
            let today = clock::date_in(clock::from_row(&clock_row)?, &time_zone)?;
            let stamped = Posting {
                accepted_on: Some(today),
                ..p.clone()
            };
            let canonical = commands::canonical(&stamped);
            (Command::Post(stamped), canonical)
        }
    };
    let stored = query_opt(c, prep, OUTCOME_LOOKUP, &[&cmd.txn_id()]).await?;
    if stored.is_some_and(|r| r.get::<_, serde_json::Value>(0) != canonical) {
        return Err(SubmitError::Conflict(cmd.txn_id()));
    }
    let body = queued_body(&cmd, Timestamp::now());
    Ok(timed("send", db::queue().send(c, &body, &cmd.fifo_group())).await?)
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
