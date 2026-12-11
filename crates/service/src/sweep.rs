//! The roll-in sweep: after a transit's midnight, roll every account still on an earlier day,
//! and announce the failures (`ledger::catch_up`). It closes nothing for the transit.
use crate::{db, shutdown};
use intake::handler::LedgerHandler;
use ledger::LedgerError;
use ledger::catch_up;
use ledger::clock::{self, Clock};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio_postgres::Client;
use tokio_postgres::error::SqlState;
use transaction_rules::AccountTypeRuntime;

/// Accounts read per query.
pub const PAGE: i64 = 500;

/// What one pass did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Pass {
    /// Accounts that closed at least one day.
    pub rolled: usize,
    /// Accounts whose `day_end_failed` this pass published.
    pub announced: usize,
    /// Accounts a command held past the lock timeout: left to the next pass.
    pub busy: usize,
    /// Accounts (or transits) that failed with an error, logged.
    pub errors: usize,
}

/// One pass: for each transit, its date by the platform clock, then every account of it whose
/// open day is earlier, `page` at a time. An account under repair is touched every pass, so
/// each pass retries its failed day-end. One account's error doesn't stop the pass, but a lost
/// connection does. Once `stop` turns true the pass ends before its next account.
pub async fn pass(
    c: &mut Client,
    rt: &AccountTypeRuntime,
    clock: Clock,
    page: i64,
    stop: &watch::Receiver<bool>,
) -> Result<Pass, LedgerError> {
    let t0 = Instant::now();
    let result = pass_inner(c, rt, clock, page, stop).await;
    stages::record(stages::SWEEP_STAGE, "catch_up", t0.elapsed());
    result
}

async fn pass_inner(
    c: &mut Client,
    rt: &AccountTypeRuntime,
    clock: Clock,
    page: i64,
    stop: &watch::Receiver<bool>,
) -> Result<Pass, LedgerError> {
    let now = clock::now(&*c, &ledger::prepared::Prepared::off(), clock).await?;
    let transits = c
        .query("SELECT id, time_zone FROM transit ORDER BY id", &[])
        .await?;
    let mut pass = Pass::default();
    for t in transits {
        let (transit, time_zone): (i32, String) = (t.get(0), t.get(1));
        let today = match clock::date_in(now, &time_zone) {
            Ok(d) => d,
            Err(e) => {
                tracing::error!(transit, "sweep: {e}");
                pass.errors += 1;
                continue;
            }
        };
        let mut after = 0i64;
        loop {
            let ids: Vec<i64> = c
                .query(
                    "SELECT id FROM account
                     WHERE transit_id = $1 AND open_day < $2::text::date AND id > $3
                     ORDER BY id LIMIT $4",
                    &[&transit, &today.to_string(), &after, &page],
                )
                .await?
                .iter()
                .map(|r| r.get(0))
                .collect();
            let Some(&last) = ids.last() else { break };
            after = last;
            for id in ids {
                if *stop.borrow() {
                    return Ok(pass);
                }
                let t0 = Instant::now();
                match catch_up::catch_up(c, rt, clock, id).await {
                    Ok(r) => {
                        if !r.rolled.is_empty() {
                            stages::record(stages::SWEEP_STAGE, "roll", t0.elapsed());
                        }
                        pass.rolled += usize::from(!r.rolled.is_empty());
                        pass.announced += usize::from(r.announced);
                    }
                    Err(LedgerError::Db(e)) if e.code() == Some(&SqlState::LOCK_NOT_AVAILABLE) => {
                        pass.busy += 1;
                    }
                    Err(e) if lost(c, &e) => return Err(e),
                    Err(e) => {
                        tracing::error!(account = id, "sweep: {e}");
                        pass.errors += 1;
                    }
                }
            }
        }
    }
    Ok(pass)
}

/// Whether `e` means the connection is gone: closed, or the server shutting the session down
/// (SQLSTATE class `57P`). The client can see the error before its connection task has noticed
/// the close. Other session-ending errors (`25P03`, class `08`) are caught by the next query.
fn lost(c: &Client, e: &LedgerError) -> bool {
    c.is_closed()
        || matches!(e, LedgerError::Db(e) if e.is_closed()
            || e.code().is_some_and(|s| s.code().starts_with("57P")))
}

/// Pass after pass, `interval` apart, until `stop` turns true or its sender is dropped: within
/// one account's roll, even mid-pass or while connecting. A pass that fails (the connection
/// lost, the clock unset) is logged and the connection renewed. After each pass, on the same
/// connection, batch retention expires the batches finished more than `retention_days` ago
/// (`intake::batch::retention`); its failure is logged, and drops the connection only if it is
/// closed.
pub async fn run(
    url: String,
    handler: Arc<LedgerHandler>,
    interval: Duration,
    retention_days: u32,
    mut stop: watch::Receiver<bool>,
) {
    let mut conn: Option<Client> = None;
    while !*stop.borrow() {
        if conn.is_none() {
            let connected = tokio::select! {
                c = db::sweep(&url) => c,
                _ = shutdown::requested(stop.clone()) => return,
            };
            match connected {
                Ok(c) => conn = Some(c),
                Err(e) => tracing::warn!("sweep: connect: {e}"),
            }
        }
        if let Some(c) = conn.as_mut() {
            match pass(c, &handler.rt, handler.clock, PAGE, &stop).await {
                Ok(p) if p != Pass::default() => tracing::info!(?p, "sweep pass"),
                Ok(_) => {}
                Err(e) => {
                    tracing::warn!("sweep: {e}");
                    conn = None;
                }
            }
        }
        if let Some(c) = conn.as_ref()
            && !*stop.borrow()
        {
            match intake::batch::retention::sweep(
                c,
                handler.clock,
                retention_days,
                intake::batch::retention::SLICE,
            )
            .await
            {
                Ok(0) => {}
                Ok(n) => tracing::info!(batches = n, "batch retention: expired"),
                Err(e) => {
                    tracing::error!("batch retention: {e}");
                    if c.is_closed() {
                        conn = None;
                    }
                }
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            changed = stop.changed() => {
                if changed.is_err() {
                    break;
                }
            }
        }
    }
}
