//! The roll: closing an account's open days with their pending day-ends. The engine work here is
//! synchronous on purpose: an engine `Account` is not `Sync`, so it never lives across an await.
use crate::events::AccountEvents;
use crate::prepared::Prepared;
use crate::store::{self, AccountRow};
use crate::{LedgerError, product};
use jiff::civil::Date;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tokio_postgres::GenericClient;
use transaction_rules::{Account, AccountState, AccountTypeRuntime, Pending, Transaction};

/// One closed day.
#[derive(Debug, Clone, PartialEq)]
pub struct RolledDay {
    pub day: Date,
    /// `day`, or the date the roll ran when it is late.
    pub booking_date: Date,
    /// Rolled by a repair after the account's `day_end_failed` was published: booked on the
    /// repair day, value-dated `day`.
    pub late: bool,
    pub postings: Vec<Transaction>,
    /// The positions at the end of `day`, in product order.
    pub positions: Vec<Decimal>,
}

/// What [`roll_to`] did.
#[derive(Debug, Clone, PartialEq)]
pub struct Rolled {
    pub days: Vec<RolledDay>,
    /// The account's open day now.
    pub open_day: Date,
    /// The open day's pending day-end, if it could be computed.
    pub pending: Option<Pending>,
    /// The open day whose day-end could not be computed: the account's `day_end_failed`.
    pub failed: Option<Date>,
    /// Why, when this call computed a day-end and it failed.
    pub reason: Option<String>,
}

/// Who announces a failed day: the sweep (`catch_up`) announces any flag left on a day before
/// the date it runs; a command only carries an earlier announcement forward, to the day a
/// partial repair stopped on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Announcer {
    Sweep,
    Command,
}

/// A `day_end_failed` to publish: `day`, the last day announced as failed (the day before the
/// run date), and `since`, the first day the account has not closed (contract 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Announce {
    pub day: Date,
    pub since: Date,
}

/// After a roll: whether the account's flag is announced, and the `day_end_failed` to publish
/// now, if any.
///
/// A flag left on a day before the run date is announced by the sweep; a command only carries
/// an earlier announcement forward. An announced account is announced again for every day up
/// to the day before the run date that `failed_through` does not cover yet, so each day's
/// postings come before that day's announcement; and at once when its flag moves (a partial
/// repair), so its later days are still booked late.
pub fn announcement(
    who: Announcer,
    was_flagged: Option<Date>,
    was_announced: bool,
    failed_through: Option<Date>,
    failed: Option<Date>,
    run_date: Date,
) -> (bool, Option<Announce>) {
    let Some(since) = failed else {
        return (false, None);
    };
    if since >= run_date || !(was_announced || who == Announcer::Sweep) {
        return (false, None);
    }
    let day = run_date
        .yesterday()
        .expect("a run date after a failed day has a day before it");
    let moved = was_announced && failed != was_flagged;
    let behind = failed_through.is_none_or(|t| t < day);
    (true, (behind || moved).then_some(Announce { day, since }))
}

/// `account.pending`: the engine's pending day-end and the fingerprint of the product that
/// computed it. The engine checks the product's version and shape, not its formulas.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredPending {
    pub product: String,
    pub pending: Pending,
}

/// `pending` as stored on the account row.
pub fn store_pending(
    rt: &AccountTypeRuntime,
    pending: Pending,
) -> Result<serde_json::Value, LedgerError> {
    Ok(serde_json::to_value(StoredPending {
        product: product::fingerprint(rt)?,
        pending,
    })?)
}

/// The engine account and its stored pending day-end, from an account row. A pending day-end
/// computed by another product (a fix deployed under the same version) is dropped, so the
/// roll computes it again.
pub fn load(
    rt: &AccountTypeRuntime,
    row: &AccountRow,
) -> Result<(Account, Option<Pending>), LedgerError> {
    let state: AccountState = serde_json::from_value(row.engine_state.clone())?;
    let acc = rt.load_state(state)?;
    let stored = row
        .pending
        .clone()
        .map(serde_json::from_value::<StoredPending>)
        .transpose()?;
    let fingerprint = product::fingerprint(rt)?;
    Ok((
        acc,
        stored
            .filter(|s| s.product == fingerprint)
            .map(|s| s.pending),
    ))
}

/// The postings the engine produced since the last call, less those of amount zero. The
/// engine posts a triggered amount of zero (a gross of 0.01 or 0.02 gives tax 0.00); the
/// platform stores no zero-amount posting and publishes no event for one. This is the one
/// place engine postings become ledger entries and events, so the day-end, opening and
/// command paths (an adjustment of exactly zero included) all come through it. A dropped
/// posting leaves a gap in `sequence`; nothing relies on the sequence being contiguous, and a
/// zero posting moves no position.
pub fn take_postings(rt: &AccountTypeRuntime, acc: &mut Account) -> Vec<Transaction> {
    let mut postings = rt.take_postings(acc);
    postings.retain(|t| !t.amount.is_zero());
    postings
}

/// Roll `acc`, whose open day is `open_day`, until `to` is its open day.
///
/// Each day uses the stored `pending` if the engine accepts it, else a fresh one (a stale or
/// other-version `pending` is not a failure). If a day's pending day-end can't be computed, the
/// roll stops there and that day is `failed`. `flagged` is the account's `day_end_failed`.
/// `announced` is its `failure_announced`: once `day_end_failed` has been published, every day
/// this roll closes is late, booked on `run_date` (the repair day). A flag cleared before it is
/// announced books each day on its own day. After at least one day is rolled, the new open
/// day's pending is computed.
#[allow(clippy::too_many_arguments)]
pub fn roll_to(
    rt: &AccountTypeRuntime,
    account_id: i64,
    acc: &mut Account,
    open_day: Date,
    pending: Option<Pending>,
    flagged: Option<Date>,
    to: Date,
    announced: bool,
    run_date: Date,
) -> Result<Rolled, LedgerError> {
    let mut day = open_day;
    let mut pending = pending;
    let mut days = Vec::new();
    while day < to {
        let stored = match pending.take() {
            Some(p) => p,
            None => match rt.pending(acc) {
                Ok(p) => p,
                Err(e) => return Ok(failed(account_id, days, day, e)),
            },
        };
        let used = if rt.roll(acc, &stored).is_ok() {
            stored
        } else {
            let fresh = match rt.pending(acc) {
                Ok(p) => p,
                Err(e) => return Ok(failed(account_id, days, day, e)),
            };
            rt.roll(acc, &fresh)?;
            fresh
        };
        let late = announced;
        days.push(RolledDay {
            day,
            booking_date: if late { run_date } else { day },
            late,
            postings: take_postings(rt, acc),
            positions: used.snapshot,
        });
        day = day
            .tomorrow()
            .map_err(|e| LedgerError::Engine(e.to_string()))?;
    }
    // Nothing rolled and a pending day-end in hand: keep it. Without one (dropped as another
    // product's, or the account flagged today), compute it, so a failure is flagged now.
    if days.is_empty() && pending.is_some() {
        return Ok(Rolled {
            days,
            open_day: day,
            pending,
            failed: flagged,
            reason: None,
        });
    }
    Ok(match rt.pending(acc) {
        Ok(p) => Rolled {
            days,
            open_day: day,
            pending: Some(p),
            failed: None,
            reason: None,
        },
        Err(e) => failed(account_id, days, day, e),
    })
}

fn failed(account_id: i64, days: Vec<RolledDay>, day: Date, e: transaction_rules::Error) -> Rolled {
    tracing::error!(account_id, day = %day, "day-end failed: {}", e.message());
    Rolled {
        days,
        open_day: day,
        pending: None,
        failed: Some(day),
        reason: Some(e.message().to_string()),
    }
}

/// The open day's pending day-end as stored JSON, or, if it can't be computed, `day` flagged.
pub fn pending_or_flag(
    rt: &AccountTypeRuntime,
    account_id: i64,
    acc: &Account,
    day: Date,
) -> Result<(Option<serde_json::Value>, Option<Date>), LedgerError> {
    match rt.pending(acc) {
        Ok(p) => Ok((Some(store_pending(rt, p)?), None)),
        Err(e) => {
            tracing::error!(account_id, day = %day, "day-end failed: {}", e.message());
            Ok((None, Some(day)))
        }
    }
}

/// Who rolled the days.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RolledBy {
    /// An account's first command after midnight.
    Command,
    /// The sweep or the operator's roll.
    CatchUp,
}

impl RolledBy {
    /// The `by` label's value.
    pub fn as_str(self) -> &'static str {
        match self {
            RolledBy::Command => "command",
            RolledBy::CatchUp => "catch_up",
        }
    }
}

/// Count `days` rolled days under `hptp_rolls_total{by}`: `by` is `command` (an account's first
/// command after midnight) or `catch_up` (the sweep, the operator's roll). Without a recorder
/// installed this does nothing.
pub fn count_rolled_days(days: usize, by: RolledBy) {
    if days > 0 {
        metrics::counter!("hptp_rolls_total", "by" => by.as_str()).increment(days as u64);
    }
}

/// Book rolled days: per day, its ledger entries and their events, then `day_closed`. Counting
/// them is the caller's, with [`count_rolled_days`] once its transaction has committed.
pub async fn book(
    c: &impl GenericClient,
    p: &Prepared,
    rt: &AccountTypeRuntime,
    ev: &mut AccountEvents,
    account_id: i64,
    days: &[RolledDay],
) -> Result<(), LedgerError> {
    for d in days {
        store::insert_ledger(c, p, account_id, d.booking_date, None, &d.postings).await?;
        ev.postings(rt.product(), d.booking_date, None, &d.postings)?;
        ev.day_closed(rt.product(), d.booking_date, d.day, &d.positions, d.late);
    }
    Ok(())
}
