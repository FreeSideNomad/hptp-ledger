//! The roll: closing an account's open days with their pending day-ends. The engine work here is
//! synchronous on purpose: an engine `Account` is not `Sync`, so it never lives across an await.
use crate::events::AccountEvents;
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

/// After a roll: whether the account's flag is announced, and the day to publish
/// `day_end_failed` for now, if any. A flag that is announced stays announced until it clears
/// or moves; a moved flag of an announced account is announced again at once, so its later
/// days are still booked late.
pub fn announcement(
    who: Announcer,
    was_flagged: Option<Date>,
    was_announced: bool,
    failed: Option<Date>,
    run_date: Date,
) -> (bool, Option<Date>) {
    if was_announced && failed == was_flagged {
        return (true, None);
    }
    match failed {
        Some(day) if day < run_date && (was_announced || who == Announcer::Sweep) => {
            (true, Some(day))
        }
        _ => (false, None),
    }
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
            postings: rt.take_postings(acc),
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

/// Book rolled days: per day, its ledger entries and their events, then `day_closed`.
pub async fn book(
    c: &impl GenericClient,
    rt: &AccountTypeRuntime,
    ev: &mut AccountEvents,
    account_id: i64,
    days: &[RolledDay],
) -> Result<(), LedgerError> {
    for d in days {
        store::insert_ledger(c, account_id, d.booking_date, None, &d.postings).await?;
        ev.postings(rt.product(), d.booking_date, None, &d.postings)?;
        ev.day_closed(rt.product(), d.booking_date, d.day, &d.positions, d.late);
    }
    Ok(())
}
