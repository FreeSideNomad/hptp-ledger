//! An account's forecast: the sweep's own roll (`dayend::roll_to`) to a future date, in
//! memory, on a row read without a lock. Nothing is written; the engine account is dropped.
use crate::dayend;
use crate::prepared::Prepared;
use crate::store::{self, AccountRow};
use crate::view::{self, ClosedDay, Names, ViewError};
use jiff::civil::Date;
use serde::Serialize;
use tokio_postgres::GenericClient;
use transaction_rules::AccountTypeRuntime;

/// How far ahead of the open day a forecast may go.
pub const FORECAST_MAX_DAYS: i64 = 366;

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Forecast {
    pub account_id: i64,
    pub from: Date,
    pub to: Date,
    /// Each day closed, from the open day to the day before `to`: its postings and its
    /// end-of-day positions.
    pub days: Vec<ClosedDay>,
    /// The day whose day-end could not be computed, and why: the forecast stops there.
    pub failed: Option<Failed>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Failed {
    pub day: Date,
    pub reason: String,
}

/// The row a forecast starts from, checked.
pub struct Read {
    row: AccountRow,
    to: Date,
}

/// The reads of a forecast to `to`, in `c`'s (read-only) transaction, and its checks: the
/// account matches the deployment, has no failed day-end, and `to` is after its open day and
/// at most [`FORECAST_MAX_DAYS`] later.
pub async fn read(
    c: &impl GenericClient,
    rt: &AccountTypeRuntime,
    account_id: i64,
    to: Date,
) -> Result<Read, ViewError> {
    let (row, version) = store::read_account(c, &Prepared::off(), account_id)
        .await?
        .ok_or_else(|| ViewError::NotFound(format!("account {account_id}")))?;
    view::require_match(rt, row.id, &row.product, version)?;
    if let Some(day) = row.day_end_failed {
        return Err(ViewError::Conflict(format!(
            "account {account_id}'s day-end failed on {day}: it is under repair"
        )));
    }
    let days = (to - row.open_day).get_days() as i64;
    if !(1..=FORECAST_MAX_DAYS).contains(&days) {
        return Err(ViewError::Invalid(format!(
            "to {to} must be after the open day {} and at most {FORECAST_MAX_DAYS} days later",
            row.open_day
        )));
    }
    Ok(Read { row, to })
}

/// The engine work of a forecast: roll the account to `to`, as the sweep would with nothing
/// more posted. A roll the engine refuses is a `Conflict`.
pub fn compute(rt: &AccountTypeRuntime, read: Read) -> Result<Forecast, ViewError> {
    let Read { row, to } = read;
    let names = Names::of(rt, true);
    let (mut acc, pending) = dayend::load(rt, &row)?;
    let rolled = dayend::roll_to(
        rt,
        row.id,
        &mut acc,
        row.open_day,
        pending,
        None,
        to,
        false,
        to,
    )
    .map_err(|e| ViewError::Conflict(format!("the forecast stopped: {e}")))?;
    Ok(Forecast {
        account_id: row.id,
        from: row.open_day,
        to,
        days: rolled.days.iter().map(|d| names.rolled(d)).collect(),
        failed: rolled.failed.map(|day| Failed {
            day,
            reason: rolled.reason.clone().unwrap_or_else(|| "unknown".into()),
        }),
    })
}

/// [`read`] then [`compute`], in `c`'s transaction.
pub async fn forecast(
    c: &impl GenericClient,
    rt: &AccountTypeRuntime,
    account_id: i64,
    to: Date,
) -> Result<Forecast, ViewError> {
    let r = read(c, rt, account_id, to).await?;
    compute(rt, r)
}
