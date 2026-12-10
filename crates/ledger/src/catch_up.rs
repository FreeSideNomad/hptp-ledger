//! Rolling an account up to the clock's date without a command: the roll-in sweep and an
//! operator's roll after a fix.
use crate::clock::{self, Clock};
use crate::dayend::Announcer;
use crate::events::AccountEvents;
use crate::prepared::Prepared;
use crate::store::{self, AccountUpdate, Stamps};
use crate::{LedgerError, dayend};
use jiff::civil::Date;
use tokio_postgres::Client;
use transaction_rules::AccountTypeRuntime;

#[derive(Debug, Clone, PartialEq)]
pub struct CatchUp {
    /// The days closed.
    pub rolled: Vec<Date>,
    /// The day the account is flagged for afterwards, if any.
    pub failed: Option<Date>,
    /// `day_end_failed` was published by this call.
    pub announced: bool,
}

/// Roll the account until its open day is the clock's date in its transit. If it is left
/// flagged for a day before that date, publish `day_end_failed` up to the day before that date,
/// once a day (contract 4).
pub async fn catch_up(
    c: &mut Client,
    rt: &AccountTypeRuntime,
    clock: Clock,
    account_id: i64,
) -> Result<CatchUp, LedgerError> {
    // the sweep's path, not a hot one: no statement cache
    let p = Prepared::off();
    let tx = c.transaction().await?;
    let row = store::lock_account(&tx, &p, account_id)
        .await?
        .ok_or_else(|| LedgerError::NotFound(format!("account {account_id}")))?;
    let now = clock::now(&tx, &p, clock).await?;
    let today = clock::date_in(now, &row.time_zone)?;
    let (rolled, state) = {
        let (mut acc, pending) = dayend::load(rt, &row)?;
        let rolled = dayend::roll_to(
            rt,
            row.id,
            &mut acc,
            row.open_day,
            pending,
            row.day_end_failed,
            today,
            row.failure_announced,
            today,
        )?;
        (rolled, serde_json::to_value(rt.save_state(&acc)?)?)
    };
    let mut ev = AccountEvents::new(
        row.id,
        row.transit_id,
        row.version,
        row.last_hash.clone(),
        now,
    );
    dayend::book(&tx, &p, rt, &mut ev, row.id, &rolled.days).await?;
    let (announced, publish) = dayend::announcement(
        Announcer::Sweep,
        row.day_end_failed,
        row.failure_announced,
        row.failed_through,
        rolled.failed,
        today,
    );
    if let Some(a) = publish {
        let reason = rolled.reason.as_deref().unwrap_or("unknown");
        ev.day_end_failed(today, a.day, a.since, reason);
    }
    let update = AccountUpdate {
        open_day: rolled.open_day,
        engine_state: state,
        pending: rolled
            .pending
            .map(|p| dayend::store_pending(rt, p))
            .transpose()?,
        version: ev.version(),
        day_end_failed: rolled.failed,
        failure_announced: announced,
        failed_through: publish.map(|a| a.day).or(row.failed_through),
        last_hash: ev.last_hash(),
    };
    store::update_account(&tx, &p, row.id, &update).await?;
    store::insert_outbox(&tx, &p, &ev.rows, Stamps::NONE).await?;
    tx.commit().await?;
    dayend::count_rolled_days(rolled.days.len(), dayend::RolledBy::CatchUp);
    Ok(CatchUp {
        rolled: rolled.days.iter().map(|d| d.day).collect(),
        failed: rolled.failed,
        announced: publish.is_some(),
    })
}
