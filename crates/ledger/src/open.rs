//! Transits and account opening.
use crate::clock::{self, Clock};
use crate::events::AccountEvents;
use crate::laps::Laps;
use crate::prepared::Prepared;
use crate::store::{self, AccountUpdate, Stamps};
use crate::{LedgerError, dayend};
use jiff::civil::Date;
use serde::{Deserialize, Serialize};
use tokio_postgres::{Client, GenericClient};
use transaction_rules::{AccountTypeRuntime, OpenParams};
use uuid::Uuid;

/// Create a transit with its time zone.
pub async fn create_transit(
    c: &impl GenericClient,
    id: i32,
    time_zone: &str,
) -> Result<(), LedgerError> {
    jiff::tz::TimeZone::get(time_zone)
        .map_err(|e| LedgerError::TimeZone(format!("{time_zone}: {e}")))?;
    c.execute(
        "INSERT INTO transit (id, time_zone) VALUES ($1, $2)",
        &[&id, &time_zone],
    )
    .await?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OpenAccount {
    pub txn_id: Uuid,
    pub transit_id: i32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Opened {
    pub account_id: i64,
    pub opened_on: Date,
}

/// Open an account in a transit, idempotently by `txn_id`. Its first day is the clock's date in
/// the transit's time zone. `stamps` go on every event it writes. Its steps are timed as the
/// worker's inner stages: `begin`, `lock_command`, `outcome_lookup`, `clock` (the transit's
/// time zone and the clock), `decide` (the new account's id and the engine), `write`, `commit`;
/// there is no account to lock, no history and no roll.
pub async fn open_account(
    c: &mut Client,
    rt: &AccountTypeRuntime,
    clock: Clock,
    cmd: &OpenAccount,
    stamps: Stamps,
) -> Result<Opened, LedgerError> {
    open_account_with(c, &Prepared::off(), rt, clock, cmd, stamps).await
}

/// [`open_account`] through `p`, `c`'s statement cache (`PREPARED_STATEMENTS`).
pub async fn open_account_with(
    c: &mut Client,
    p: &Prepared,
    rt: &AccountTypeRuntime,
    clock: Clock,
    cmd: &OpenAccount,
    stamps: Stamps,
) -> Result<Opened, LedgerError> {
    let mut laps = Laps::start();
    let tx = c.transaction().await?;
    laps.lap("begin");
    store::lock_command(&tx, p, cmd.txn_id).await?;
    laps.lap("lock_command");
    let command = serde_json::to_value(cmd)?;
    let stored = store::outcome(&tx, p, cmd.txn_id).await?;
    laps.lap("outcome_lookup");
    if let Some((stored, outcome)) = stored {
        if stored != command {
            return Err(LedgerError::Conflict(format!(
                "{} was a different command",
                cmd.txn_id
            )));
        }
        // ended before returning, so the caller's next statement finds no transaction and
        // the command's lock is released when this returns
        tx.rollback().await?;
        return Ok(serde_json::from_value(outcome)?);
    }
    let time_zone = store::transit_time_zone(&tx, p, cmd.transit_id)
        .await?
        .ok_or_else(|| LedgerError::NotFound(format!("transit {}", cmd.transit_id)))?;
    let now = clock::now(&tx, p, clock).await?;
    let opened_on = clock::date_in(now, &time_zone)?;
    laps.lap("clock");
    let account_id: i64 = p
        .query_one(&tx, "SELECT nextval('account_id_seq')", &[])
        .await?
        .get(0);
    let (postings, state, pending, failed) = {
        let mut acc = rt.open_live(OpenParams {
            start_date: Some(opened_on),
            ..Default::default()
        })?;
        let postings = dayend::take_postings(rt, &mut acc);
        let state = serde_json::to_value(rt.save_state(&acc)?)?;
        let (pending, failed) = dayend::pending_or_flag(rt, account_id, &acc, opened_on)?;
        (postings, state, pending, failed)
    };
    let product = rt.product();
    let mut ev = AccountEvents::new(account_id, cmd.transit_id, 0, None, now);
    ev.account_opened(&product.name, product.version, opened_on, cmd.txn_id);
    ev.postings(product, opened_on, None, &postings)?;
    laps.lap("decide");
    p.execute(
        &tx,
        "INSERT INTO account (id, transit_id, product, product_version, opened_on, open_day, engine_state, version)
         VALUES ($1, $2, $3, $4, $5::text::date, $5::text::date, $6, 0)",
        &[&account_id, &cmd.transit_id, &product.name, &(product.version as i32), &opened_on.to_string(), &state],
    )
    .await?;
    store::update_account(
        &tx,
        p,
        account_id,
        &AccountUpdate {
            open_day: opened_on,
            engine_state: state,
            pending,
            version: ev.version(),
            day_end_failed: failed,
            failure_announced: false,
            failed_through: None,
            last_hash: ev.last_hash(),
        },
    )
    .await?;
    store::insert_ledger(&tx, p, account_id, opened_on, None, &postings).await?;
    store::insert_outbox(&tx, p, &ev.rows, stamps).await?;
    let opened = Opened {
        account_id,
        opened_on,
    };
    store::record_outcome(
        &tx,
        p,
        cmd.txn_id,
        &command,
        &serde_json::to_value(&opened)?,
    )
    .await?;
    laps.lap("write");
    tx.commit().await?;
    laps.lap("commit");
    Ok(opened)
}
