//! Deposits and withdrawals: roll first if due, post, compute the next pending day-end.
use crate::LedgerError;
use crate::clock::{self, Clock};
use crate::dayend::{self, Announcer, Rolled};
use crate::events::AccountEvents;
use crate::faults;
use crate::laps::Laps;
use crate::prepared::Prepared;
use crate::store::{self, AccountRow, AccountUpdate, Stamps};
use jiff::Timestamp;
use jiff::civil::Date;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tokio_postgres::{Client, GenericClient};
use transaction_rules::{
    Account, AccountTypeRuntime, ExternalTransaction, PostOutcome, Transaction,
};
use uuid::Uuid;

/// How many days before the accepted day a command may be value-dated
/// (docs/business/deposit-account.md, "Deposit"). A product parameter in the business rules;
/// a constant here because the product file has no field for it.
pub const REQUEST_WINDOW_DAYS: i64 = 5;

/// The reason of the `transaction_rejected` event of a command an operator cancelled.
pub const CANCELLED_BY_OPERATOR: &str = "cancelled_by_operator";

/// Amounts from here up don't fit `ledger_entry.amount` (`numeric(38, 10)`): 10^28.
const MAX_AMOUNT: Decimal = Decimal::from_parts(268435456, 1042612833, 542101086, false, 0);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Deposit,
    Withdrawal,
}

impl Kind {
    /// The product's transaction type.
    pub fn posting_type(self) -> &'static str {
        match self {
            Kind::Deposit => "deposit",
            Kind::Withdrawal => "withdrawal",
        }
    }
}

/// A deposit or withdrawal.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Posting {
    pub txn_id: Uuid,
    pub account_id: i64,
    pub kind: Kind,
    pub amount: Decimal,
    /// Required. The business date, or earlier within the windows of [`post`]'s rules: then the
    /// posting is back-valued.
    pub value_date: Date,
    /// The day the bank accepted the command; the business date by default.
    pub accepted_on: Option<Date>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Outcome {
    Accepted {
        booking_date: Date,
        value_date: Date,
        version: i64,
    },
    Rejected {
        reason: String,
        rule: String,
        version: i64,
    },
    /// The account's day-end failed for `day` and it hasn't been fixed: nothing was posted and
    /// nothing is recorded for the command, so it can be sent again after the repair.
    UnderRepair { day: Date },
}

pub(crate) enum Step {
    Posted(Vec<Transaction>),
    Rejected { reason: String, rule: String },
    UnderRepair(Date),
}

pub(crate) struct Decision {
    pub(crate) rolled: Rolled,
    /// The `day_end_failed` to publish, after the rolled days.
    pub(crate) announce: Option<dayend::Announce>,
    pub(crate) step: Step,
    pub(crate) update: AccountUpdate,
}

/// The command as stored with its outcome: the amount normalised, so a retry of 10.0 as 10.00
/// is the same command; without `accepted_on`, so the same command sent again on a later day
/// is the same command too.
pub fn canonical(cmd: &Posting) -> serde_json::Value {
    serde_json::to_value(Posting {
        amount: cmd.amount.normalize(),
        accepted_on: None,
        ..cmd.clone()
    })
    .expect("a posting serialises")
}

/// What cancelling a command did.
#[derive(Debug, Clone, PartialEq)]
pub enum Cancelled {
    /// Published `transaction_rejected` with reason [`CANCELLED_BY_OPERATOR`] (rule
    /// `operator`) and recorded it as the command's outcome, so the command never runs.
    Rejected { version: i64 },
    /// The command had run already (its event was published then): nothing more.
    AlreadyDecided(Outcome),
    /// The `txn_id` belongs to a different command (the reason this one could not run):
    /// published the rejection on this account, recorded nothing.
    /// Each such command a client sent and an operator cancelled gets its own rejection, so
    /// one `txn_id` can carry several: accepted (code review of plan 3b, m3), since it takes a
    /// client reusing a `txn_id` and an operator cancelling each copy.
    Conflicting { version: i64 },
}

/// Cancel a command an operator gave up on, in the caller's transaction: its account gets a
/// `transaction_rejected` event, so the event is the result of every command. Books nothing
/// and rolls no days; the account's open day and state are unchanged, and the rejection is
/// booked on that open day, or on the repair day if the open day was announced as failed.
pub async fn cancel(
    tx: &impl GenericClient,
    clock: Clock,
    cmd: &Posting,
) -> Result<Cancelled, LedgerError> {
    // an operator's path, not a hot one: no statement cache
    let p = Prepared::off();
    store::lock_command(tx, &p, cmd.txn_id).await?;
    let command = canonical(cmd);
    let stored = store::outcome(tx, &p, cmd.txn_id).await?;
    if let Some((stored, outcome)) = &stored
        && *stored == command
    {
        return Ok(Cancelled::AlreadyDecided(serde_json::from_value(
            outcome.clone(),
        )?));
    }
    let row = store::lock_account(tx, &p, cmd.account_id)
        .await?
        .ok_or_else(|| LedgerError::NotFound(format!("account {}", cmd.account_id)))?;
    let now = clock::now(tx, &p, clock).await?;
    let mut ev = AccountEvents::new(
        row.id,
        row.transit_id,
        row.version,
        row.last_hash.clone(),
        now,
    );
    let (reason, rule) = (CANCELLED_BY_OPERATOR, "operator");
    // booked on the account's open day: a cancel rolls no day, so a later day may not be
    // closed yet, and booking dates must not go backwards. Once the open day was announced as
    // failed it is never booked into again: then the repair day, like a late roll.
    let booking = if row.failure_announced {
        clock::business_date(clock::date_in(now, &row.time_zone)?, row.open_day)
    } else {
        row.open_day
    };
    ev.rejected(
        booking,
        cmd.txn_id,
        cmd.kind.posting_type(),
        cmd.amount,
        cmd.value_date,
        reason,
        rule,
    );
    let version = ev.version();
    let update = AccountUpdate {
        open_day: row.open_day,
        engine_state: row.engine_state,
        pending: row.pending,
        version,
        day_end_failed: row.day_end_failed,
        failure_announced: row.failure_announced,
        failed_through: row.failed_through,
        last_hash: ev.last_hash(),
    };
    store::update_account(tx, &p, row.id, &update).await?;
    store::insert_outbox(tx, &p, &ev.rows, Stamps::NONE).await?;
    if stored.is_some() {
        return Ok(Cancelled::Conflicting { version });
    }
    let outcome = Outcome::Rejected {
        reason: reason.into(),
        rule: rule.into(),
        version,
    };
    store::record_outcome(
        tx,
        &p,
        cmd.txn_id,
        &command,
        &serde_json::to_value(&outcome)?,
    )
    .await?;
    Ok(Cancelled::Rejected { version })
}

/// Post a deposit or withdrawal, idempotently by `txn_id`. `stamps` go on every event it
/// writes. Its steps are timed as the worker's inner stages (`begin`, `lock_command`,
/// `outcome_lookup`, `lock_account`, `clock`, `history` when back-valued, `decide`, `roll` when
/// it rolls days, `write`, `commit`); a command decided before stops after `outcome_lookup`.
pub async fn post(
    c: &mut Client,
    rt: &AccountTypeRuntime,
    clock: Clock,
    cmd: &Posting,
    stamps: Stamps,
) -> Result<Outcome, LedgerError> {
    post_with(c, &Prepared::off(), rt, clock, cmd, stamps).await
}

/// [`post`] through `p`, `c`'s statement cache (`PREPARED_STATEMENTS`): `BEGIN`, [`post_in`],
/// `COMMIT`. A stored outcome commits a transaction that only read.
pub async fn post_with(
    c: &mut Client,
    p: &Prepared,
    rt: &AccountTypeRuntime,
    clock: Clock,
    cmd: &Posting,
    stamps: Stamps,
) -> Result<Outcome, LedgerError> {
    let mut laps = Laps::start();
    let tx = c.transaction().await?;
    laps.lap("begin");
    let outcome = post_in(&tx, p, rt, clock, cmd, None, stamps).await?;
    let mut laps = Laps::start();
    tx.commit().await?;
    laps.lap("commit");
    Ok(outcome)
}

/// Decide a deposit or withdrawal inside the caller's transaction, idempotently by `txn_id`,
/// and write it: no `BEGIN`, `COMMIT` or `ROLLBACK`. A stored outcome for the same command is
/// returned without ending the transaction; one for another command is
/// [`LedgerError::Conflict`]. With `accepted_at`, the accepted day is that instant's date in the
/// account's zone (`date_in`, after the account is locked) instead of `cmd.accepted_on`: the
/// batch path's upload instant (batch intake spec, "What a batch is"). The rolled days are
/// counted (`hptp_rolls_total`) here, before the caller commits.
pub async fn post_in(
    c: &impl GenericClient,
    p: &Prepared,
    rt: &AccountTypeRuntime,
    clock: Clock,
    cmd: &Posting,
    accepted_at: Option<Timestamp>,
    stamps: Stamps,
) -> Result<Outcome, LedgerError> {
    let mut laps = Laps::start();
    store::lock_command(c, p, cmd.txn_id).await?;
    laps.lap("lock_command");
    let command = canonical(cmd);
    let stored = store::outcome(c, p, cmd.txn_id).await?;
    laps.lap("outcome_lookup");
    if let Some((stored, outcome)) = stored {
        if stored != command {
            return Err(LedgerError::Conflict(format!(
                "{} was a different command",
                cmd.txn_id
            )));
        }
        return Ok(serde_json::from_value(outcome)?);
    }
    let row = store::lock_account(c, p, cmd.account_id)
        .await?
        .ok_or_else(|| LedgerError::NotFound(format!("account {}", cmd.account_id)))?;
    laps.lap("lock_account");
    faults::hit(cmd.txn_id, "post_in.after_lock_account").await;
    let accepted_cmd;
    let cmd = match accepted_at {
        Some(t) => {
            accepted_cmd = Posting {
                accepted_on: Some(clock::date_in(t, &row.time_zone)?),
                ..cmd.clone()
            };
            &accepted_cmd
        }
        None => cmd,
    };
    let now = clock::now(c, p, clock).await?;
    let business = clock::business_date(clock::date_in(now, &row.time_zone)?, row.open_day);
    laps.lap("clock");
    let value_date = cmd.value_date;
    let history = if value_date < business && value_date >= row.opened_on {
        let h = store::history(c, p, row.id, value_date).await?;
        laps.lap("history");
        h
    } else {
        Vec::new()
    };
    let d = decide(rt, &row, cmd, business, value_date, history)?;
    let mut ev = AccountEvents::new(
        row.id,
        row.transit_id,
        row.version,
        row.last_hash.clone(),
        now,
    );
    laps.lap("decide");
    let rolled_days = d.rolled.days.len();
    if rolled_days > 0 {
        dayend::book(c, p, rt, &mut ev, row.id, &d.rolled.days).await?;
        laps.lap("roll");
    }
    if let Some(a) = d.announce {
        let reason = d.rolled.reason.as_deref().unwrap_or("unknown");
        ev.day_end_failed(business, a.day, a.since, reason);
    }
    let outcome = match d.step {
        Step::Posted(postings) => {
            store::insert_ledger(c, p, row.id, business, Some(cmd.txn_id), &postings).await?;
            ev.postings(rt.product(), business, Some(cmd.txn_id), &postings)?;
            Outcome::Accepted {
                booking_date: business,
                value_date,
                version: ev.version(),
            }
        }
        Step::Rejected { reason, rule } => {
            ev.rejected(
                business,
                cmd.txn_id,
                cmd.kind.posting_type(),
                cmd.amount,
                value_date,
                &reason,
                &rule,
            );
            Outcome::Rejected {
                reason,
                rule,
                version: ev.version(),
            }
        }
        Step::UnderRepair(day) => Outcome::UnderRepair { day },
    };
    let update = AccountUpdate {
        version: ev.version(),
        last_hash: ev.last_hash(),
        ..d.update
    };
    store::update_account(c, p, row.id, &update).await?;
    faults::hit(cmd.txn_id, "post_in.after_update_account").await;
    store::insert_outbox(c, p, &ev.rows, stamps).await?;
    if !matches!(outcome, Outcome::UnderRepair { .. }) {
        store::record_outcome(c, p, cmd.txn_id, &command, &serde_json::to_value(&outcome)?).await?;
    }
    laps.lap("write");
    dayend::count_rolled_days(rolled_days, dayend::RolledBy::Command);
    Ok(outcome)
}

/// The engine work of a command, between the reads and the writes: [`roll_phase`], then
/// [`post_phase`].
fn decide(
    rt: &AccountTypeRuntime,
    row: &AccountRow,
    cmd: &Posting,
    business: Date,
    value_date: Date,
    history: Vec<Transaction>,
) -> Result<Decision, LedgerError> {
    let rolled = roll_phase(rt, row, business)?;
    post_phase(rt, row, cmd, business, value_date, history, rolled)
}

/// A command's first phase: the account loaded and rolled to the business date.
pub(crate) struct RollPhase {
    /// The account, rolled; its rolled days' postings taken.
    pub(crate) acc: Account,
    pub(crate) rolled: Rolled,
    /// The new open day's pending day-end, as stored.
    pub(crate) pending: Option<serde_json::Value>,
    pub(crate) failed: Option<Date>,
}

/// Load the account and roll it to `business`, as a command does before it posts.
pub(crate) fn roll_phase(
    rt: &AccountTypeRuntime,
    row: &AccountRow,
    business: Date,
) -> Result<RollPhase, LedgerError> {
    let (mut acc, pending) = dayend::load(rt, row)?;
    let rolled = dayend::roll_to(
        rt,
        row.id,
        &mut acc,
        row.open_day,
        pending,
        row.day_end_failed,
        business,
        row.failure_announced,
        business,
    )?;
    let pending = rolled
        .pending
        .clone()
        .map(|p| dayend::store_pending(rt, p))
        .transpose()?;
    let failed = rolled.failed;
    Ok(RollPhase {
        acc,
        rolled,
        pending,
        failed,
    })
}

/// A command's second phase, on the rolled account: check, post or reject, the next pending
/// day-end, the announcement and the row's update.
pub(crate) fn post_phase(
    rt: &AccountTypeRuntime,
    row: &AccountRow,
    cmd: &Posting,
    business: Date,
    value_date: Date,
    mut history: Vec<Transaction>,
    phase: RollPhase,
) -> Result<Decision, LedgerError> {
    let RollPhase {
        mut acc,
        rolled,
        mut pending,
        mut failed,
    } = phase;
    let step = if let Some(day) = failed.filter(|d| *d < business) {
        Step::UnderRepair(day)
    } else if let Some(reason) = invalid(rt, row, cmd, business, value_date) {
        Step::Rejected {
            reason: reason.into(),
            rule: "command".into(),
        }
    } else {
        let ext = ExternalTransaction {
            transaction_type: cmd.kind.posting_type().into(),
            amount: cmd.amount,
            value_date,
        };
        let outcome = if value_date == business {
            rt.post(&mut acc, &ext)?
        } else {
            history.extend(
                rolled
                    .days
                    .iter()
                    .flat_map(|d| d.postings.iter())
                    .filter(|t| t.value_date >= value_date)
                    .cloned(),
            );
            history.sort_by_key(|t| t.sequence);
            rt.post_back_valued(&mut acc, &ext, &history)?
        };
        match outcome {
            PostOutcome::Posted => {
                let postings = dayend::take_postings(rt, &mut acc);
                (pending, failed) = dayend::pending_or_flag(rt, row.id, &acc, business)?;
                Step::Posted(postings)
            }
            PostOutcome::Rejected { reason, rule } => Step::Rejected { reason, rule },
            other => return Err(LedgerError::Engine(format!("unexpected outcome {other:?}"))),
        }
    };
    let (announced, announce) = dayend::announcement(
        Announcer::Command,
        row.day_end_failed,
        row.failure_announced,
        row.failed_through,
        failed,
        business,
    );
    let update = AccountUpdate {
        open_day: rolled.open_day,
        engine_state: serde_json::to_value(rt.save_state(&acc)?)?,
        pending,
        version: row.version,
        day_end_failed: failed,
        failure_announced: announced,
        failed_through: announce.map(|a| a.day).or(row.failed_through),
        last_hash: row.last_hash.clone(),
    };
    Ok(Decision {
        rolled,
        announce,
        step,
        update,
    })
}

/// An amount a command may carry: more than zero, at most 2 decimal places (`10.000` is 2),
/// and less than 10^28. The intake checks it before queueing; the ledger checks it again.
pub fn amount_is_valid(amount: Decimal) -> bool {
    amount > Decimal::ZERO && amount.normalize().scale() <= 2 && amount < MAX_AMOUNT
}

/// The earliest value date a command decided on `business` may carry for an account opened
/// on `opened_on`: [`invalid`]'s windows for a command with no `accepted_on` (every API
/// command), the request window and the product's back-value window, whichever is shorter.
/// A test proves the two agree.
pub fn earliest_value_date(rt: &AccountTypeRuntime, opened_on: Date, business: Date) -> Date {
    let days = REQUEST_WINDOW_DAYS.min(i64::from(rt.product().max_back_value_days));
    let earliest = business
        .checked_sub(jiff::Span::new().days(days))
        .unwrap_or(business);
    earliest.max(opened_on)
}

/// The command's rejection reason, if it breaks a rule of docs/business/deposit-account.md.
fn invalid(
    rt: &AccountTypeRuntime,
    row: &AccountRow,
    cmd: &Posting,
    business: Date,
    value_date: Date,
) -> Option<&'static str> {
    if !amount_is_valid(cmd.amount) {
        return Some("invalid_amount");
    }
    let accepted = cmd.accepted_on.unwrap_or(business).min(business);
    let days_before = |a: Date, b: Date| (a - b).get_days() as i64;
    let max_back = i64::from(rt.product().max_back_value_days);
    let bad = value_date > accepted
        || days_before(accepted, value_date) > REQUEST_WINDOW_DAYS
        || value_date < row.opened_on
        || days_before(business, value_date) > max_back;
    bad.then_some("invalid_value_date")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(opened_on: Date) -> AccountRow {
        AccountRow {
            id: 1,
            transit_id: 1,
            time_zone: "America/Toronto".into(),
            product: "everyday_savings".into(),
            opened_on,
            open_day: opened_on,
            engine_state: serde_json::Value::Null,
            pending: None,
            version: 0,
            day_end_failed: None,
            failure_announced: false,
            failed_through: None,
            last_hash: None,
        }
    }

    /// `earliest_value_date` is `invalid`'s value-date rule for an API command (no
    /// `accepted_on`): every date from it to the business date passes, the day before fails.
    #[test]
    fn the_earliest_value_date_agrees_with_the_command_check() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../products/everyday_savings.v2.json"
        );
        let rt = crate::product::load(std::path::Path::new(path)).unwrap();
        let base: Date = "2027-03-01".parse().unwrap();
        for open_offset in 0..15i64 {
            for business_offset in 0..15i64 {
                let opened = base
                    .checked_add(jiff::Span::new().days(open_offset))
                    .unwrap();
                let business = opened
                    .checked_add(jiff::Span::new().days(business_offset))
                    .unwrap();
                let r = row(opened);
                let earliest = earliest_value_date(&rt, opened, business);
                let cmd = |value_date| Posting {
                    txn_id: Uuid::nil(),
                    account_id: 1,
                    kind: Kind::Deposit,
                    amount: Decimal::ONE,
                    value_date,
                    accepted_on: None,
                };
                let mut d = business.checked_sub(jiff::Span::new().days(20)).unwrap();
                while d <= business {
                    let ok = invalid(&rt, &r, &cmd(d), business, d).is_none();
                    assert_eq!(
                        ok,
                        d >= earliest,
                        "opened {opened} business {business} value {d}"
                    );
                    d = d.tomorrow().unwrap();
                }
            }
        }
    }
}
