//! A posting's preview: the command's own decision on a read-only snapshot, never written.
//!
//! [`read`] reads what [`crate::commands::post_with`] reads, without locks, in the caller's
//! read-only transaction; [`compute`] runs the command's two phases (`roll_phase`,
//! `post_phase`) on it and keeps the state between them, so "before" and "after" differ by the
//! posting alone. The caller rolls its transaction back. Nothing here writes.
use crate::clock::{self, Clock};
use crate::commands::{self, Outcome, Posting, Step, canonical};
use crate::prepared::Prepared;
use crate::store::{self, AccountRow};
use crate::view::{self, ClosedDay, Names, PostingView, StateView, ViewError};
use jiff::civil::Date;
use serde::Serialize;
use tokio_postgres::GenericClient;
use transaction_rules::{AccountState, AccountTypeRuntime, Transaction};

/// What [`read`] read.
pub enum Read {
    /// The `txn_id` was decided for this same command: its stored outcome.
    Decided(Outcome),
    Account(Box<AccountRead>),
}

pub struct AccountRead {
    row: AccountRow,
    business: Date,
    history: Vec<Transaction>,
}

/// The preview's outcome: what the commit would answer.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum PreviewOutcome {
    Accepted {
        booking_date: Date,
        value_date: Date,
    },
    Rejected {
        reason: String,
        rule: String,
    },
    UnderRepair {
        day: Date,
    },
    /// The `txn_id` was decided before: the commit answers this stored outcome.
    AlreadyDecided {
        outcome: Outcome,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Preview {
    pub outcome: PreviewOutcome,
    /// The account's version the preview read; absent for an already decided `txn_id`.
    pub as_of: Option<i64>,
    pub business_date: Option<Date>,
    /// The days the command would close before posting.
    pub rolled: Vec<ClosedDay>,
    /// What the command itself would book: the posting, its triggers, the adjustments.
    pub postings: Vec<PostingView>,
    /// The account after the roll, before the posting.
    pub before: Option<StateView>,
    /// The account as the command would leave it.
    pub after: Option<StateView>,
}

/// The reads of a preview, in `c`'s (read-only) transaction.
pub async fn read(
    c: &impl GenericClient,
    rt: &AccountTypeRuntime,
    clock: Clock,
    cmd: &Posting,
) -> Result<Read, ViewError> {
    let p = Prepared::off();
    if let Some((stored, outcome)) = store::outcome(c, &p, cmd.txn_id).await? {
        if stored != canonical(cmd) {
            return Err(ViewError::Conflict(format!(
                "{} was a different command",
                cmd.txn_id
            )));
        }
        return Ok(Read::Decided(serde_json::from_value(outcome)?));
    }
    let (row, version) = store::read_account(c, &p, cmd.account_id)
        .await?
        .ok_or_else(|| ViewError::NotFound(format!("account {}", cmd.account_id)))?;
    view::require_match(rt, row.id, &row.product, version)?;
    let now = clock::now(c, &p, clock).await?;
    let business = clock::business_date(clock::date_in(now, &row.time_zone)?, row.open_day);
    // as `post_with` reads it
    let history = if cmd.value_date < business && cmd.value_date >= row.opened_on {
        store::history(c, &p, row.id, cmd.value_date).await?
    } else {
        Vec::new()
    };
    Ok(Read::Account(Box::new(AccountRead {
        row,
        business,
        history,
    })))
}

/// The engine work of a preview: the command's two phases on what [`read`] read.
pub fn compute(rt: &AccountTypeRuntime, read: Read, cmd: &Posting) -> Result<Preview, ViewError> {
    let a = match read {
        Read::Decided(outcome) => {
            return Ok(Preview {
                outcome: PreviewOutcome::AlreadyDecided { outcome },
                as_of: None,
                business_date: None,
                rolled: Vec::new(),
                postings: Vec::new(),
                before: None,
                after: None,
            });
        }
        Read::Account(a) => *a,
    };
    let names = Names::of(rt, true);
    let AccountRead {
        row,
        business,
        history,
    } = a;
    let phase = commands::roll_phase(rt, &row, business)
        .map_err(|e| ViewError::Conflict(format!("the roll stopped: {e}")))?;
    let before = names.state(&rt.save_state(&phase.acc)?, phase.rolled.pending.as_ref());
    let rolled = phase.rolled.days.iter().map(|d| names.rolled(d)).collect();
    let d = commands::post_phase(rt, &row, cmd, business, cmd.value_date, history, phase)?;
    let after_state: AccountState = serde_json::from_value(d.update.engine_state.clone())?;
    let after_pending = view::stored_pending(rt, d.update.pending.as_ref())?;
    let (outcome, postings) = match &d.step {
        Step::Posted(postings) => (
            PreviewOutcome::Accepted {
                booking_date: business,
                value_date: cmd.value_date,
            },
            names.postings(postings),
        ),
        Step::Rejected { reason, rule } => (
            PreviewOutcome::Rejected {
                reason: reason.clone(),
                rule: rule.clone(),
            },
            Vec::new(),
        ),
        Step::UnderRepair(day) => (PreviewOutcome::UnderRepair { day: *day }, Vec::new()),
    };
    Ok(Preview {
        outcome,
        as_of: Some(row.version),
        business_date: Some(business),
        rolled,
        postings,
        before: Some(before),
        after: Some(names.state(&after_state, after_pending.as_ref())),
    })
}

/// [`read`] then [`compute`], in `c`'s transaction.
pub async fn preview(
    c: &impl GenericClient,
    rt: &AccountTypeRuntime,
    clock: Clock,
    cmd: &Posting,
) -> Result<Preview, ViewError> {
    let r = read(c, rt, clock, cmd).await?;
    compute(rt, r, cmd)
}
