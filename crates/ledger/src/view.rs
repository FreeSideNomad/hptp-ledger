//! What the account views and dry-runs answer (`crate::query`, `crate::preview`,
//! `crate::forecast`): engine figures with the product's names, and their errors.
//! Spec: docs/superpowers/specs/2026-12-11-account-ui-design.md in the research repository.
use crate::LedgerError;
use crate::dayend::{RolledDay, StoredPending};
use crate::product;
use jiff::civil::Date;
use rust_decimal::Decimal;
use serde::Serialize;
use std::fmt;
use transaction_rules::{AccountState, AccountTypeRuntime, Pending, Transaction};

/// Why a view or dry-run could not answer.
#[derive(Debug)]
pub enum ViewError {
    /// No such account.
    NotFound(String),
    /// The account's state forbids it: another product version, a failed day-end, a `txn_id`
    /// used for another command, a roll the engine refused.
    Conflict(String),
    /// The request asks for something out of range.
    Invalid(String),
    /// The database cannot be reached now; a retry may succeed.
    Unavailable(String),
    Ledger(LedgerError),
}

impl fmt::Display for ViewError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ViewError::NotFound(m)
            | ViewError::Conflict(m)
            | ViewError::Invalid(m)
            | ViewError::Unavailable(m) => f.write_str(m),
            ViewError::Ledger(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for ViewError {}

impl From<LedgerError> for ViewError {
    fn from(e: LedgerError) -> Self {
        match e {
            LedgerError::NotFound(m) => ViewError::NotFound(m),
            LedgerError::Conflict(m) => ViewError::Conflict(m),
            e => ViewError::Ledger(e),
        }
    }
}

impl From<tokio_postgres::Error> for ViewError {
    fn from(e: tokio_postgres::Error) -> Self {
        ViewError::Ledger(LedgerError::Db(e))
    }
}

impl From<serde_json::Error> for ViewError {
    fn from(e: serde_json::Error) -> Self {
        ViewError::Ledger(LedgerError::from(e))
    }
}

impl From<transaction_rules::Error> for ViewError {
    fn from(e: transaction_rules::Error) -> Self {
        ViewError::Ledger(LedgerError::from(e))
    }
}

/// Whether an account of `product` version `version` is the deployment's: the runtime's name,
/// and its version or one it lists as compatible. Only then are its positions and posting
/// types named from the runtime's product, and only then may the engine load it.
pub fn matches(rt: &AccountTypeRuntime, product: &str, version: i32) -> bool {
    let p = rt.product();
    let Ok(v) = u32::try_from(version) else {
        return false;
    };
    product == p.name && (v == p.version || p.compatible_versions.contains(&v))
}

/// [`matches`], or the `Conflict` the dry-runs answer.
pub fn require_match(
    rt: &AccountTypeRuntime,
    id: i64,
    product: &str,
    version: i32,
) -> Result<(), ViewError> {
    if matches(rt, product, version) {
        return Ok(());
    }
    let p = rt.product();
    Err(ViewError::Conflict(format!(
        "account {id} is {product} v{version}; this api runs {} v{}",
        p.name, p.version
    )))
}

/// The names of an account's positions and posting types: the runtime's product's when the
/// account matches, else `p0`, `p1`, … and `t0`, `t1`, ….
#[derive(Clone, Copy)]
pub struct Names<'a> {
    rt: Option<&'a AccountTypeRuntime>,
}

impl<'a> Names<'a> {
    pub fn of(rt: &'a AccountTypeRuntime, matches: bool) -> Names<'a> {
        Names {
            rt: matches.then_some(rt),
        }
    }

    pub fn position(&self, i: usize) -> String {
        self.rt
            .and_then(|rt| rt.product().positions.get(i).cloned())
            .unwrap_or_else(|| format!("p{i}"))
    }

    pub fn posting_type(&self, i: u16) -> String {
        self.rt
            .and_then(|rt| {
                rt.product()
                    .transaction_types
                    .get(usize::from(i))
                    .map(|t| t.name.clone())
            })
            .unwrap_or_else(|| format!("t{i}"))
    }

    pub fn positions(&self, values: &[Decimal]) -> Vec<Position> {
        values
            .iter()
            .enumerate()
            .map(|(i, v)| Position {
                name: self.position(i),
                amount: v.normalize(),
            })
            .collect()
    }

    pub fn posting(&self, t: &Transaction) -> PostingView {
        PostingView {
            sequence: t.sequence,
            transaction_type: self.posting_type(t.transaction_type),
            value_date: t.value_date,
            amount: t.amount.normalize(),
            system_generated: t.system_generated,
            parent: t.parent,
            adjustment: t.adjustment,
            positions_after: t
                .positions_after
                .iter()
                .map(|(i, v)| Position {
                    name: self.position(usize::from(*i)),
                    amount: v.normalize(),
                })
                .collect(),
        }
    }

    pub fn postings(&self, ts: &[Transaction]) -> Vec<PostingView> {
        ts.iter().map(|t| self.posting(t)).collect()
    }

    /// A pending day-end: its day, its postings and the positions at the end of that day.
    pub fn pending(&self, p: &Pending) -> PendingView {
        PendingView {
            day: p.day,
            postings: self.postings(&p.postings),
            positions: self.positions(&p.snapshot),
        }
    }

    /// The engine's state: the open day, the positions now, and the start-of-day positions of
    /// each day in the back-value window (the snapshots).
    pub fn state(&self, s: &AccountState, pending: Option<&Pending>) -> StateView {
        StateView {
            open_day: s.open_day,
            positions: self.positions(&s.positions),
            days: s
                .snapshots
                .iter()
                .map(|(day, values)| DayPositions {
                    day: *day,
                    positions: self.positions(values),
                })
                .collect(),
            pending: pending.map(|p| self.pending(p)),
        }
    }

    pub fn rolled(&self, d: &RolledDay) -> ClosedDay {
        ClosedDay {
            day: d.day,
            postings: self.postings(&d.postings),
            positions: self.positions(&d.positions),
        }
    }
}

/// The stored pending day-end, if it was computed by the runtime's product: one computed by
/// another is dropped at the next roll (`dayend::load`), so it is not shown.
pub fn stored_pending(
    rt: &AccountTypeRuntime,
    pending: Option<&serde_json::Value>,
) -> Result<Option<Pending>, ViewError> {
    let Some(v) = pending else {
        return Ok(None);
    };
    let stored: StoredPending = serde_json::from_value(v.clone())?;
    Ok((stored.product == product::fingerprint(rt)?).then_some(stored.pending))
}

/// A position's value. Decimals are normalised, so equal amounts have equal text.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Position {
    pub name: String,
    pub amount: Decimal,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PostingView {
    pub sequence: u64,
    pub transaction_type: String,
    pub value_date: Date,
    pub amount: Decimal,
    pub system_generated: bool,
    pub parent: Option<u64>,
    pub adjustment: bool,
    pub positions_after: Vec<Position>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PendingView {
    pub day: Date,
    pub postings: Vec<PostingView>,
    /// The positions at the end of `day`.
    pub positions: Vec<Position>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DayPositions {
    pub day: Date,
    pub positions: Vec<Position>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct StateView {
    pub open_day: Date,
    pub positions: Vec<Position>,
    /// The start-of-day positions of each day in the back-value window, oldest first.
    pub days: Vec<DayPositions>,
    pub pending: Option<PendingView>,
}

/// A day closed by a roll: its postings and its end-of-day positions.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ClosedDay {
    pub day: Date,
    pub postings: Vec<PostingView>,
    pub positions: Vec<Position>,
}
