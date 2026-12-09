//! The day-end report and a late arrival, and the ledger check that goes into both.
use crate::posting::{LineKey, Posting};
use crate::state::{LedgerRead, PositionBreak};
use completeness::AccountProgress;
use jiff::civil::Date;
use ledger::repair::AccountSnapshot;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LedgerBreakKind {
    /// A posting booked on the day on one side only, or with other fields.
    Posting,
    /// The same last version with another hash.
    Hash,
    /// The ledger is behind the version reconciliation applied.
    Version,
    /// The ledger has no such account, or has it in another transit.
    Account,
}

/// A difference between what reconciliation received and the ledger's read.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct LedgerBreak {
    pub account_id: i64,
    pub kind: LedgerBreakKind,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Accounts {
    pub counted: u32,
    pub closed: u32,
    pub failed: Vec<i64>,
    pub repaired: Vec<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Line {
    pub event_type: String,
    pub posting_type: String,
    pub adjustment: bool,
    pub item: Option<String>,
    pub value_date: Date,
    pub count: u64,
    pub amount: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Total {
    pub event_type: String,
    pub posting_type: String,
    pub adjustment: bool,
    pub item: Option<String>,
    pub count: u64,
    pub amount: Decimal,
}

/// `reports/dt=D/transit=T/day-end.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DayReport {
    pub transit_id: i32,
    pub day: Date,
    pub accounts: Accounts,
    pub lines: Vec<Line>,
    pub totals: Vec<Total>,
    pub rejections: BTreeMap<String, u32>,
    pub position_breaks: Vec<PositionBreak>,
    pub ledger_breaks: Vec<LedgerBreak>,
    pub balanced: bool,
}

/// `reports/dt=D/transit=T/late/<account_id>.json`: one account's day, in the report's shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LateArrival {
    pub transit_id: i32,
    pub day: Date,
    pub account_id: i64,
    /// `day_closed_after_gl` when the day's `checks-gl.json` was already built (LedgerTM
    /// addition 4); absent otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    pub lines: Vec<Line>,
    pub totals: Vec<Total>,
    pub rejections: BTreeMap<String, u32>,
    pub position_breaks: Vec<PositionBreak>,
    pub ledger_breaks: Vec<LedgerBreak>,
}

impl DayReport {
    pub fn path(&self) -> String {
        format!(
            "reports/dt={}/transit={}/day-end.json",
            self.day, self.transit_id
        )
    }

    /// Pretty JSON; every list is sorted, so equal reports give equal bytes.
    pub fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec_pretty(self).expect("a report serialises")
    }
}

impl LateArrival {
    pub fn path(&self) -> String {
        format!(
            "reports/dt={}/transit={}/late/{}.json",
            self.day, self.transit_id, self.account_id
        )
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec_pretty(self).expect("a late arrival serialises")
    }
}

fn event_type(posting_type: &str, adjustment: bool) -> (String, Option<String>) {
    match ledger::events::posting_event_type(posting_type, adjustment) {
        Ok((e, item)) => (e.to_string(), item.map(str::to_string)),
        Err(_) => ("unknown".to_string(), None),
    }
}

/// Lines and totals of `postings`, sorted by their keys.
pub(crate) fn lines<'a>(postings: impl Iterator<Item = &'a Posting>) -> (Vec<Line>, Vec<Total>) {
    let mut lines: BTreeMap<LineKey, (u64, Decimal)> = BTreeMap::new();
    let mut totals: BTreeMap<(String, bool), (u64, Decimal)> = BTreeMap::new();
    for p in postings {
        let l = lines.entry(p.line()).or_default();
        l.0 += 1;
        l.1 += p.amount;
        let t = totals
            .entry((p.posting_type.clone(), p.adjustment))
            .or_default();
        t.0 += 1;
        t.1 += p.amount;
    }
    let lines = lines
        .into_iter()
        .map(|(k, (count, amount))| {
            let (event_type, item) = event_type(&k.posting_type, k.adjustment);
            Line {
                event_type,
                posting_type: k.posting_type,
                adjustment: k.adjustment,
                item,
                value_date: k.value_date,
                count,
                amount: amount.normalize(),
            }
        })
        .collect();
    let totals = totals
        .into_iter()
        .map(|((posting_type, adjustment), (count, amount))| {
            let (event_type, item) = event_type(&posting_type, adjustment);
            Total {
                event_type,
                posting_type,
                adjustment,
                item,
                count,
                amount: amount.normalize(),
            }
        })
        .collect();
    (lines, totals)
}

/// The version-and-hash part of the ledger check, for a read sent with the account's progress
/// as it is now.
pub fn compare_last(progress: &AccountProgress, s: &AccountSnapshot) -> Option<LedgerBreak> {
    compare_read(progress, progress.last, s)
}

/// The version-and-hash part of the ledger check of a read sent when `sent` was the version
/// applied: a ledger behind `sent`, or a version whose hash differs from the one received for
/// it. Events applied while the read was in flight are not a break: the ledger answered before
/// or as they were committed. The hash is looked up in `progress` at report time, not
/// snapshotted at send, so a version whose hash was pruned is not hash-checked.
pub fn compare_read(
    progress: &AccountProgress,
    sent: i64,
    s: &AccountSnapshot,
) -> Option<LedgerBreak> {
    let account_id = progress.account_id;
    if s.version < sent {
        return Some(LedgerBreak {
            account_id,
            kind: LedgerBreakKind::Version,
            detail: format!("ledger at version {}, applied {sent}", s.version),
        });
    }
    let held = progress
        .hashes
        .get(&s.version)
        .and_then(|k| k.hash.as_ref());
    if let Some(h) = held {
        if s.last_hash.as_ref() != Some(h) {
            return Some(LedgerBreak {
                account_id,
                kind: LedgerBreakKind::Hash,
                detail: format!(
                    "version {}: ledger hash {:?}, received {h}",
                    s.version, s.last_hash
                ),
            });
        }
    }
    None
}

/// The ledger check of one account for `day` of `transit`: `held` are the postings received
/// booked on `day`.
pub(crate) fn ledger_breaks(
    progress: &AccountProgress,
    transit: i32,
    day: Date,
    held: Option<&BTreeMap<i64, Posting>>,
    read: &LedgerRead,
) -> Vec<LedgerBreak> {
    let account_id = progress.account_id;
    let Some(s) = &read.snapshot else {
        return vec![LedgerBreak {
            account_id,
            kind: LedgerBreakKind::Account,
            detail: "not in the ledger".into(),
        }];
    };
    if s.transit_id != transit {
        return vec![LedgerBreak {
            account_id,
            kind: LedgerBreakKind::Account,
            detail: format!("in transit {} in the ledger", s.transit_id),
        }];
    }
    let mut breaks = Vec::new();
    let ledger: BTreeMap<i64, Posting> = s
        .postings
        .iter()
        .filter(|p| p.booking_date == day)
        .map(|p| (p.sequence, Posting::from_snapshot(p)))
        .collect();
    let empty = BTreeMap::new();
    let held = held.unwrap_or(&empty);
    let sequences: std::collections::BTreeSet<i64> =
        ledger.keys().chain(held.keys()).copied().collect();
    for seq in sequences {
        let detail = match (ledger.get(&seq), held.get(&seq)) {
            (Some(l), Some(h)) if l == h => continue,
            (Some(l), Some(h)) => format!("sequence {seq}: ledger {l:?}, received {h:?}"),
            (Some(l), None) => format!("sequence {seq}: in the ledger only, {l:?}"),
            (None, Some(h)) => format!("sequence {seq}: received only, {h:?}"),
            (None, None) => continue,
        };
        breaks.push(LedgerBreak {
            account_id,
            kind: LedgerBreakKind::Posting,
            detail,
        });
    }
    breaks.extend(compare_read(progress, read.sent, s));
    breaks
}
