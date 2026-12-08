//! The GL and read-store checks (Task 6): reconciliation's totals for a reported day compared
//! with another consumer's, in `reports/dt=D/transit=T/checks.json`.
//!
//! No contract defines the GL's or the read store's outputs yet, so the adapters are not
//! written and the runner runs with no source: what is here is tested against fakes.
use crate::error::ReconError;
use crate::report::DayReport;
use jiff::civil::Date;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// One source's view of a transit's day, once it has closed the day.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceDay {
    /// The accounts it counted, if it says.
    pub accounts: Option<BTreeSet<i64>>,
    /// Count and sum per (`posting_type`, `adjustment`), in the event's own sign.
    pub totals: BTreeMap<(String, bool), (u64, Decimal)>,
    /// The posting types it keeps, if not every one.
    pub posting_types: Option<BTreeSet<String>>,
}

/// The GL or the read store.
#[allow(async_fn_in_trait)]
pub trait Source {
    fn name(&self) -> &str;
    /// `None` until the source has closed the day.
    async fn day(&self, transit: i32, day: Date) -> Result<Option<SourceDay>, ReconError>;
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Difference {
    pub posting_type: String,
    pub adjustment: bool,
    pub count: u64,
    pub amount: Decimal,
    pub source_count: u64,
    pub source_amount: Decimal,
}

/// One source's comparison.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Check {
    pub source: String,
    pub differences: Vec<Difference>,
    /// Counted by reconciliation, not by the source: the late-opening race.
    pub missing_accounts: Vec<i64>,
    /// Counted by the source, not by reconciliation.
    pub unknown_accounts: Vec<i64>,
    /// Accounts whose `day_closed` for the day reconciliation applied after it first saw the
    /// source's answer for the day (LedgerTM addition 2).
    pub late_day_closed: Vec<i64>,
}

/// Compare a report with one source's day.
pub fn compare(report: &DayReport, counted: &[i64], name: &str, s: &SourceDay) -> Check {
    let kept = |pt: &str| {
        s.posting_types
            .as_ref()
            .is_none_or(|types| types.contains(pt))
    };
    let ours: BTreeMap<(String, bool), (u64, Decimal)> = report
        .totals
        .iter()
        .filter(|t| kept(&t.posting_type))
        .map(|t| ((t.posting_type.clone(), t.adjustment), (t.count, t.amount)))
        .collect();
    let keys: BTreeSet<&(String, bool)> = ours
        .keys()
        .chain(s.totals.keys().filter(|(pt, _)| kept(pt)))
        .collect();
    let zero = (0, Decimal::ZERO);
    let mut differences = Vec::new();
    for k in keys {
        let o = ours.get(k).copied().unwrap_or(zero);
        let t = s.totals.get(k).copied().unwrap_or(zero);
        if o.0 != t.0 || o.1 != t.1 {
            differences.push(Difference {
                posting_type: k.0.clone(),
                adjustment: k.1,
                count: o.0,
                amount: o.1.normalize(),
                source_count: t.0,
                source_amount: t.1.normalize(),
            });
        }
    }
    let counted: BTreeSet<i64> = counted.iter().copied().collect();
    let (missing_accounts, unknown_accounts) = match &s.accounts {
        Some(a) => (
            counted.difference(a).copied().collect(),
            a.difference(&counted).copied().collect(),
        ),
        None => (Vec::new(), Vec::new()),
    };
    Check {
        source: name.to_string(),
        differences,
        missing_accounts,
        unknown_accounts,
        late_day_closed: Vec::new(),
    }
}

/// `reports/dt=D/transit=T/checks.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Checks {
    pub transit_id: i32,
    pub day: Date,
    pub checks: Vec<Check>,
}

impl Checks {
    pub fn path(&self) -> String {
        format!(
            "reports/dt={}/transit={}/checks.json",
            self.day, self.transit_id
        )
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec_pretty(self).expect("checks serialise")
    }
}

#[derive(Debug, Default)]
struct Pending {
    report: Option<(DayReport, Vec<i64>)>,
    /// Each source's answer, and the accounts closed for the day when it was first seen.
    answers: BTreeMap<String, (SourceDay, BTreeSet<i64>)>,
}

/// The checks of every reported day not written yet. Pure: the runner asks the sources and
/// passes their answers in.
#[derive(Debug, Default)]
pub struct Checker {
    sources: Vec<String>,
    pending: BTreeMap<(i32, Date), Pending>,
    written: BTreeSet<(i32, Date)>,
}

impl Checker {
    pub fn new(sources: Vec<String>) -> Checker {
        Checker {
            sources,
            ..Default::default()
        }
    }

    /// A source's answer for a day: only the first is kept. `closed` are the accounts of the
    /// transit reconciliation holds as closed for the day now.
    pub fn answered(
        &mut self,
        transit: i32,
        day: Date,
        source: &str,
        answer: SourceDay,
        closed: BTreeSet<i64>,
    ) {
        if self.written.contains(&(transit, day)) {
            return;
        }
        self.pending
            .entry((transit, day))
            .or_default()
            .answers
            .entry(source.to_string())
            .or_insert((answer, closed));
    }

    /// A day reported, with the accounts it counted.
    pub fn reported(&mut self, report: DayReport, counted: Vec<i64>) {
        if self.sources.is_empty() {
            return;
        }
        let k = (report.transit_id, report.day);
        self.pending.entry(k).or_default().report = Some((report, counted));
    }

    /// The days a source has not answered yet, to ask it about.
    pub fn waiting(&self) -> Vec<(i32, Date, String)> {
        let mut out = Vec::new();
        for ((t, d), p) in &self.pending {
            for s in &self.sources {
                if !p.answers.contains_key(s) {
                    out.push((*t, *d, s.clone()));
                }
            }
        }
        out
    }

    /// `checks.json` for every reported day every source has answered; each is built once.
    pub fn due(&mut self) -> Vec<Checks> {
        let done: Vec<(i32, Date)> = self
            .pending
            .iter()
            .filter(|(_, p)| {
                p.report.is_some() && self.sources.iter().all(|s| p.answers.contains_key(s))
            })
            .map(|(k, _)| *k)
            .collect();
        let mut out = Vec::new();
        for k in done {
            let p = self.pending.remove(&k).expect("pending");
            let (report, counted) = p.report.expect("reported");
            let checks = self
                .sources
                .iter()
                .map(|s| {
                    let (answer, closed_then) = &p.answers[s];
                    let mut c = compare(&report, &counted, s, answer);
                    c.late_day_closed = counted
                        .iter()
                        .filter(|id| {
                            !report.accounts.failed.contains(id)
                                && !closed_then.contains(id)
                                && answer.accounts.as_ref().is_none_or(|a| !a.contains(id))
                        })
                        .copied()
                        .collect();
                    c
                })
                .collect();
            self.written.insert(k);
            out.push(Checks {
                transit_id: k.0,
                day: k.1,
                checks,
            });
        }
        out
    }

    /// The kind of a late arrival on a day whose `checks.json` is already built: its
    /// `day_closed` came after the GL's answer.
    pub fn late_kind(&self, transit: i32, day: Date) -> Option<&'static str> {
        self.written
            .contains(&(transit, day))
            .then_some("day_closed_after_gl")
    }
}
