//! The GL and read-store checks (Task 6, contract 5): reconciliation's totals for a reported
//! day compared with one source's, in `reports/dt=D/transit=T/checks-<source>.json`, written
//! when that source closes the day.
use crate::error::ReconError;
use crate::report::{DayReport, Total};
use futures::future::BoxFuture;
use jiff::civil::Date;
use jiff::{SignedDuration, Timestamp};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// How long after a day is reported a source may leave it unclosed before it is logged, and
/// how often it is logged again while it stays so.
pub const OVERDUE: SignedDuration = SignedDuration::from_hours(24);

/// One source's view of a transit's day, once it has closed the day.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceDay {
    /// The accounts it counted on the day (contract 4's `counts_on`).
    pub accounts: BTreeSet<i64>,
    /// The counted accounts it took as announced failed for the day when it closed it
    /// (`AccountProgress::announced_failed_for`).
    pub failed: BTreeSet<i64>,
    /// Count and sum per (`posting_type`, `adjustment`), in the event's own sign.
    pub totals: BTreeMap<(String, bool), (u64, Decimal)>,
    /// The posting types it keeps, if not every one.
    pub posting_types: Option<BTreeSet<String>>,
    /// Files whose length or SHA-256 differs from the source's own manifest: a finding, never
    /// retried (the day never changes). With any, the totals are not compared.
    pub damaged: Vec<String>,
}

/// The GL or the read store.
pub trait Source: Send + Sync {
    /// `gl` or `readstore`: the check object's name.
    fn name(&self) -> &str;
    /// `None` until the source has closed the day. `counted` are the accounts reconciliation
    /// counted for it: the read store judges the day closed by them (contract 5).
    fn day<'a>(
        &'a self,
        transit: i32,
        day: Date,
        counted: &'a [i64],
    ) -> BoxFuture<'a, Result<Option<SourceDay>, ReconError>>;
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

/// `reports/dt=D/transit=T/checks-<source>.json`: one source's comparison.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Check {
    pub source: String,
    pub transit_id: i32,
    pub day: Date,
    pub differences: Vec<Difference>,
    /// Counted by reconciliation, not by the source: the late-opening race.
    pub missing_accounts: Vec<i64>,
    /// Counted by the source, not by reconciliation.
    pub unknown_accounts: Vec<i64>,
    /// The source's announced-failed list: reported, not compared (a later repair closes the
    /// day, so a source and reconciliation reading at different times can both be right).
    pub source_failed: Vec<i64>,
    /// Counted accounts the source took as announced failed and reconciliation holds closed:
    /// their `day_closed` for the day came after the source closed it (LedgerTM addition 4).
    pub late_day_closed: Vec<i64>,
    /// The source's files that do not match its manifest; the totals are not compared then.
    pub damaged: Vec<String>,
}

impl Check {
    pub fn path(&self) -> String {
        path(self.transit_id, self.day, &self.source)
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec_pretty(self).expect("check serialises")
    }
}

/// `reports/dt=D/transit=T/checks-<source>.json`.
pub fn path(transit: i32, day: Date, source: &str) -> String {
    format!("reports/dt={day}/transit={transit}/checks-{source}.json")
}

/// What a reported day keeps for its checks: its totals, its failed list and the accounts it
/// counted, not its lines.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ours {
    pub transit_id: i32,
    pub day: Date,
    pub counted: Vec<i64>,
    pub failed: Vec<i64>,
    pub totals: Vec<Total>,
}

impl Ours {
    pub fn of(report: &DayReport, counted: Vec<i64>) -> Ours {
        Ours {
            transit_id: report.transit_id,
            day: report.day,
            counted,
            failed: report.accounts.failed.clone(),
            totals: report.totals.clone(),
        }
    }
}

/// Compare a reported day with one source's: totals per (`posting_type`, `adjustment`),
/// summed over the report's event types and items.
pub fn compare(ours: &Ours, name: &str, s: &SourceDay) -> Check {
    let kept = |pt: &str| {
        s.posting_types
            .as_ref()
            .is_none_or(|types| types.contains(pt))
    };
    let mut summed: BTreeMap<(String, bool), (u64, Decimal)> = BTreeMap::new();
    for t in ours.totals.iter().filter(|t| kept(&t.posting_type)) {
        let e = summed
            .entry((t.posting_type.clone(), t.adjustment))
            .or_default();
        e.0 += t.count;
        e.1 += t.amount;
    }
    let keys: BTreeSet<&(String, bool)> = summed
        .keys()
        .chain(s.totals.keys().filter(|(pt, _)| kept(pt)))
        .collect();
    let zero = (0, Decimal::ZERO);
    let mut differences = Vec::new();
    for k in keys.into_iter().filter(|_| s.damaged.is_empty()) {
        let o = summed.get(k).copied().unwrap_or(zero);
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
    let counted: BTreeSet<i64> = ours.counted.iter().copied().collect();
    let late_day_closed = s
        .failed
        .iter()
        .filter(|id| counted.contains(id) && !ours.failed.contains(id))
        .copied()
        .collect();
    Check {
        source: name.to_string(),
        transit_id: ours.transit_id,
        day: ours.day,
        differences,
        missing_accounts: counted.difference(&s.accounts).copied().collect(),
        unknown_accounts: s.accounts.difference(&counted).copied().collect(),
        source_failed: s.failed.iter().copied().collect(),
        late_day_closed,
        damaged: s.damaged.clone(),
    }
}

/// A reported day whose checks are not all written; saved in the checkpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingCheck {
    ours: Ours,
    reported_at: Timestamp,
    /// The sources whose check is built.
    checked: BTreeSet<String>,
    /// When each source still waiting was last logged as overdue.
    logged: BTreeMap<String, Timestamp>,
}

type Key = (i32, Date, String);

/// The checks of every reported day not yet written for every source. Pure: the runner asks
/// the sources and passes their answers in. A source's first answer for a day is final.
#[derive(Debug, Default)]
pub struct Checker {
    sources: Vec<String>,
    pending: BTreeMap<(i32, Date), PendingCheck>,
    /// Answers not yet built into a check.
    answers: BTreeMap<Key, SourceDay>,
}

impl Checker {
    pub fn new(sources: Vec<String>) -> Checker {
        Checker {
            sources,
            ..Default::default()
        }
    }

    /// The checker as `save` left it.
    pub fn restore(sources: Vec<String>, saved: Vec<PendingCheck>) -> Checker {
        let pending = saved
            .into_iter()
            .map(|p| ((p.ours.transit_id, p.ours.day), p))
            .collect();
        Checker {
            sources,
            pending,
            answers: BTreeMap::new(),
        }
    }

    /// The days still waiting for a check, for the checkpoint. Answers not yet built are not
    /// saved: their sources are asked again.
    pub fn save(&self) -> Vec<PendingCheck> {
        self.pending.values().cloned().collect()
    }

    /// A day reported at `now`.
    pub fn reported(&mut self, ours: Ours, now: Timestamp) {
        if self.sources.is_empty() {
            return;
        }
        let k = (ours.transit_id, ours.day);
        let p = PendingCheck {
            ours,
            reported_at: now,
            checked: BTreeSet::new(),
            logged: BTreeMap::new(),
        };
        self.pending.insert(k, p);
    }

    fn open(&self, p: &PendingCheck, source: &str) -> bool {
        let (t, d) = (p.ours.transit_id, p.ours.day);
        !p.checked.contains(source) && !self.answers.contains_key(&(t, d, source.to_string()))
    }

    /// The (transit, day, source) still to ask, with the accounts the day counted.
    pub fn waiting(&self) -> Vec<(i32, Date, String, Vec<i64>)> {
        let mut out = Vec::new();
        for ((t, d), p) in &self.pending {
            for s in &self.sources {
                if self.open(p, s) {
                    out.push((*t, *d, s.clone(), p.ours.counted.clone()));
                }
            }
        }
        out
    }

    /// A source's answer for a reported day: only the first is kept.
    pub fn answered(&mut self, transit: i32, day: Date, source: &str, answer: SourceDay) {
        let Some(p) = self.pending.get(&(transit, day)) else {
            return;
        };
        if self.open(p, source) {
            self.answers
                .insert((transit, day, source.to_string()), answer);
        }
    }

    /// A check for every source's answer; each is built once. A day leaves the checker once
    /// every source has its check.
    pub fn due(&mut self) -> Vec<Check> {
        let mut out = Vec::new();
        for ((t, d, s), answer) in std::mem::take(&mut self.answers) {
            let p = self
                .pending
                .get_mut(&(t, d))
                .expect("answered a pending day");
            out.push(compare(&p.ours, &s, &answer));
            p.checked.insert(s);
        }
        let sources = &self.sources;
        self.pending
            .retain(|_, p| !sources.iter().all(|s| p.checked.contains(s)));
        out
    }

    /// The (transit, day, source) still waiting `OVERDUE` after the day was reported, to log:
    /// each at most once per `OVERDUE` until the source closes the day.
    pub fn overdue(&mut self, now: Timestamp) -> Vec<(i32, Date, String)> {
        let mut out = Vec::new();
        for ((t, d), p) in &mut self.pending {
            if now < p.reported_at + OVERDUE {
                continue;
            }
            for s in &self.sources {
                let k = (*t, *d, s.clone());
                if p.checked.contains(s) || self.answers.contains_key(&k) {
                    continue;
                }
                if p.logged.get(s).is_none_or(|l| now >= *l + OVERDUE) {
                    p.logged.insert(s.clone(), now);
                    out.push(k);
                }
            }
        }
        out
    }

    /// The kind of a late arrival on a reported day whose GL check is built: its `day_closed`
    /// came after the GL closed the day (LedgerTM addition 4). A reported day no longer pending
    /// has every check built.
    pub fn late_kind(&self, transit: i32, day: Date) -> Option<&'static str> {
        let gl = self.sources.iter().any(|s| s == "gl");
        let built = self
            .pending
            .get(&(transit, day))
            .is_none_or(|p| p.checked.contains("gl"));
        (gl && built).then_some("day_closed_after_gl")
    }
}
