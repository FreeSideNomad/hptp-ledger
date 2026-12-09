//! The core: every account's progress (contract 4) and what reconciliation adds to it, with no
//! I/O. The runner feeds it messages and the ledger's reads.
use crate::posting::{Payload, Posting};
use crate::rules::PositionRules;
use completeness::{AccountProgress, Decision, Diverged, Event, Resume, Tracker};
use jiff::Timestamp;
use jiff::civil::Date;
use ledger::repair::AccountSnapshot;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use transaction_rules::AccountType;

/// A `day_closed` position that differs from the recomputed one.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct PositionBreak {
    pub account_id: i64,
    pub day: Date,
    pub position: String,
    pub reported: Option<Decimal>,
    pub recomputed: Decimal,
}

/// What reconciliation keeps per account, beside its progress.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Account {
    /// The recomputed positions, in the product's order.
    pub positions: Vec<Decimal>,
    /// Postings by booking date, then `sequence`, for days not reported yet.
    pub postings: BTreeMap<Date, BTreeMap<i64, Posting>>,
    /// `transaction_rejected` by booking date, then reason.
    pub rejections: BTreeMap<Date, BTreeMap<String, u32>>,
    /// Position breaks by the `day_closed`'s booking date.
    pub position_breaks: BTreeMap<Date, Vec<PositionBreak>>,
    /// The days whose versions a repair skipped: [`from`, the snapshot's `open_day`].
    pub repaired: Option<(Date, Date)>,
}

impl Account {
    fn new(positions: usize) -> Account {
        Account {
            positions: vec![Decimal::ZERO; positions],
            postings: BTreeMap::new(),
            rejections: BTreeMap::new(),
            position_breaks: BTreeMap::new(),
            repaired: None,
        }
    }
}

/// What one message did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Handled {
    Applied,
    Duplicate,
    Malformed,
    Diverged,
    StillDiverged,
}

/// The ledger's read of an account for a day or a late arrival, and the version applied when
/// the read was sent: the ledger is checked against what was applied then, not against events
/// applied while the read was in flight.
#[derive(Debug, Clone, PartialEq)]
pub struct LedgerRead {
    pub sent: i64,
    /// `None`: the ledger has no such account.
    pub snapshot: Option<AccountSnapshot>,
}

/// What a ledger read did for a repair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resumed {
    Done,
    /// The snapshot's transit has an unreported day before the `from` read: read from it.
    ReadAgain {
        from: Date,
    },
    /// The snapshot is behind the version wanted: read again after `REPAIR_PAUSE`.
    Lagging,
    /// The ledger has no such account.
    Gone,
}

/// The saved state: every account's progress and what reconciliation keeps for it, the last
/// reported day per transit, and the late arrivals not written yet.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Saved {
    pub progress: Vec<AccountProgress>,
    pub accounts: BTreeMap<i64, Account>,
    pub reported: BTreeMap<i32, Date>,
    pub late: BTreeSet<(i32, Date, i64)>,
}

pub struct Recon {
    products: Vec<(AccountType, PositionRules)>,
    first_day: Date,
    pub(crate) tracker: Tracker,
    /// Every account id held in `tracker`.
    pub(crate) held: BTreeSet<i64>,
    pub(crate) accounts: BTreeMap<i64, Account>,
    pub(crate) reported: BTreeMap<i32, Date>,
    pub(crate) late: BTreeSet<(i32, Date, i64)>,
    /// While set, no account is marked a late arrival: after a start with no checkpoint, the
    /// accounts read until every partition reaches its mark were in the reports listed.
    pub quiet: bool,
}

impl Recon {
    /// `reported`: each transit's last reported day.
    pub fn new(
        products: Vec<AccountType>,
        first_day: Date,
        reported: BTreeMap<i32, Date>,
    ) -> Recon {
        Recon {
            products: products
                .into_iter()
                .map(|p| {
                    let r = PositionRules::new(&p);
                    (p, r)
                })
                .collect(),
            first_day,
            tracker: Tracker::default(),
            held: BTreeSet::new(),
            accounts: BTreeMap::new(),
            reported,
            late: BTreeSet::new(),
            quiet: false,
        }
    }

    pub fn restore(products: Vec<AccountType>, first_day: Date, saved: Saved) -> Recon {
        let mut r = Recon::new(products, first_day, saved.reported);
        for p in saved.progress {
            r.upsert(p);
        }
        r.accounts = saved.accounts;
        r.late = saved.late;
        r
    }

    pub fn save(&self) -> Saved {
        Saved {
            progress: self
                .held
                .iter()
                .filter_map(|id| self.tracker.get(*id).cloned())
                .collect(),
            accounts: self.accounts.clone(),
            reported: self.reported.clone(),
            late: self.late.clone(),
        }
    }

    pub fn account(&self, account_id: i64) -> Option<&Account> {
        self.accounts.get(&account_id)
    }

    pub fn progress(&self, account_id: i64) -> Option<&AccountProgress> {
        self.tracker.get(account_id)
    }

    /// The account's last version applied: what a ledger read sent now is checked against.
    pub fn applied(&self, account_id: i64) -> i64 {
        self.tracker.get(account_id).map_or(0, |p| p.last)
    }

    pub fn reported(&self) -> &BTreeMap<i32, Date> {
        &self.reported
    }

    /// Late arrivals not written yet: (transit, day, account).
    pub fn late_pending(&self) -> Vec<(i32, Date, i64)> {
        self.late.iter().copied().collect()
    }

    pub(crate) fn upsert(&mut self, p: AccountProgress) {
        self.held.insert(p.account_id);
        self.tracker.upsert(p);
    }

    fn remove(&mut self, account_id: i64) {
        self.held.remove(&account_id);
        self.tracker.remove(account_id);
        self.accounts.remove(&account_id);
        self.late.retain(|(_, _, id)| *id != account_id);
    }

    fn held_or_new(&self, account_id: i64) -> AccountProgress {
        self.tracker
            .get(account_id)
            .cloned()
            .unwrap_or_else(|| AccountProgress::new(account_id))
    }

    /// Mark the account diverged and due now: a ledger read for its day failed.
    pub fn diverge(&mut self, account_id: i64) {
        self.diverge_now(account_id, 0);
    }

    /// Mark the account diverged and due now, wanting at least `version` and its `last`.
    pub(crate) fn diverge_now(&mut self, account_id: i64, version: i64) {
        let mut p = self.held_or_new(account_id);
        let wanted = p
            .diverged
            .map_or(version, |d| d.wanted.max(version))
            .max(p.last);
        p.diverged = Some(Diverged::due_now(wanted));
        self.upsert(p);
    }

    fn rules(&self, product: Option<&str>, version: Option<i32>) -> Option<&PositionRules> {
        self.products
            .iter()
            .find(|(p, _)| Some(p.name.as_str()) == product && Some(p.version as i32) == version)
            .map(|(_, r)| r)
    }

    /// Handle one message of `events`: `key` is its Kafka key, `seen` its timestamp.
    pub fn handle(&mut self, key: &str, value: &[u8], seen: Timestamp) -> Handled {
        let e = match Event::parse(value) {
            Ok(e) => e,
            Err(m) => {
                tracing::warn!(key, "{m}");
                if let Ok(id) = key.parse() {
                    self.diverge_now(id, 0);
                }
                return Handled::Malformed;
            }
        };
        let payload = match Payload::parse(value) {
            Ok(p) => p,
            Err(m) => {
                tracing::warn!(account_id = e.account_id, version = e.version, "{m}");
                self.diverge_now(e.account_id, e.version);
                return Handled::Malformed;
            }
        };
        let mut p = self.held_or_new(e.account_id);
        match p.decide(&e) {
            Decision::Duplicate => {
                p.touch(e.version, seen);
                self.upsert(p);
                Handled::Duplicate
            }
            Decision::DuplicateLearnHash => {
                p.learn(&e, seen);
                self.upsert(p);
                Handled::Duplicate
            }
            Decision::Diverged(completeness::Why::StillDiverged) => {
                p.saw(e.version);
                self.upsert(p);
                Handled::StillDiverged
            }
            Decision::Diverged(why) => {
                tracing::warn!(
                    account_id = e.account_id,
                    version = e.version,
                    ?why,
                    "diverged"
                );
                self.diverge_now(e.account_id, e.version);
                Handled::Diverged
            }
            Decision::Apply => {
                p.apply(&e, seen);
                self.upsert(p);
                match self.effect(&e, payload) {
                    Ok(()) => Handled::Applied,
                    Err(err) => {
                        tracing::warn!(account_id = e.account_id, "{err}");
                        self.diverge_now(e.account_id, e.version);
                        Handled::Diverged
                    }
                }
            }
        }
    }

    fn effect(&mut self, e: &Event, payload: Payload) -> Result<(), crate::error::ReconError> {
        let id = e.account_id;
        let p = self.tracker.get(id).expect("just upserted");
        let rules = self
            .rules(p.product.as_deref(), p.product_version)
            .ok_or_else(|| {
                crate::error::ReconError::UnknownProduct(format!(
                    "{:?} v{:?}",
                    p.product, p.product_version
                ))
            })?
            .clone();
        if matches!(e.signal, completeness::Signal::Opened { .. }) {
            self.accounts
                .insert(id, Account::new(rules.positions().len()));
            self.mark_late(id);
        }
        let a = self
            .accounts
            .entry(id)
            .or_insert_with(|| Account::new(rules.positions().len()));
        match payload {
            Payload::Posting(posting) => {
                rules.move_by(&mut a.positions, &posting)?;
                a.postings
                    .entry(posting.booking_date)
                    .or_default()
                    .insert(posting.sequence, posting);
            }
            Payload::Rejected {
                booking_date,
                reason,
            } => {
                *a.rejections
                    .entry(booking_date)
                    .or_default()
                    .entry(reason)
                    .or_default() += 1;
            }
            Payload::DayClosed { day, positions } => {
                let breaks = rules.breaks(&a.positions, &positions);
                if !breaks.is_empty() {
                    let at = a.position_breaks.entry(e.booking_date).or_default();
                    for (position, reported, recomputed) in breaks {
                        at.push(PositionBreak {
                            account_id: id,
                            day,
                            position,
                            reported,
                            recomputed,
                        });
                    }
                }
            }
            Payload::Other => {}
        }
        Ok(())
    }

    /// The accounts held in `transit`, in id order.
    pub(crate) fn transit_accounts(&self, transit: i32) -> Vec<i64> {
        self.held
            .iter()
            .filter(|id| {
                self.tracker
                    .get(**id)
                    .is_some_and(|p| p.transit_id == Some(transit))
            })
            .copied()
            .collect()
    }

    /// Every transit an account held belongs to.
    pub(crate) fn transits(&self) -> BTreeSet<i32> {
        self.held
            .iter()
            .filter_map(|id| self.tracker.get(*id).and_then(|p| p.transit_id))
            .collect()
    }

    /// The first day of `transit` to report: the day after its last reported one, else its
    /// accounts' earliest `opened_on`, not before `first_day`.
    pub(crate) fn next_day(&self, transit: i32) -> Option<Date> {
        if let Some(d) = self.reported.get(&transit) {
            return d.tomorrow().ok();
        }
        self.transit_accounts(transit)
            .iter()
            .filter_map(|id| self.tracker.get(*id).and_then(|p| p.opened_on))
            .min()
            .map(|d| d.max(self.first_day))
    }

    /// The `from` of a repair read: the earliest unreported day of any transit held.
    pub fn repair_from(&self) -> Date {
        self.transits()
            .into_iter()
            .filter_map(|t| self.next_day(t))
            .min()
            .unwrap_or(self.first_day)
    }

    pub fn repairs_due(&self, now: Timestamp) -> Vec<i64> {
        self.tracker.retry_due(now)
    }

    /// The products to read the account with: its own if known, else every one.
    pub fn products_for(&self, account_id: i64) -> Vec<&AccountType> {
        let p = self.tracker.get(account_id);
        let own: Vec<&AccountType> = self
            .products
            .iter()
            .filter(|(a, _)| {
                p.is_some_and(|p| {
                    p.product.as_deref() == Some(a.name.as_str())
                        && p.product_version == Some(a.version as i32)
                })
            })
            .map(|(a, _)| a)
            .collect();
        if own.is_empty() {
            self.products.iter().map(|(a, _)| a).collect()
        } else {
            own
        }
    }

    /// A ledger read of the account for its repair, read with postings from `from`.
    pub fn resumed(
        &mut self,
        account_id: i64,
        from: Date,
        snapshot: Option<&AccountSnapshot>,
        now: Timestamp,
    ) -> Resumed {
        let held = self.held_or_new(account_id);
        match completeness::resume(snapshot, &held, None, now) {
            Resume::Gone => {
                tracing::warn!(account_id, "gone from the ledger");
                self.remove(account_id);
                Resumed::Gone
            }
            Resume::Lagging => Resumed::Lagging,
            Resume::Resumed {
                progress,
                identity_changed,
                ..
            } => {
                let s = snapshot.expect("resumed from a snapshot");
                let earliest = match self.reported.get(&s.transit_id) {
                    Some(d) => d.tomorrow().unwrap_or(*d),
                    None => {
                        let start = self.next_day(s.transit_id).unwrap_or(s.opened_on);
                        start.min(s.opened_on).max(self.first_day)
                    }
                };
                if earliest < from {
                    return Resumed::ReadAgain { from: earliest };
                }
                let Some(rules) = self
                    .rules(Some(&s.product), Some(s.product_version))
                    .cloned()
                else {
                    tracing::warn!(account_id, product = s.product, "unknown product");
                    self.failed_repair(account_id, now);
                    return Resumed::Done;
                };
                let first_held = !self.accounts.contains_key(&account_id);
                if identity_changed {
                    tracing::warn!(account_id, transit = s.transit_id, "identity changed");
                }
                let positions = rules
                    .positions()
                    .iter()
                    .map(|name| {
                        s.positions
                            .iter()
                            .find(|(n, _)| n == name)
                            .map_or(Decimal::ZERO, |(_, v)| *v)
                    })
                    .collect();
                let mut a = self
                    .accounts
                    .remove(&account_id)
                    .unwrap_or_else(|| Account::new(rules.positions().len()));
                a.positions = positions;
                a.postings.retain(|d, _| *d < from);
                for sp in &s.postings {
                    let p = Posting::from_snapshot(sp);
                    a.postings
                        .entry(p.booking_date)
                        .or_default()
                        .insert(p.sequence, p);
                }
                a.repaired = Some(match a.repaired {
                    Some((f, t)) => (f.min(from), t.max(s.open_day)),
                    None => (from, s.open_day),
                });
                self.accounts.insert(account_id, a);
                self.upsert(progress);
                if first_held || identity_changed {
                    self.mark_late(account_id);
                }
                Resumed::Done
            }
        }
    }

    /// A repair that failed at `now`: due again after `REPAIR_RETRY`.
    pub fn failed_repair(&mut self, account_id: i64, now: Timestamp) {
        let mut p = self.held_or_new(account_id);
        let last = p.last;
        p.fail_repair(now, last);
        self.upsert(p);
    }

    /// An account first held, or moved into its transit: a late arrival for every reported day
    /// of its transit on which it counts.
    fn mark_late(&mut self, account_id: i64) {
        if self.quiet {
            return;
        }
        let Some(p) = self.tracker.get(account_id) else {
            return;
        };
        let (Some(t), Some(opened_on)) = (p.transit_id, p.opened_on) else {
            return;
        };
        let Some(last) = self.reported.get(&t).copied() else {
            return;
        };
        let mut d = opened_on.max(self.first_day);
        while d <= last {
            if p.counts_on(d) {
                self.late.insert((t, d, account_id));
            }
            match d.tomorrow() {
                Ok(n) => d = n,
                Err(_) => break,
            }
        }
    }
}

impl Recon {
    /// Each transit's next day to report, when it is ready: every account counting on it is
    /// done for it (contract 4), and some account is done for it by an event of its own.
    pub fn ready(&self) -> Vec<(i32, Date)> {
        self.transits()
            .into_iter()
            .filter_map(|t| self.next_day(t).map(|d| (t, d)))
            .filter(|(t, d)| self.is_ready(*t, *d))
            .collect()
    }

    fn is_ready(&self, t: i32, d: Date) -> bool {
        self.next_day(t) == Some(d)
            && self.tracker.is_complete(t, d)
            && self.transit_accounts(t).iter().any(|id| {
                self.tracker.get(*id).is_some_and(|p| {
                    p.closed_through.is_some_and(|c| c >= d)
                        || p.failed_through.is_some_and(|f| f >= d)
                })
            })
    }

    /// The accounts of `transit` that count on `day`, in id order.
    pub fn counted(&self, transit: i32, day: Date) -> Vec<i64> {
        self.transit_accounts(transit)
            .into_iter()
            .filter(|id| self.tracker.get(*id).is_some_and(|p| p.counts_on(day)))
            .collect()
    }

    /// The report of `day` for `transit`, from the ledger's read of every counted account;
    /// `None` if the day is no longer ready or an account counted has no read. Records the day
    /// as reported, drops its postings, rejections and breaks, and marks each account with a
    /// ledger break diverged and due now.
    pub fn report(
        &mut self,
        transit: i32,
        day: Date,
        reads: &BTreeMap<i64, LedgerRead>,
    ) -> Option<crate::report::DayReport> {
        use crate::report::{Accounts, DayReport, ledger_breaks, lines};
        if !self.is_ready(transit, day) {
            return None;
        }
        let counted = self.counted(transit, day);
        if counted.iter().any(|id| !reads.contains_key(id)) {
            return None;
        }
        let mut closed = 0;
        let mut failed = Vec::new();
        let mut repaired = Vec::new();
        let mut postings = Vec::new();
        let mut rejections: BTreeMap<String, u32> = BTreeMap::new();
        let mut position_breaks = Vec::new();
        let mut breaks = Vec::new();
        for id in &counted {
            let p = self.tracker.get(*id).expect("counted");
            if p.announced_failed_for(day) {
                failed.push(*id);
            } else {
                closed += 1;
            }
            let a = self.accounts.get(id);
            if a.and_then(|a| a.repaired)
                .is_some_and(|(f, t)| f <= day && day <= t)
            {
                repaired.push(*id);
            }
            let held = a.and_then(|a| a.postings.get(&day));
            postings.extend(held.into_iter().flat_map(|m| m.values()));
            if let Some(r) = a.and_then(|a| a.rejections.get(&day)) {
                for (reason, n) in r {
                    *rejections.entry(reason.clone()).or_default() += n;
                }
            }
            if let Some(b) = a.and_then(|a| a.position_breaks.get(&day)) {
                position_breaks.extend(b.iter().cloned());
            }
            breaks.extend(ledger_breaks(p, transit, day, held, &reads[id]));
        }
        let (lines, totals) = lines(postings.into_iter());
        position_breaks.sort();
        breaks.sort();
        let report = DayReport {
            transit_id: transit,
            day,
            accounts: Accounts {
                counted: counted.len() as u32,
                closed,
                failed,
                repaired,
            },
            lines,
            totals,
            rejections,
            balanced: position_breaks.is_empty() && breaks.is_empty(),
            position_breaks,
            ledger_breaks: breaks,
        };
        for b in &report.ledger_breaks {
            tracing::warn!(account_id = b.account_id, kind = ?b.kind, "{}", b.detail);
            self.diverge_now(b.account_id, 0);
        }
        self.reported.insert(transit, day);
        for id in self.transit_accounts(transit) {
            let late: BTreeSet<Date> = self
                .late
                .iter()
                .filter(|(t, _, a)| *t == transit && *a == id)
                .map(|(_, d, _)| *d)
                .collect();
            if let Some(a) = self.accounts.get_mut(&id) {
                let keep = |d: &Date| *d > day || late.contains(d);
                a.postings.retain(|d, _| keep(d));
                a.rejections.retain(|d, _| keep(d));
                a.position_breaks.retain(|d, _| keep(d));
                if a.repaired.is_some_and(|(_, t)| t <= day) {
                    a.repaired = None;
                }
            }
        }
        Some(report)
    }

    /// The late arrivals whose account is done for their day: ready to read and write.
    pub fn late_due(&self) -> Vec<(i32, Date, i64)> {
        self.late
            .iter()
            .filter(|(t, d, id)| {
                self.tracker
                    .get(*id)
                    .is_some_and(|p| p.transit_id == Some(*t) && p.is_done_for(*d))
            })
            .copied()
            .collect()
    }

    /// The late arrival of `account_id` on `day`, from the ledger's read; it is then written
    /// once, so it leaves the pending set, and the account's data for the day is dropped.
    pub fn late(
        &mut self,
        transit: i32,
        day: Date,
        account_id: i64,
        read: &LedgerRead,
    ) -> crate::report::LateArrival {
        use crate::report::{LateArrival, ledger_breaks, lines};
        self.late.remove(&(transit, day, account_id));
        let p = self.held_or_new(account_id);
        let a = self.accounts.get_mut(&account_id);
        let (held, rejections, mut position_breaks) = match a {
            Some(a) => (
                a.postings.remove(&day),
                a.rejections.remove(&day).unwrap_or_default(),
                a.position_breaks.remove(&day).unwrap_or_default(),
            ),
            None => (None, BTreeMap::new(), Vec::new()),
        };
        let (lines, totals) = lines(held.iter().flat_map(|m| m.values()));
        let mut breaks = ledger_breaks(&p, transit, day, held.as_ref(), read);
        breaks.sort();
        position_breaks.sort();
        for b in &breaks {
            tracing::warn!(account_id, kind = ?b.kind, "{}", b.detail);
        }
        if !breaks.is_empty() {
            self.diverge_now(account_id, 0);
        }
        LateArrival {
            transit_id: transit,
            day,
            account_id,
            kind: None,
            lines,
            totals,
            rejections,
            position_breaks,
            ledger_breaks: breaks,
        }
    }
}
