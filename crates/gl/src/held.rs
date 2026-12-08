//! What the GL holds in memory: contract 4's `Tracker`, each transit's days, and each transit's
//! account ids. The library's `Tracker` has `get` but no list of a transit's records, so the GL
//! keeps the ids (not a second copy of the records) for the manifest's counts.
use crate::days::{self, TransitDays};
use crate::files::Counts;
use crate::store::Loaded;
use completeness::{AccountProgress, Tracker};
use jiff::civil::Date;
use std::collections::{BTreeMap, BTreeSet};

/// The first day a repair reads from when nothing is written and no `GL_FIRST_DAY` is set: not
/// `Date::MIN`, which PostgreSQL refuses.
pub const EARLIEST: Date = Date::constant(1, 1, 1);

#[derive(Debug, Clone, Default)]
pub struct Held {
    pub tracker: Tracker,
    pub transits: BTreeMap<i32, TransitDays>,
    members: BTreeMap<i32, BTreeSet<i64>>,
    /// `GL_FIRST_DAY`.
    pub first_day: Option<Date>,
}

impl Held {
    pub fn new(loaded: Loaded, first_day: Option<Date>) -> Held {
        let mut h = Held {
            first_day,
            ..Held::default()
        };
        for (t, w) in loaded.written {
            h.transits.entry(t).or_default().written_through = Some(w);
        }
        for p in loaded.records {
            h.upsert(p);
        }
        h
    }

    pub fn get(&self, account_id: i64) -> Option<&AccountProgress> {
        self.tracker.get(account_id)
    }

    /// Hold `p`, moving it to its transit and moving that transit's days outwards.
    pub fn upsert(&mut self, p: AccountProgress) {
        self.unindex(p.account_id);
        if let Some(t) = p.transit_id {
            self.members.entry(t).or_default().insert(p.account_id);
            self.transits.entry(t).or_default().observe(&p);
        }
        self.tracker.upsert(p);
    }

    pub fn remove(&mut self, account_id: i64) {
        self.unindex(account_id);
        self.tracker.remove(account_id);
    }

    fn unindex(&mut self, account_id: i64) {
        let Some(t) = self.get(account_id).and_then(|p| p.transit_id) else {
            return;
        };
        if let Some(ids) = self.members.get_mut(&t) {
            ids.remove(&account_id);
        }
    }

    /// The records of `transit`.
    pub fn accounts(&self, transit: i32) -> impl Iterator<Item = &AccountProgress> {
        self.members
            .get(&transit)
            .into_iter()
            .flatten()
            .filter_map(|id| self.tracker.get(*id))
    }

    /// The first day `transit` has not written: `written_through + 1`, else `GL_FIRST_DAY`,
    /// else `EARLIEST`. A repair reads postings from it.
    pub fn first_unwritten(&self, transit: i32) -> Date {
        match self.transits.get(&transit).and_then(|d| d.written_through) {
            Some(w) => w.tomorrow().unwrap_or(w),
            None => self.first_day.unwrap_or(EARLIEST),
        }
    }

    /// The day `transit` last wrote.
    pub fn written_through(&self, transit: i32) -> Option<Date> {
        self.transits.get(&transit).and_then(|d| d.written_through)
    }

    pub fn days_to_write(&self, transit: i32) -> Vec<Date> {
        self.transits
            .get(&transit)
            .map(|d| days::days_to_write(transit, d, &self.tracker, self.first_day))
            .unwrap_or_default()
    }

    pub fn counts(&self, transit: i32, day: Date) -> Counts {
        days::counts(day, self.accounts(transit))
    }

    pub fn set_written(&mut self, transit: i32, day: Date) {
        self.transits.entry(transit).or_default().written_through = Some(day);
    }
}
