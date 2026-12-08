//! A transit's days (contract 4, "A transit's days").
use crate::progress::AccountProgress;
use jiff::Timestamp;
use jiff::civil::Date;
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// The progress of every account a consumer holds, in memory, by transit. A record with no
/// transit is held but in no transit: it shows only in `diverged` and `retry_due`.
#[derive(Debug, Clone, Default)]
pub struct Tracker {
    accounts: HashMap<i64, AccountProgress>,
    by_transit: BTreeMap<i32, BTreeSet<i64>>,
}

impl Tracker {
    pub fn upsert(&mut self, p: AccountProgress) {
        let id = p.account_id;
        self.unindex(id);
        if let Some(t) = p.transit_id {
            self.by_transit.entry(t).or_default().insert(id);
        }
        self.accounts.insert(id, p);
    }

    pub fn remove(&mut self, account_id: i64) {
        self.unindex(account_id);
        self.accounts.remove(&account_id);
    }

    fn unindex(&mut self, id: i64) {
        let Some(t) = self.accounts.get(&id).and_then(|p| p.transit_id) else {
            return;
        };
        if let Some(ids) = self.by_transit.get_mut(&t) {
            ids.remove(&id);
            if ids.is_empty() {
                self.by_transit.remove(&t);
            }
        }
    }

    pub fn get(&self, account_id: i64) -> Option<&AccountProgress> {
        self.accounts.get(&account_id)
    }

    pub fn len(&self) -> usize {
        self.accounts.len()
    }

    pub fn is_empty(&self) -> bool {
        self.accounts.is_empty()
    }

    /// No account of `transit` counts on `d` without being done for it.
    pub fn is_complete(&self, transit: i32, d: Date) -> bool {
        self.waiting_for(transit, d).is_empty()
    }

    /// The accounts of `transit` that count on `d` and are not done for it, in id order.
    pub fn waiting_for(&self, transit: i32, d: Date) -> Vec<i64> {
        self.by_transit
            .get(&transit)
            .into_iter()
            .flatten()
            .filter(|id| {
                let p = &self.accounts[id];
                p.counts_on(d) && !p.is_done_for(d)
            })
            .copied()
            .collect()
    }

    /// Every diverged account, in id order.
    pub fn diverged(&self) -> Vec<i64> {
        self.sorted(|p| p.diverged.is_some())
    }

    /// The diverged accounts whose repair is due at `now`, in id order.
    pub fn retry_due(&self, now: Timestamp) -> Vec<i64> {
        self.sorted(|p| p.diverged.is_some_and(|d| d.due(now)))
    }

    fn sorted(&self, f: impl Fn(&AccountProgress) -> bool) -> Vec<i64> {
        let mut ids: Vec<i64> = self
            .accounts
            .values()
            .filter(|p| f(p))
            .map(|p| p.account_id)
            .collect();
        ids.sort_unstable();
        ids
    }
}
