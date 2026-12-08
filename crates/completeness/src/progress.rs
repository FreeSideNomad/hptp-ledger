//! One account's progress (contract 4, "One account's progress", "Days").
use crate::event::{Event, Signal};
use crate::repair::REPAIR_RETRY;
use jiff::civil::Date;
use jiff::{SignedDuration, Timestamp};
use ledger::repair::AccountSnapshot;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// How long a hash is kept after its version was last seen: Kafka's 7 days plus a day.
pub const WINDOW: SignedDuration = SignedDuration::from_hours(8 * 24);

/// A version's hash (`None`: unknown, from a snapshot whose `last_hash` was null), and the
/// Kafka timestamp of the last copy of that version read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Kept {
    pub hash: Option<String>,
    pub seen: Timestamp,
}

/// Set while an account is diverged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Diverged {
    /// When its last repair was tried.
    pub tried: Timestamp,
    /// The highest version seen since it diverged.
    pub wanted: i64,
}

impl Diverged {
    /// True once `REPAIR_RETRY` has passed since `tried`.
    pub fn due(&self, now: Timestamp) -> bool {
        now.duration_since(self.tried) >= REPAIR_RETRY
    }

    /// Diverged and due at any real `now`.
    pub fn due_now(wanted: i64) -> Diverged {
        Diverged {
            tried: Timestamp::MIN,
            wanted,
        }
    }
}

/// Why an event diverges: the row of the decision table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Why {
    /// Row 1.
    StillDiverged,
    /// Row 4.
    Rewritten,
    /// Row 6.
    Gap,
    /// Row 7.
    BadStart,
    /// Row 8.
    Identity,
    /// Row 12.
    BrokenLink,
}

/// What to do with an event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    Apply,
    Duplicate,
    DuplicateLearnHash,
    Diverged(Why),
}

/// One account's progress. `last = 0` holds nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountProgress {
    pub account_id: i64,
    pub transit_id: Option<i32>,
    pub product: Option<String>,
    pub product_version: Option<i32>,
    pub opened_on: Option<Date>,
    pub last: i64,
    #[serde(with = "kept_array")]
    pub hashes: BTreeMap<i64, Kept>,
    pub closed_through: Option<Date>,
    pub failed_through: Option<Date>,
    pub failed_day: Option<Date>,
    pub closed_on: Option<Date>,
    pub diverged: Option<Diverged>,
}

impl AccountProgress {
    /// An account not held yet.
    pub fn new(account_id: i64) -> Self {
        AccountProgress {
            account_id,
            transit_id: None,
            product: None,
            product_version: None,
            opened_on: None,
            last: 0,
            hashes: BTreeMap::new(),
            closed_through: None,
            failed_through: None,
            failed_day: None,
            closed_on: None,
            diverged: None,
        }
    }

    /// Contract 4's decision table: the first row that holds decides.
    pub fn decide(&self, e: &Event) -> Decision {
        use Decision::*;
        if self.diverged.is_some() {
            return Diverged(Why::StillDiverged);
        }
        if e.version <= self.last {
            return match self.hashes.get(&e.version) {
                Some(Kept { hash: Some(h), .. }) if *h == e.hash => Duplicate,
                Some(Kept { hash: None, .. }) => DuplicateLearnHash,
                Some(_) => Diverged(Why::Rewritten),
                None => Duplicate,
            };
        }
        if e.version > self.last + 1 {
            return Diverged(Why::Gap);
        }
        if self.last == 0 {
            if !matches!(e.signal, Signal::Opened { .. }) || e.prev_hash.is_some() {
                return Diverged(Why::BadStart);
            }
        } else if self.transit_id != Some(e.transit_id) {
            return Diverged(Why::Identity);
        }
        let Some(p) = &e.prev_hash else {
            return Apply;
        };
        match self.hashes.get(&self.last) {
            Some(Kept { hash: None, .. }) => Apply,
            Some(Kept { hash: Some(h), .. }) if h == p => Apply,
            _ => Diverged(Why::BrokenLink),
        }
    }

    /// After `Apply`: set `last`, keep the hash, apply the signal, prune the window.
    pub fn apply(&mut self, e: &Event, seen: Timestamp) {
        self.last = e.version;
        self.hashes.insert(
            e.version,
            Kept {
                hash: Some(e.hash.clone()),
                seen,
            },
        );
        match &e.signal {
            Signal::Opened {
                opened_on,
                product,
                product_version,
            } => {
                self.transit_id = Some(e.transit_id);
                self.product = Some(product.clone());
                self.product_version = Some(*product_version);
                self.opened_on = Some(*opened_on);
            }
            Signal::DayClosed { day } => {
                self.closed_through = self.closed_through.max(Some(*day));
                if self.failed_day == Some(*day) {
                    self.failed_day = None;
                }
            }
            Signal::DayEndFailed { day, since } => {
                self.failed_through = self.failed_through.max(Some(*day));
                self.failed_day = Some(*since);
            }
            Signal::Closed => self.closed_on = Some(e.booking_date),
            Signal::Other => {}
        }
        self.prune(seen.checked_sub(WINDOW).unwrap_or(Timestamp::MIN));
    }

    /// After `DuplicateLearnHash`: keep the event's hash for its version.
    pub fn learn(&mut self, e: &Event, seen: Timestamp) {
        self.hashes.insert(
            e.version,
            Kept {
                hash: Some(e.hash.clone()),
                seen,
            },
        );
    }

    /// After `Duplicate`: the version was seen again, if a hash is kept for it.
    pub fn touch(&mut self, version: i64, seen: Timestamp) {
        if let Some(k) = self.hashes.get_mut(&version) {
            k.seen = seen;
        }
    }

    /// Drop every kept hash seen before `before`, except `last`'s.
    pub fn prune(&mut self, before: Timestamp) {
        let last = self.last;
        self.hashes.retain(|v, k| *v == last || k.seen >= before);
    }

    /// A failed repair tried at `tried`: diverged, wanting the higher of `wanted` and the
    /// version already wanted.
    pub fn fail_repair(&mut self, tried: Timestamp, wanted: i64) {
        let wanted = self.diverged.map_or(wanted, |d| d.wanted.max(wanted));
        self.diverged = Some(Diverged { tried, wanted });
    }

    /// An event of `version` arrived while diverged: raise `wanted` to it.
    pub fn saw(&mut self, version: i64) {
        if let Some(d) = &mut self.diverged {
            d.wanted = d.wanted.max(version);
        }
    }

    /// Done for `d`: closed, announced failed, or closed as an account on or before it.
    pub fn is_done_for(&self, d: Date) -> bool {
        self.closed_through.is_some_and(|c| c >= d)
            || self.failed_through.is_some_and(|f| f >= d)
            || self.closed_on.is_some_and(|c| c <= d)
    }

    /// Closed for `d`: its day closed, or the account closed on or before it.
    pub fn closed_for(&self, d: Date) -> bool {
        self.closed_through.is_some_and(|c| c >= d) || self.closed_on.is_some_and(|c| c <= d)
    }

    /// Done for `d` only because a failure was announced: it turns false once `d` closes.
    pub fn announced_failed_for(&self, d: Date) -> bool {
        self.is_done_for(d) && !self.closed_for(d)
    }

    /// Held, opened on or before `d`, and not closed before `d`.
    pub fn counts_on(&self, d: Date) -> bool {
        self.last > 0
            && self.opened_on.is_some_and(|o| o <= d)
            && self.closed_on.is_none_or(|c| c >= d)
    }

    /// The progress a repair reads: the snapshot's version and hash, and the days it shows.
    pub fn from_snapshot(s: &AccountSnapshot, seen: Timestamp) -> AccountProgress {
        AccountProgress {
            account_id: s.account_id,
            transit_id: Some(s.transit_id),
            product: Some(s.product.clone()),
            product_version: Some(s.product_version),
            opened_on: Some(s.opened_on),
            last: s.version,
            hashes: BTreeMap::from([(
                s.version,
                Kept {
                    hash: s.last_hash.clone(),
                    seen,
                },
            )]),
            closed_through: s.open_day.yesterday().ok().filter(|d| *d >= s.opened_on),
            failed_through: s.failed_through,
            failed_day: s.failed_day,
            closed_on: None,
            diverged: None,
        }
    }
}

/// `hashes` as an array of `{ version, hash, seen }` in version order: BSON keys are strings.
mod kept_array {
    use super::Kept;
    use jiff::Timestamp;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::collections::BTreeMap;

    #[derive(Serialize, Deserialize)]
    struct Entry {
        version: i64,
        hash: Option<String>,
        seen: Timestamp,
    }

    pub fn serialize<S: Serializer>(m: &BTreeMap<i64, Kept>, s: S) -> Result<S::Ok, S::Error> {
        m.iter()
            .map(|(v, k)| Entry {
                version: *v,
                hash: k.hash.clone(),
                seen: k.seen,
            })
            .collect::<Vec<_>>()
            .serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<BTreeMap<i64, Kept>, D::Error> {
        Ok(Vec::<Entry>::deserialize(d)?
            .into_iter()
            .map(|e| {
                (
                    e.version,
                    Kept {
                        hash: e.hash,
                        seen: e.seen,
                    },
                )
            })
            .collect())
    }
}
