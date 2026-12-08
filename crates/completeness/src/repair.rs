//! The arithmetic of a repair (contract 4, "Repair"; contract 3's resume steps). The consumer
//! does the reads, the waiting and the alerts.
use crate::event::Event;
use crate::progress::{AccountProgress, Decision};
use jiff::{SignedDuration, Timestamp};
use ledger::repair::AccountSnapshot;

/// Reads of one repair, at most.
pub const REPAIR_READS: u32 = 10;
/// The pause between two reads of one repair.
pub const REPAIR_PAUSE: std::time::Duration = std::time::Duration::from_millis(100);
/// How long after a failed repair the account is due again.
pub const REPAIR_RETRY: SignedDuration = SignedDuration::from_secs(60);

/// What a read means for the account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resume {
    /// The ledger has no such account.
    Gone,
    /// The snapshot is behind the version needed: read again.
    Lagging,
    Resumed {
        /// `AccountProgress::from_snapshot`.
        progress: AccountProgress,
        /// `None` without a trigger; `Some(Duplicate)` for a trigger at or below the
        /// snapshot's version; otherwise the trigger decided on `progress`.
        decision: Option<Decision>,
        /// `held` held another account under this id.
        identity_changed: bool,
    },
}

/// Resume `held` from the ledger's read `s`. `trigger` is the event that caused the repair,
/// `None` on a retry. The version needed is `trigger.version − 1`, else the version wanted
/// while diverged, else the held `last`.
pub fn resume(
    s: Option<&AccountSnapshot>,
    held: &AccountProgress,
    trigger: Option<&Event>,
    seen: Timestamp,
) -> Resume {
    let Some(s) = s else {
        return Resume::Gone;
    };
    let needed = match (trigger, held.diverged) {
        (Some(t), _) => t.version - 1,
        (None, Some(d)) => d.wanted,
        (None, None) => held.last,
    };
    if s.version < needed {
        return Resume::Lagging;
    }
    let progress = AccountProgress::from_snapshot(s, seen);
    let decision = trigger.map(|t| {
        if t.version <= s.version {
            Decision::Duplicate
        } else {
            progress.decide(t)
        }
    });
    let identity_changed = held.last > 0
        && (held.transit_id != Some(s.transit_id)
            || held.opened_on != Some(s.opened_on)
            || held.product.as_deref() != Some(s.product.as_str()));
    Resume::Resumed {
        progress,
        decision,
        identity_changed,
    }
}
