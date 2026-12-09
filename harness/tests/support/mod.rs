//! What the container tests share.

use std::collections::BTreeSet;

use harness::verify::{Check, Finding};

/// "ledger at version N, applied M" with N < M: the version numbers of a V8 Version break.
fn version_break(f: &Finding) -> Option<(i64, i64)> {
    if f.check != Check::V8 {
        return None;
    }
    let rest = f
        .detail
        .strip_prefix("ledger break (Version): ledger at version ")?;
    let (n, m) = rest.split_once(", applied ")?;
    let (n, m): (i64, i64) = (n.parse().ok()?, m.parse().ok()?);
    (n < m).then_some((n, m))
}

/// A known platform bug, left as it is (task-6-report.md, "Reconciliation's read race"):
/// reconciliation asks the ledger for a day's reads once the day's partition marks are reached,
/// goes on applying events while they are in flight, and then compares each read with the
/// account's progress as it is now (`recon::report::compare_last`). An event applied after the
/// read shows as "ledger at version N, applied N + 1", the day is not balanced, and the forced
/// repair puts the account in a later report's `repaired` list. The ledger is right (V4).
///
/// The findings of `all` that are exactly this: the Version breaks, `not balanced` on a
/// (transit, day) with such a break, and `in accounts.repaired` for an account with such a
/// break in that transit on an earlier day.
pub fn recon_read_race(all: &[Finding]) -> Vec<&Finding> {
    let breaks: Vec<&Finding> = all.iter().filter(|f| version_break(f).is_some()).collect();
    let days: BTreeSet<_> = breaks.iter().map(|f| (f.transit, f.day)).collect();
    let accounts: BTreeSet<_> = breaks
        .iter()
        .map(|f| (f.transit, f.account, f.day))
        .collect();
    all.iter()
        .filter(|f| {
            version_break(f).is_some()
                || (f.check == Check::V8
                    && f.detail == "not balanced"
                    && days.contains(&(f.transit, f.day)))
                || (f.check == Check::V8
                    && f.detail == "in accounts.repaired"
                    && accounts
                        .iter()
                        .any(|(t, a, d)| *t == f.transit && *a == f.account && *d < f.day))
        })
        .collect()
}

/// Whether `f` is one of `race`'s findings.
pub fn is_in(race: &[&Finding], f: &Finding) -> bool {
    race.contains(&f)
}
