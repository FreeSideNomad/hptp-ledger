//! Contract 1's table for one account: what a consumer concludes from an incoming event.
use std::collections::BTreeMap;

/// What a consumer does with an event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    /// The next event: apply it and keep its hash.
    Apply,
    /// A copy of an event already applied: ignore it.
    Duplicate,
    /// A copy of a version whose hash is unknown: ignore it, and keep its hash for that version.
    DuplicateLearnHash,
    /// A gap, a broken link or a rewritten version: repair the account from the ledger.
    Diverged,
}

/// A consumer's chain state for one account: the version applied last, and the hash of each
/// version applied (`None`: unknown, from a snapshot whose `last_hash` was null). The skeleton
/// keeps every hash; plan 7 keeps 8 days of them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AccountChain {
    pub last: i64,
    pub hashes: BTreeMap<i64, Option<String>>,
}

impl AccountChain {
    /// The state contract 3's repair leaves: `version` applied, with hash `last_hash`.
    pub fn from_snapshot(version: i64, last_hash: Option<String>) -> Self {
        AccountChain {
            last: version,
            hashes: BTreeMap::from([(version, last_hash)]),
        }
    }

    /// Decide on an event with `version` and `prev_hash` whose bytes hash to `hash`.
    pub fn decide(&self, version: i64, prev_hash: Option<&str>, hash: &str) -> Decision {
        if version == self.last + 1 {
            let held = self.hashes.get(&self.last);
            return match (prev_hash, held) {
                // a null link starts the chain (version 1, or the first event after it existed)
                (None, _) => Decision::Apply,
                // the last version's hash is unknown (a snapshot from before the chain)
                (Some(_), Some(None)) => Decision::Apply,
                (Some(p), Some(Some(h))) if p == h => Decision::Apply,
                _ => Decision::Diverged,
            };
        }
        if version <= self.last {
            return match self.hashes.get(&version) {
                Some(Some(h)) if h == hash => Decision::Duplicate,
                Some(Some(_)) => Decision::Diverged,
                Some(None) => Decision::DuplicateLearnHash,
                // older than any hash kept: a rewrite of it shows at a later version
                None => Decision::Duplicate,
            };
        }
        Decision::Diverged
    }

    /// Record that the event `version`, hashing to `hash`, was applied.
    pub fn apply(&mut self, version: i64, hash: &str) {
        self.last = version;
        self.hashes.insert(version, Some(hash.to_string()));
    }

    /// Record the hash of a version whose hash was unknown.
    pub fn learn(&mut self, version: i64, hash: &str) {
        self.hashes.insert(version, Some(hash.to_string()));
    }
}

#[cfg(test)]
mod tests {
    use super::Decision::*;
    use super::*;

    /// A chain with versions 1 to `n` applied, version v hashing to "h{v}".
    fn applied(n: i64) -> AccountChain {
        let mut c = AccountChain::default();
        for v in 1..=n {
            c.apply(v, &format!("h{v}"));
        }
        c
    }

    #[test]
    fn version_1_of_a_new_account_starts_the_chain() {
        let c = AccountChain::default();
        assert_eq!(c.decide(1, None, "h1"), Apply);
        assert_eq!(c.decide(1, Some("h0"), "h1"), Diverged);
    }

    #[test]
    fn the_next_version_applies_when_it_links_to_the_last() {
        let c = applied(3);
        assert_eq!(c.decide(4, Some("h3"), "h4"), Apply);
        assert_eq!(c.decide(4, Some("h2"), "h4"), Diverged);
    }

    #[test]
    fn the_next_version_with_a_null_link_starts_the_chain_again() {
        assert_eq!(applied(3).decide(4, None, "h4"), Apply);
    }

    #[test]
    fn after_a_snapshot_with_no_hash_the_next_version_applies_with_any_link() {
        let c = AccountChain::from_snapshot(7, None);
        assert_eq!(c.decide(8, Some("anything"), "h8"), Apply);
    }

    #[test]
    fn a_gap_diverges() {
        assert_eq!(applied(3).decide(5, Some("h4"), "h5"), Diverged);
    }

    #[test]
    fn the_last_version_again_is_a_duplicate_only_with_the_same_bytes() {
        let c = applied(3);
        assert_eq!(c.decide(3, Some("h2"), "h3"), Duplicate);
        assert_eq!(c.decide(3, Some("h2"), "other"), Diverged);
    }

    /// The review's C1 case: versions 21 and 22 applied, then a different 21 arrives (a
    /// failover lost the published 21 and 22, and the new primary wrote its own 21).
    #[test]
    fn an_older_version_is_a_duplicate_only_with_the_same_bytes() {
        let c = applied(22);
        assert_eq!(c.decide(21, Some("h20"), "h21"), Duplicate);
        assert_eq!(c.decide(21, Some("h20"), "another 21"), Diverged);
    }

    #[test]
    fn a_version_whose_hash_is_unknown_is_a_duplicate_that_teaches_its_hash() {
        let mut c = AccountChain::from_snapshot(7, None);
        assert_eq!(c.decide(7, Some("h6"), "h7"), DuplicateLearnHash);
        c.learn(7, "h7");
        assert_eq!(c.decide(7, Some("h6"), "h7"), Duplicate);
        assert_eq!(c.decide(8, Some("h7"), "h8"), Apply);
        assert_eq!(c.decide(8, Some("h6"), "h8"), Diverged);
    }

    #[test]
    fn a_version_older_than_any_hash_kept_is_a_duplicate() {
        let c = AccountChain::from_snapshot(7, Some("h7".into()));
        assert_eq!(c.decide(5, Some("h4"), "anything"), Duplicate);
    }
}
