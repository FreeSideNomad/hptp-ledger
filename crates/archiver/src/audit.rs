//! Queries over archived rows: what a rebuild reads ([`resolve`]) and what the archive shows
//! went wrong upstream ([`check`]). The archiver itself checks nothing while archiving.
use crate::event::Row;
use std::collections::{BTreeMap, BTreeSet, HashSet};

/// Something the archive shows about an account's chain (contract 1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Finding {
    /// The archive holds `version` with more than one hash: a rewritten version.
    Rewritten {
        account_id: i64,
        version: i64,
        hashes: Vec<String>,
    },
    /// No version between `after` and `next`.
    Gap {
        account_id: i64,
        after: i64,
        next: i64,
    },
    /// `version`'s `prev_hash` matches none of the hashes archived for the version before.
    BrokenLink { account_id: i64, version: i64 },
}

/// Rows in Kafka order, one per Kafka record (the first reading rule), grouped by account.
fn by_account(rows: &[Row]) -> BTreeMap<i64, Vec<&Row>> {
    let mut seen = HashSet::new();
    let mut sorted: Vec<&Row> = rows
        .iter()
        .filter(|r| seen.insert((r.kafka_partition, r.kafka_offset)))
        .collect();
    sorted.sort_by_key(|r| (r.kafka_partition, r.kafka_offset));
    let mut accounts: BTreeMap<i64, Vec<&Row>> = BTreeMap::new();
    for r in sorted {
        accounts.entry(r.account_id).or_default().push(r);
    }
    accounts
}

/// Per account, the rewritten versions, the gaps and the broken links, in account and version
/// order. The first version the archive holds for an account is not a gap, and a null
/// `prev_hash` is a chain's start, not a broken link.
pub fn check(rows: &[Row]) -> Vec<Finding> {
    let mut findings = Vec::new();
    for (account_id, rows) in by_account(rows) {
        let mut hashes: BTreeMap<i64, BTreeSet<&str>> = BTreeMap::new();
        for r in &rows {
            hashes.entry(r.version).or_default().insert(&r.hash);
        }
        let mut broken = BTreeSet::new();
        for r in &rows {
            if let (Some(p), Some(before)) = (&r.prev_hash, hashes.get(&(r.version - 1))) {
                if !before.contains(p.as_str()) {
                    broken.insert(r.version);
                }
            }
        }
        let mut previous = None;
        for (&version, hs) in &hashes {
            if let Some(after) = previous {
                if version > after + 1 {
                    findings.push(Finding::Gap {
                        account_id,
                        after,
                        next: version,
                    });
                }
            }
            if hs.len() > 1 {
                findings.push(Finding::Rewritten {
                    account_id,
                    version,
                    hashes: hs.iter().map(|h| h.to_string()).collect(),
                });
            }
            if broken.contains(&version) {
                findings.push(Finding::BrokenLink {
                    account_id,
                    version,
                });
            }
            previous = Some(version);
        }
    }
    findings
}

/// What a rebuild reads: per account, in account order, one row per version in version order,
/// after the three reading rules (see the crate's documentation).
pub fn resolve(rows: &[Row]) -> Vec<Row> {
    let mut out = Vec::new();
    for (_, rows) in by_account(rows) {
        let mut seen = HashSet::new();
        let mut current: BTreeMap<i64, &Row> = BTreeMap::new();
        for r in rows {
            if !seen.insert((r.event_id.as_str(), r.hash.as_str())) {
                continue;
            }
            if current.contains_key(&r.version) {
                current.retain(|&v, _| v < r.version);
            }
            current.insert(r.version, r);
        }
        out.extend(current.into_values().cloned());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Builds one account's rows in Kafka order, each linked to the last one pushed.
    struct Chain {
        account_id: i64,
        offset: i64,
        rows: Vec<Row>,
    }

    impl Chain {
        fn new(account_id: i64) -> Self {
            Chain {
                account_id,
                offset: 0,
                rows: Vec::new(),
            }
        }

        /// Version `version`, copy `copy` (a rewrite is another copy), linked to `prev`.
        fn at(&mut self, version: i64, copy: &str, prev: Option<String>) -> String {
            let hash = format!("{}:{version}{copy}", self.account_id);
            self.rows.push(Row {
                event_id: format!("{}:{version}", self.account_id),
                event_type: "deposited".into(),
                account_id: self.account_id,
                transit_id: 1,
                version,
                booking_date: "2027-01-04".parse().unwrap(),
                recorded_at: "2027-01-04T15:00:00Z".parse().unwrap(),
                prev_hash: prev,
                hash: hash.clone(),
                // one partition per account in these tests
                kafka_partition: self.account_id as i32,
                kafka_offset: self.offset,
                kafka_timestamp: "2027-01-04T15:00:00Z".parse().unwrap(),
                payload: String::new(),
            });
            self.offset += 1;
            hash
        }

        /// Versions `from..=to`, linked from `prev`; returns the last hash.
        fn run(&mut self, from: i64, to: i64, copy: &str, mut prev: Option<String>) -> String {
            for v in from..=to {
                prev = Some(self.at(v, copy, prev));
            }
            prev.unwrap()
        }

        /// The row at `offset`, again at the next offset (a Kafka duplicate).
        fn resend(&mut self, offset: usize) {
            let mut r = self.rows[offset].clone();
            r.kafka_offset = self.offset;
            self.offset += 1;
            self.rows.push(r);
        }
    }

    fn versions(rows: &[Row]) -> Vec<String> {
        rows.iter().map(|r| r.hash.clone()).collect()
    }

    #[test]
    fn a_clean_chain_has_no_findings() {
        let mut c = Chain::new(1);
        c.run(1, 3, "", None);
        assert_eq!(check(&c.rows), vec![]);
    }

    #[test]
    fn a_version_with_two_hashes_is_rewritten() {
        let mut c = Chain::new(1);
        let h1 = c.at(1, "", None);
        c.at(2, "", Some(h1.clone()));
        c.at(2, "'", Some(h1));
        assert_eq!(
            check(&c.rows),
            vec![Finding::Rewritten {
                account_id: 1,
                version: 2,
                hashes: vec!["1:2".into(), "1:2'".into()],
            }]
        );
    }

    #[test]
    fn a_missing_version_is_a_gap() {
        let mut c = Chain::new(1);
        c.at(1, "", None);
        c.at(3, "", Some("1:2".into()));
        assert_eq!(
            check(&c.rows),
            vec![Finding::Gap {
                account_id: 1,
                after: 1,
                next: 3,
            }]
        );
    }

    #[test]
    fn a_prev_hash_matching_none_of_the_previous_hashes_is_a_broken_link() {
        let mut c = Chain::new(1);
        c.at(1, "", None);
        c.at(2, "", Some("something else".into()));
        assert_eq!(
            check(&c.rows),
            vec![Finding::BrokenLink {
                account_id: 1,
                version: 2,
            }]
        );
    }

    #[test]
    fn a_prev_hash_matching_either_copy_of_a_rewrite_is_not_broken() {
        let mut c = Chain::new(1);
        let h1 = c.at(1, "", None);
        let h1b = c.at(1, "'", None);
        c.at(2, "", Some(h1));
        c.at(2, "'", Some(h1b));
        let f = check(&c.rows);
        assert!(
            f.iter().all(|f| matches!(f, Finding::Rewritten { .. })),
            "{f:?}"
        );
    }

    #[test]
    fn copies_and_duplicates_are_not_findings() {
        let mut c = Chain::new(1);
        c.run(1, 3, "", None);
        c.resend(1);
        let mut rows = c.rows.clone();
        rows.push(c.rows[2].clone());
        assert_eq!(check(&rows), vec![]);
    }

    #[test]
    fn a_null_prev_hash_after_the_first_version_is_a_chains_start() {
        let mut c = Chain::new(1);
        c.at(1, "", None);
        c.at(2, "", None);
        assert_eq!(check(&c.rows), vec![]);
    }

    #[test]
    fn an_account_first_archived_at_version_7_has_no_findings() {
        let mut c = Chain::new(1);
        c.run(7, 9, "", Some("6".into()));
        assert_eq!(check(&c.rows), vec![]);
    }

    #[test]
    fn findings_are_per_account() {
        let mut a = Chain::new(1);
        a.run(1, 2, "", None);
        let mut b = Chain::new(2);
        b.at(1, "", None);
        b.at(3, "", None);
        let rows: Vec<Row> = a.rows.into_iter().chain(b.rows).collect();
        assert_eq!(
            check(&rows),
            vec![Finding::Gap {
                account_id: 2,
                after: 1,
                next: 3,
            }]
        );
    }

    #[test]
    fn resolve_collapses_copies_and_duplicates() {
        let mut c = Chain::new(1);
        c.run(1, 3, "", None);
        c.resend(0);
        let mut rows = c.rows.clone();
        rows.insert(0, c.rows[2].clone());
        assert_eq!(versions(&resolve(&rows)), vec!["1:1", "1:2", "1:3"]);
    }

    #[test]
    fn resolve_takes_a_rewrite_of_several_versions() {
        let mut c = Chain::new(1);
        let h4 = c.run(1, 4, "", None);
        c.run(5, 6, "", Some(h4.clone()));
        c.run(5, 7, "'", Some(h4));
        assert_eq!(
            versions(&resolve(&c.rows)),
            vec!["1:1", "1:2", "1:3", "1:4", "1:5'", "1:6'", "1:7'"]
        );
    }

    #[test]
    fn resolve_drops_a_stale_tail() {
        let mut c = Chain::new(1);
        let h4 = c.run(1, 4, "", None);
        c.run(5, 7, "", Some(h4.clone()));
        let h5b = c.at(5, "'", Some(h4));
        assert_eq!(
            versions(&resolve(&c.rows)),
            vec!["1:1", "1:2", "1:3", "1:4", "1:5'"]
        );
        c.at(6, "'", Some(h5b));
        assert_eq!(
            versions(&resolve(&c.rows)),
            vec!["1:1", "1:2", "1:3", "1:4", "1:5'", "1:6'"]
        );
    }

    #[test]
    fn resolve_ignores_an_old_copy_sent_again_after_a_rewrite() {
        let mut c = Chain::new(1);
        let h1 = c.at(1, "", None);
        c.at(2, "", Some(h1.clone()));
        c.at(2, "'", Some(h1));
        c.resend(1);
        assert_eq!(versions(&resolve(&c.rows)), vec!["1:1", "1:2'"]);
    }

    #[test]
    fn resolve_keeps_accounts_apart_in_account_order() {
        let mut a = Chain::new(2);
        a.run(1, 2, "", None);
        let mut b = Chain::new(1);
        b.run(1, 1, "", None);
        let rows: Vec<Row> = a.rows.into_iter().chain(b.rows).collect();
        assert_eq!(versions(&resolve(&rows)), vec!["1:1", "2:1", "2:2"]);
    }
}
