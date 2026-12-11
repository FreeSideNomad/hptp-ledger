//! The comparisons of recon by query (spec "The three objects", plan 9b "Comparisons"): pure
//! functions from what the readers return to the objects. The pass reads, confirms and writes.
use crate::error::ReconError;
use crate::objects::{
    Counted, DayEnd, GlCheck, GlDifference, Line, PositionFinding, PostingFinding, ReadstoreCheck,
    Total,
};
use crate::rules::PositionRules;
use crate::shapes::{GlDay, LedgerAccount, ProductRules, StoreAccount, StorePostings, SummaryRow};
use jiff::civil::Date;
use rust_decimal::Decimal;
use std::collections::{BTreeMap, BTreeSet};

/// The event type and item of a posting type, as the ledger names them; `unknown` for a type
/// the ledger has no event for.
fn event_type(posting_type: &str, adjustment: bool) -> (String, Option<String>) {
    match ::ledger::events::posting_event_type(posting_type, adjustment) {
        Ok((e, item)) => (e.to_string(), item.map(str::to_string)),
        Err(_) => ("unknown".to_string(), None),
    }
}

/// `day-end.json` of `transit` on `day`: the summary's lines and totals summed over its
/// accounts, sorted by their keys. `counted` is the number of accounts counted on the day.
pub fn day_end(transit: i32, day: Date, counted: u64, summary: &[SummaryRow]) -> DayEnd {
    let mut lines: BTreeMap<(&str, bool, Date), (u64, Decimal)> = BTreeMap::new();
    let mut totals: BTreeMap<(&str, bool), (u64, Decimal)> = BTreeMap::new();
    for r in summary {
        let l = lines
            .entry((&r.posting_type, r.adjustment, r.value_date))
            .or_default();
        l.0 += r.count;
        l.1 += r.sum;
        let t = totals.entry((&r.posting_type, r.adjustment)).or_default();
        t.0 += r.count;
        t.1 += r.sum;
    }
    let lines = lines
        .into_iter()
        .map(
            |((posting_type, adjustment, value_date), (count, amount))| {
                let (event_type, item) = event_type(posting_type, adjustment);
                Line {
                    event_type,
                    posting_type: posting_type.to_string(),
                    adjustment,
                    item,
                    value_date,
                    count,
                    amount: amount.normalize(),
                }
            },
        )
        .collect();
    let totals = totals
        .into_iter()
        .map(|((posting_type, adjustment), (count, amount))| {
            let (event_type, item) = event_type(posting_type, adjustment);
            Total {
                event_type,
                posting_type: posting_type.to_string(),
                adjustment,
                item,
                count,
                amount: amount.normalize(),
            }
        })
        .collect();
    DayEnd {
        transit_id: transit,
        day,
        accounts: Counted { counted },
        lines,
        totals,
    }
}

/// The ledger's checked reportable positions of `account` at the end of `x`: its current
/// positions less the moves of its postings booked after `x`.
pub fn positions_at(
    account: &LedgerAccount,
    x: Date,
    rules: &PositionRules,
) -> Result<BTreeMap<String, Decimal>, ReconError> {
    if account.positions.len() != rules.positions().len() {
        return Err(ReconError::Ledger(format!(
            "account {}: {} positions, its product has {}",
            account.id,
            account.positions.len(),
            rules.positions().len()
        )));
    }
    let mut positions = account.positions.clone();
    for (booked, posting_type, sum) in &account.later {
        if *booked > x {
            rules.move_by_type(&mut positions, posting_type, -*sum)?;
        }
    }
    Ok(rules
        .checked_reportable()
        .into_iter()
        .map(|(i, name)| (name.to_string(), positions[i]))
        .collect())
}

/// Whether a ready document's positions can be compared at its X: `Ok(X)` if so once the
/// ledger has finished X, else why not.
fn comparable_at(s: &StoreAccount) -> Result<Date, NotComparable> {
    let Some(a) = &s.as_of else {
        return Err(NotComparable::Repair);
    };
    let Some(x) = a.day else {
        return Err(NotComparable::Repair);
    };
    match a.late {
        Some(false) => Ok(x),
        Some(true) => Err(NotComparable::Late),
        None => Err(NotComparable::NoLate),
    }
}

/// The counted accounts ready for `day` whose positions can be compared at their X, if the
/// ledger has finished X: (account, X). The pass reads their ledger positions.
pub fn position_candidates(
    day: Date,
    counted: &BTreeSet<i64>,
    store: &BTreeMap<i64, StoreAccount>,
) -> Vec<(i64, Date)> {
    counted
        .iter()
        .filter_map(|id| store.get(id))
        .filter(|s| s.ready(day))
        .filter_map(|s| comparable_at(s).ok().map(|x| (s.id, x)))
        .collect()
}

/// Why an account's positions are not compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum NotComparable {
    /// The positions came from a repair snapshot (no `day`), or no `day_closed` was applied.
    Repair,
    /// The applied `day_closed` was a late roll.
    Late,
    /// The document was written before `late` existed.
    NoLate,
    /// The ledger has not finished day-end for X.
    LedgerBehind,
}

/// What `readstore_check` compares.
#[derive(Debug, Clone, Copy)]
pub struct ReadstoreInputs<'a> {
    pub transit: i32,
    pub day: Date,
    /// The accounts counted on the day.
    pub counted: &'a BTreeSet<i64>,
    /// The ledger's summary of the day.
    pub summary: &'a [SummaryRow],
    /// The read store's documents of the transit, by id.
    pub store: &'a BTreeMap<i64, StoreAccount>,
    /// The read store's postings booked on the day.
    pub store_postings: &'a StorePostings,
    /// The ledger's positions of the candidates, by id, with their current `open_day` and the
    /// X they were read for.
    pub ledger: &'a BTreeMap<i64, LedgerAccount>,
    pub rules: &'a ProductRules,
    /// Documents of the transit the ledger does not have, found by the pass.
    pub unknown: &'a [i64],
}

/// The outcome of a read-store comparison.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadstoreOutcome {
    /// Counted accounts with no document, or one not ready: the day waits for them.
    Pending(Vec<i64>),
    /// The check, with candidate findings the pass confirms, and why each account in
    /// `not_comparable` is there.
    ///
    /// `reread` are the accounts whose ledger positions were read for another X than the
    /// store's X now (the document moved on between the reads). Their positions are neither
    /// compared nor counted, and they are not in `not_comparable`: the pass reads their
    /// ledger positions again at the store's X and compares again before it writes the
    /// object. So `compared + not_comparable + reread` is the counted accounts.
    Done {
        check: ReadstoreCheck,
        not_comparable: BTreeMap<i64, NotComparable>,
        reread: Vec<i64>,
    },
}

/// Compare the read store with the ledger for one day (spec `checks-readstore.json`).
pub fn readstore_check(i: ReadstoreInputs<'_>) -> Result<ReadstoreOutcome, ReconError> {
    let pending: Vec<i64> = i
        .counted
        .iter()
        .filter(|id| i.store.get(id).is_none_or(|s| !s.ready(i.day)))
        .copied()
        .collect();
    if !pending.is_empty() {
        return Ok(ReadstoreOutcome::Pending(pending));
    }

    // Postings: per counted account, per kept (posting type, adjustment).
    let kept = |t: &str| ::readstore::body::KEPT_POSTING_TYPES.contains(&t);
    let mut ledger_postings: BTreeMap<(i64, &str, bool), (u64, Decimal)> = BTreeMap::new();
    for r in i.summary {
        if i.counted.contains(&r.account_id) && kept(&r.posting_type) {
            let e = ledger_postings
                .entry((r.account_id, &r.posting_type, r.adjustment))
                .or_default();
            e.0 += r.count;
            e.1 += r.sum;
        }
    }
    let store_postings: BTreeMap<(i64, &str, bool), (u64, Decimal)> = i
        .store_postings
        .iter()
        .filter(|((id, t, _), _)| i.counted.contains(id) && kept(t))
        .map(|((id, t, adj), v)| ((*id, t.as_str(), *adj), *v))
        .collect();
    let keys: BTreeSet<&(i64, &str, bool)> = ledger_postings
        .keys()
        .chain(store_postings.keys())
        .collect();
    let zero = (0, Decimal::ZERO);
    let mut postings = Vec::new();
    for k in keys {
        let l = ledger_postings.get(k).copied().unwrap_or(zero);
        let s = store_postings.get(k).copied().unwrap_or(zero);
        if l != s {
            postings.push(PostingFinding {
                account_id: k.0,
                posting_type: k.1.to_string(),
                adjustment: k.2,
                count: l.0,
                amount: l.1.normalize(),
                store_count: s.0,
                store_amount: s.1.normalize(),
            });
        }
    }

    // Positions: at each account's X, when comparable.
    let mut positions = Vec::new();
    let mut not_comparable = BTreeMap::new();
    let mut reread = Vec::new();
    let mut compared = 0;
    for id in i.counted {
        let s = &i.store[id];
        let x = match comparable_at(s) {
            Ok(x) => x,
            Err(why) => {
                not_comparable.insert(*id, why);
                continue;
            }
        };
        let l = i.ledger.get(id).ok_or_else(|| {
            ReconError::Ledger(format!("account {id}: no positions read for {x}"))
        })?;
        if l.as_of != x {
            reread.push(*id);
            continue;
        }
        if l.open_day <= x {
            not_comparable.insert(*id, NotComparable::LedgerBehind);
            continue;
        }
        let rules = i
            .rules
            .get(&(l.product.clone(), l.product_version))
            .ok_or_else(|| {
                ReconError::UnknownProduct(format!("{} v{}", l.product, l.product_version))
            })?;
        let ledger = positions_at(l, x, rules)?;
        let names: BTreeSet<&String> = ledger.keys().chain(s.positions.keys()).collect();
        for name in names {
            let (lv, sv) = (ledger.get(name).copied(), s.positions.get(name).copied());
            if lv != sv {
                positions.push(PositionFinding {
                    account_id: *id,
                    as_of: x,
                    position: name.clone(),
                    ledger: lv.map(|v| v.normalize()),
                    store: sv.map(|v| v.normalize()),
                });
            }
        }
        compared += 1;
    }
    let unknown: BTreeSet<i64> = i.unknown.iter().copied().collect();
    Ok(ReadstoreOutcome::Done {
        check: ReadstoreCheck {
            source: "readstore".into(),
            transit_id: i.transit,
            day: i.day,
            compared,
            not_comparable: not_comparable.keys().copied().collect(),
            positions,
            postings,
            unknown_accounts: unknown.into_iter().collect(),
        },
        not_comparable,
        reread,
    })
}

/// Compare the GL's day with the ledger's summary mapped through the GL's own rules (spec
/// `checks-gl.json`). `counted` are the accounts the ledger counted on the day.
pub fn gl_check(
    transit: i32,
    day: Date,
    counted: &BTreeSet<i64>,
    summary: &[SummaryRow],
    gl: &GlDay,
    rules: &::gl::rules::Rules,
) -> Result<GlCheck, ReconError> {
    let mut check = GlCheck {
        source: "gl".into(),
        transit_id: transit,
        day,
        rules: rules.sha256().to_string(),
        differences: vec![],
        missing_accounts: vec![],
        unknown_accounts: vec![],
        rules_mismatch: false,
        damaged: vec![],
    };
    let manifest: BTreeSet<i64> = gl.accounts.iter().copied().collect();
    check.missing_accounts = counted.difference(&manifest).copied().collect();
    check.unknown_accounts = manifest.difference(counted).copied().collect();
    let damaged: BTreeSet<&String> = gl.damaged.iter().collect();
    check.damaged = damaged.into_iter().cloned().collect();
    if gl.rules != rules.sha256() {
        // two rule files would give false differences: the rows are not compared, but the
        // account lists and damaged files do not depend on the rules
        check.rules_mismatch = true;
        return Ok(check);
    }
    // Every row is all negative or all non-negative, so one side choice holds for each of its
    // postings: the GL amount is |sum| and each side gets `count` legs.
    let mut ours: BTreeMap<(i64, String), (Decimal, Decimal, i64)> = BTreeMap::new();
    for r in summary {
        debug_assert_eq!(
            r.negative,
            r.sum < Decimal::ZERO,
            "account {} {}: a summary row mixes signs",
            r.account_id,
            r.posting_type
        );
        let line = ::gl::line::Line {
            account_id: r.account_id,
            transit_id: transit,
            sequence: 0,
            parent_sequence: None,
            booking_date: day,
            value_date: r.value_date,
            posting_type: r.posting_type.clone(),
            adjustment: r.adjustment,
            amount: r.sum,
            txn_id: None,
        };
        let e = rules
            .entry(&r.product, &line)
            .map_err(|e| ReconError::Config(e.to_string()))?;
        let legs = i64::try_from(r.count)
            .map_err(|_| ReconError::Ledger(format!("count {} out of range", r.count)))?;
        let d = ours.entry((r.account_id, e.debit)).or_default();
        d.0 += e.gl_amount;
        d.2 += legs;
        let c = ours.entry((r.account_id, e.credit)).or_default();
        c.1 += e.gl_amount;
        c.2 += legs;
    }
    if gl.damaged.is_empty() {
        let keys: BTreeSet<&(i64, String)> = ours.keys().chain(gl.rows.keys()).collect();
        let zero = (Decimal::ZERO, Decimal::ZERO, 0);
        for k in keys {
            let o = ours.get(k).copied().unwrap_or(zero);
            let g = gl.rows.get(k).copied().unwrap_or(zero);
            if o != g {
                check.differences.push(GlDifference {
                    account_id: k.0,
                    gl_account: k.1.clone(),
                    debit: o.0.normalize(),
                    credit: o.1.normalize(),
                    legs: o.2,
                    gl_debit: g.0.normalize(),
                    gl_credit: g.1.normalize(),
                    gl_legs: g.2,
                });
            }
        }
    }
    Ok(check)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shapes::StoreAsOf;
    use rust_decimal_macros::dec;
    use serde_json::{Value, json};

    const PRODUCT: &str = "everyday_savings";

    fn d(s: &str) -> Date {
        s.parse().unwrap()
    }

    fn day() -> Date {
        d("2027-02-02")
    }

    fn savings() -> transaction_rules::AccountType {
        serde_json::from_str(include_str!("../../../products/everyday_savings.v2.json")).unwrap()
    }

    fn rules() -> ProductRules {
        let mut r = ProductRules::new();
        r.insert(
            (PRODUCT.to_string(), 2),
            PositionRules::for_recon(&savings()).unwrap(),
        );
        r
    }

    fn row(
        account_id: i64,
        posting_type: &str,
        adjustment: bool,
        value_date: &str,
        count: u64,
        sum: Decimal,
    ) -> SummaryRow {
        SummaryRow {
            account_id,
            product: PRODUCT.into(),
            product_version: 2,
            posting_type: posting_type.into(),
            adjustment,
            value_date: d(value_date),
            negative: sum < Decimal::ZERO,
            count,
            sum,
        }
    }

    // ---- day_end ----

    /// (posting_type, adjustment, value_date, event_type, item, count, amount).
    type LineRow<'a> = (&'a str, bool, Date, &'a str, Option<&'a str>, u64, Decimal);

    fn summary() -> Vec<SummaryRow> {
        vec![
            row(1, "deposit", false, "2027-02-02", 2, dec!(300)),
            row(2, "deposit", false, "2027-02-02", 1, dec!(200.00)),
            row(2, "deposit", false, "2027-01-30", 1, dec!(100)),
            row(1, "withdrawal", false, "2027-02-02", 1, dec!(50)),
            row(1, "fee", true, "2027-02-02", 1, dec!(-5)),
            row(3, "accrual", false, "2027-02-02", 1, dec!(0.0123)),
        ]
    }

    #[test]
    fn day_end_sums_lines_and_totals_over_accounts_in_key_order() {
        let r = day_end(1, day(), 3, &summary());
        assert_eq!((r.transit_id, r.day, r.accounts.counted), (1, day(), 3));
        let lines: Vec<LineRow> = r
            .lines
            .iter()
            .map(|l| {
                (
                    l.posting_type.as_str(),
                    l.adjustment,
                    l.value_date,
                    l.event_type.as_str(),
                    l.item.as_deref(),
                    l.count,
                    l.amount,
                )
            })
            .collect();
        assert_eq!(
            lines,
            vec![
                (
                    "accrual",
                    false,
                    day(),
                    "interest_accrued",
                    None,
                    1,
                    dec!(0.0123)
                ),
                (
                    "deposit",
                    false,
                    d("2027-01-30"),
                    "deposited",
                    None,
                    1,
                    dec!(100)
                ),
                ("deposit", false, day(), "deposited", None, 3, dec!(500)),
                (
                    "fee",
                    true,
                    day(),
                    "month_end_adjusted",
                    Some("fee_charged"),
                    1,
                    dec!(-5)
                ),
                ("withdrawal", false, day(), "withdrawn", None, 1, dec!(50)),
            ]
        );
        let totals: Vec<(&str, bool, u64, Decimal)> = r
            .totals
            .iter()
            .map(|t| (t.posting_type.as_str(), t.adjustment, t.count, t.amount))
            .collect();
        assert_eq!(
            totals,
            vec![
                ("accrual", false, 1, dec!(0.0123)),
                ("deposit", false, 4, dec!(600)),
                ("fee", true, 1, dec!(-5)),
                ("withdrawal", false, 1, dec!(50)),
            ]
        );
        let v: Value = serde_json::from_slice(&r.to_bytes()).unwrap();
        assert_eq!(v["totals"][1]["amount"], json!("600"));
        assert_eq!(v["lines"][0]["item"], Value::Null);
        assert_eq!(v["accounts"], json!({ "counted": 3 }));
        assert_eq!(r.path(), "reports/dt=2027-02-02/transit=1/day-end.json");
    }

    #[test]
    fn day_end_gives_equal_bytes_for_the_summary_in_any_order() {
        let mut reversed = summary();
        reversed.reverse();
        let a = day_end(1, day(), 3, &summary()).to_bytes();
        assert_eq!(a, day_end(1, day(), 3, &reversed).to_bytes());
        assert_eq!(a, day_end(1, day(), 3, &summary()).to_bytes());
    }

    // ---- positions_at ----

    /// Positions in the product's order: balance, accrued, interest_paid, tax_withheld,
    /// fees_charged, fees_waived, min_monthly_balance.
    fn account(
        open_day: &str,
        positions: [Decimal; 7],
        later: &[(&str, &str, Decimal)],
    ) -> LedgerAccount {
        LedgerAccount {
            id: 1,
            product: PRODUCT.into(),
            product_version: 2,
            open_day: d(open_day),
            positions: positions.to_vec(),
            as_of: day(),
            later: later
                .iter()
                .map(|(b, t, a)| (d(b), t.to_string(), *a))
                .collect(),
        }
    }

    fn named(v: &[(&str, Decimal)]) -> BTreeMap<String, Decimal> {
        v.iter().map(|(n, a)| (n.to_string(), *a)).collect()
    }

    #[test]
    fn positions_at_works_back_across_two_later_days_for_credits_and_debits() {
        let rules = PositionRules::for_recon(&savings()).unwrap();
        let a = account(
            "2027-02-05",
            [
                dec!(1170),
                dec!(0.5),
                dec!(10),
                dec!(3),
                dec!(10),
                dec!(2),
                dec!(7),
            ],
            &[
                ("2027-02-03", "deposit", dec!(200)),
                ("2027-02-03", "fee", dec!(5)),
                ("2027-02-04", "withdrawal", dec!(25)),
                ("2027-02-04", "fee_waived", dec!(2)),
            ],
        );
        assert_eq!(
            positions_at(&a, day(), &rules).unwrap(),
            named(&[
                ("balance", dec!(1000)),
                ("interest_paid", dec!(10)),
                ("tax_withheld", dec!(3)),
                ("fees_charged", dec!(5)),
                ("fees_waived", dec!(0)),
            ])
        );
        // At X = D+1 only D+2's postings are taken back; D+1's are on or before X.
        assert_eq!(
            positions_at(&a, d("2027-02-03"), &rules).unwrap(),
            named(&[
                ("balance", dec!(1195)),
                ("interest_paid", dec!(10)),
                ("tax_withheld", dec!(3)),
                ("fees_charged", dec!(10)),
                ("fees_waived", dec!(0)),
            ])
        );
        let bad = account(
            "2027-02-05",
            [Decimal::ZERO; 7],
            &[("2027-02-03", "lower_min", dec!(1))],
        );
        assert!(matches!(
            positions_at(&bad, day(), &rules),
            Err(ReconError::UnknownPostingType(_))
        ));
    }

    // ---- readstore_check ----

    /// Balance 1000, fees charged 5, every other reportable position 0.
    fn ledger_positions() -> [Decimal; 7] {
        [
            dec!(1000),
            dec!(0.5),
            dec!(0),
            dec!(0),
            dec!(5),
            dec!(0),
            dec!(0),
        ]
    }

    fn store_positions() -> BTreeMap<String, Decimal> {
        named(&[
            ("balance", dec!(1000.00)),
            ("interest_paid", dec!(0)),
            ("tax_withheld", dec!(0)),
            ("fees_charged", dec!(5)),
            ("fees_waived", dec!(0)),
        ])
    }

    fn doc(
        id: i64,
        closed_through: Option<&str>,
        x: Option<&str>,
        late: Option<bool>,
    ) -> StoreAccount {
        StoreAccount {
            id,
            rev: 3,
            opened_on: Some(d("2027-01-01")),
            closed_through: closed_through.map(d),
            diverged: false,
            positions: store_positions(),
            as_of: Some(StoreAsOf {
                version: 10,
                day: x.map(d),
                late,
            }),
        }
    }

    fn ready(id: i64) -> StoreAccount {
        doc(id, Some("2027-02-02"), Some("2027-02-02"), Some(false))
    }

    fn ledger(id: i64, open_day: &str) -> LedgerAccount {
        LedgerAccount {
            id,
            ..account(open_day, ledger_positions(), &[])
        }
    }

    /// Two counted accounts, 1 and 2, clean: account 1 deposited 100 and accrued; account 2
    /// only accrued.
    struct Case {
        counted: BTreeSet<i64>,
        summary: Vec<SummaryRow>,
        store: BTreeMap<i64, StoreAccount>,
        postings: StorePostings,
        ledger: BTreeMap<i64, LedgerAccount>,
        unknown: Vec<i64>,
        rules: ProductRules,
    }

    impl Case {
        fn new() -> Case {
            let mut postings = StorePostings::new();
            postings.insert((1, "deposit".into(), false), (1, dec!(100.00)));
            Case {
                counted: [1, 2].into(),
                summary: vec![
                    row(1, "deposit", false, "2027-02-02", 1, dec!(100)),
                    row(1, "accrual", false, "2027-02-02", 1, dec!(0.02)),
                    row(2, "accrual", false, "2027-02-02", 1, dec!(0.01)),
                ],
                store: [(1, ready(1)), (2, ready(2))].into(),
                postings,
                ledger: [(1, ledger(1, "2027-02-03")), (2, ledger(2, "2027-02-03"))].into(),
                unknown: vec![],
                rules: rules(),
            }
        }

        fn run(&self) -> ReadstoreOutcome {
            readstore_check(ReadstoreInputs {
                transit: 1,
                day: day(),
                counted: &self.counted,
                summary: &self.summary,
                store: &self.store,
                store_postings: &self.postings,
                ledger: &self.ledger,
                rules: &self.rules,
                unknown: &self.unknown,
            })
            .unwrap()
        }

        /// The check and the not-comparable causes; nothing to re-read.
        fn done(&self) -> (ReadstoreCheck, BTreeMap<i64, NotComparable>) {
            match self.run() {
                ReadstoreOutcome::Done {
                    check,
                    not_comparable,
                    reread,
                } => {
                    assert_eq!(reread, Vec::<i64>::new());
                    (check, not_comparable)
                }
                other => panic!("not done: {other:?}"),
            }
        }
    }

    #[test]
    fn a_clean_day_has_no_findings_and_an_account_without_kept_types_is_clean() {
        let c = Case::new();
        assert_eq!(
            position_candidates(day(), &c.counted, &c.store),
            vec![(1, day()), (2, day())]
        );
        let (check, nc) = c.done();
        assert_eq!(
            check,
            ReadstoreCheck {
                source: "readstore".into(),
                transit_id: 1,
                day: day(),
                compared: 2,
                not_comparable: vec![],
                positions: vec![],
                postings: vec![],
                unknown_accounts: vec![],
            }
        );
        assert!(nc.is_empty());
        assert!(check.flagged().is_empty());
        assert_eq!(
            check.path(),
            "reports/dt=2027-02-02/transit=1/checks-readstore.json"
        );
    }

    #[test]
    fn a_counted_account_with_no_document_not_ready_or_diverged_is_pending() {
        let mut c = Case::new();
        c.store.remove(&2);
        assert_eq!(c.run(), ReadstoreOutcome::Pending(vec![2]));

        let mut c = Case::new();
        c.store.insert(
            2,
            doc(2, Some("2027-02-01"), Some("2027-02-01"), Some(false)),
        );
        c.store.insert(1, doc(1, None, None, None));
        assert_eq!(c.run(), ReadstoreOutcome::Pending(vec![1, 2]));
        assert_eq!(position_candidates(day(), &c.counted, &c.store), vec![]);

        let mut c = Case::new();
        c.store.get_mut(&1).unwrap().diverged = true;
        assert_eq!(c.run(), ReadstoreOutcome::Pending(vec![1]));
    }

    #[test]
    fn each_cause_of_not_comparable_lists_the_account_and_skips_its_positions() {
        let causes = [
            (
                doc(2, Some("2027-02-02"), None, None),
                NotComparable::Repair,
            ),
            (
                doc(2, Some("2027-02-02"), Some("2027-02-02"), Some(true)),
                NotComparable::Late,
            ),
            (
                doc(2, Some("2027-02-02"), Some("2027-02-02"), None),
                NotComparable::NoLate,
            ),
            (ready(2), NotComparable::LedgerBehind),
        ];
        for (mut doc, cause) in causes {
            let mut c = Case::new();
            doc.positions.insert("balance".into(), dec!(1)); // not compared
            c.store.insert(2, doc);
            if cause == NotComparable::LedgerBehind {
                c.ledger.insert(2, ledger(2, "2027-02-02"));
            } else {
                c.ledger.remove(&2);
                assert_eq!(
                    position_candidates(day(), &c.counted, &c.store),
                    vec![(1, day())],
                    "{cause:?}"
                );
            }
            let (check, nc) = c.done();
            assert_eq!(check.not_comparable, vec![2], "{cause:?}");
            assert_eq!(nc, [(2, cause)].into(), "{cause:?}");
            assert_eq!(check.compared, 1, "{cause:?}");
            assert!(check.positions.is_empty(), "{cause:?}");
        }
    }

    #[test]
    fn x_after_d_is_compared_once_the_current_ledger_open_day_is_past_it() {
        let mut c = Case::new();
        c.store.insert(
            2,
            doc(2, Some("2027-02-03"), Some("2027-02-03"), Some(false)),
        );
        // The ledger is at D+2 now; D+2's deposit is taken back to compare at X = D+1.
        let mut l = ledger(2, "2027-02-04");
        l.as_of = d("2027-02-03");
        l.positions[0] = dec!(1050);
        l.later = vec![(d("2027-02-04"), "deposit".into(), dec!(50))];
        c.ledger.insert(2, l);
        assert_eq!(
            position_candidates(day(), &c.counted, &c.store),
            vec![(1, day()), (2, d("2027-02-03"))]
        );
        let (check, nc) = c.done();
        assert!(nc.is_empty());
        assert_eq!((check.compared, check.positions.len()), (2, 0));
    }

    #[test]
    fn a_posting_difference_is_a_finding_on_either_side() {
        let mut c = Case::new();
        c.postings.clear();
        c.postings
            .insert((2, "withdrawal".into(), false), (1, dec!(7)));
        let (check, _) = c.done();
        assert_eq!(
            check.postings,
            vec![
                PostingFinding {
                    account_id: 1,
                    posting_type: "deposit".into(),
                    adjustment: false,
                    count: 1,
                    amount: dec!(100),
                    store_count: 0,
                    store_amount: dec!(0),
                },
                PostingFinding {
                    account_id: 2,
                    posting_type: "withdrawal".into(),
                    adjustment: false,
                    count: 0,
                    amount: dec!(0),
                    store_count: 1,
                    store_amount: dec!(7),
                },
            ]
        );
        assert!(check.positions.is_empty());
        assert_eq!(check.flagged(), [1, 2].into());
        let v: Value = serde_json::from_slice(&check.to_bytes()).unwrap();
        assert_eq!(v["postings"][0]["store_amount"], json!("0"));
    }

    #[test]
    fn a_position_difference_is_a_finding_and_an_absent_position_is_one() {
        let mut c = Case::new();
        let s = c.store.get_mut(&1).unwrap();
        s.positions.insert("balance".into(), dec!(95.00));
        s.positions.remove("fees_waived");
        let (check, _) = c.done();
        assert_eq!(
            check.positions,
            vec![
                PositionFinding {
                    account_id: 1,
                    as_of: day(),
                    position: "balance".into(),
                    ledger: Some(dec!(1000)),
                    store: Some(dec!(95)),
                },
                PositionFinding {
                    account_id: 1,
                    as_of: day(),
                    position: "fees_waived".into(),
                    ledger: Some(dec!(0)),
                    store: None,
                },
            ]
        );
        assert!(check.postings.is_empty());
        assert_eq!(check.flagged(), [1].into());
        let v: Value = serde_json::from_slice(&check.to_bytes()).unwrap();
        assert_eq!(v["positions"][0]["store"], json!("95"));
        assert_eq!(v["positions"][1]["store"], Value::Null);
    }

    #[test]
    fn a_ledger_read_for_another_x_is_re_read_not_compared_or_counted() {
        // The document moved on to X = D+1 after the ledger was read for X = D: the positions
        // read are for the wrong X, and would be compared wrong.
        let mut c = Case::new();
        c.store.insert(
            2,
            doc(2, Some("2027-02-03"), Some("2027-02-03"), Some(false)),
        );
        c.store
            .get_mut(&2)
            .unwrap()
            .positions
            .insert("balance".into(), dec!(1)); // not compared
        c.ledger.insert(2, ledger(2, "2027-02-04"));
        let ReadstoreOutcome::Done {
            check,
            not_comparable,
            reread,
        } = c.run()
        else {
            panic!("not done");
        };
        assert_eq!(reread, vec![2]);
        assert!(not_comparable.is_empty());
        assert_eq!(check.not_comparable, Vec::<i64>::new());
        assert_eq!(check.compared, 1);
        assert!(check.positions.is_empty());
        // Its postings are still compared.
        assert!(check.postings.is_empty());

        // An earlier X than the store's is re-read too.
        let mut c = Case::new();
        c.ledger.get_mut(&1).unwrap().as_of = d("2027-02-01");
        let ReadstoreOutcome::Done { check, reread, .. } = c.run() else {
            panic!("not done");
        };
        assert_eq!((reread, check.compared), (vec![1], 1));
    }

    #[test]
    fn store_postings_of_a_type_not_kept_or_an_account_not_counted_are_ignored() {
        let mut c = Case::new();
        // the read store keeps no accrual postings; if it had some they are not compared
        c.postings
            .insert((2, "accrual".into(), false), (3, dec!(9)));
        // account 5 is not counted on the day, on either side
        c.postings
            .insert((5, "deposit".into(), false), (1, dec!(40)));
        c.summary
            .push(row(5, "withdrawal", false, "2027-02-02", 1, dec!(8)));
        let (check, _) = c.done();
        assert!(check.postings.is_empty(), "{:?}", check.postings);
        assert!(check.flagged().is_empty());
    }

    #[test]
    fn unknown_accounts_passed_in_are_listed_sorted() {
        let mut c = Case::new();
        c.unknown = vec![9, 7, 9];
        let (check, _) = c.done();
        assert_eq!(check.unknown_accounts, vec![7, 9]);
        assert!(check.flagged().is_empty());
    }

    #[test]
    fn an_unknown_product_or_a_missing_ledger_read_is_an_error() {
        let mut c = Case::new();
        c.ledger.get_mut(&1).unwrap().product_version = 9;
        let i = ReadstoreInputs {
            transit: 1,
            day: day(),
            counted: &c.counted,
            summary: &c.summary,
            store: &c.store,
            store_postings: &c.postings,
            ledger: &c.ledger,
            rules: &c.rules,
            unknown: &c.unknown,
        };
        assert!(matches!(
            readstore_check(i),
            Err(ReconError::UnknownProduct(_))
        ));
        let mut without = c.ledger.clone();
        without.remove(&1);
        let i = ReadstoreInputs {
            ledger: &without,
            ..i
        };
        assert!(matches!(readstore_check(i), Err(ReconError::Ledger(_))));
    }

    // ---- gl_check ----

    fn gl_rules() -> ::gl::rules::Rules {
        let rule = |t: &str, debit: &str, credit: &str| {
            json!({ "product": PRODUCT, "posting_type": t, "effective_from": "2026-01-01",
                    "debit": debit, "credit": credit })
        };
        let rules = json!({ "rules": [
            rule("deposit", "cash", "customer_deposits"),
            rule("withdrawal", "customer_deposits", "cash"),
            rule("fee", "customer_deposits", "fee_income"),
        ]});
        let dir = std::env::temp_dir().join(format!("recon-gl-rules-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("rules.json");
        std::fs::write(&path, rules.to_string()).unwrap();
        ::gl::rules::Rules::load(&path).unwrap()
    }

    type Rows = BTreeMap<(i64, String), (Decimal, Decimal, i64)>;

    fn rows(v: &[(i64, &str, Decimal, Decimal, i64)]) -> Rows {
        v.iter()
            .map(|(a, g, dr, cr, l)| ((*a, g.to_string()), (*dr, *cr, *l)))
            .collect()
    }

    fn gl_day(rules: &::gl::rules::Rules, accounts: &[i64], rows: Rows) -> GlDay {
        GlDay {
            accounts: accounts.to_vec(),
            rules: rules.sha256().to_string(),
            rows,
            damaged: vec![],
        }
    }

    fn check(summary: &[SummaryRow], gl: &GlDay, rules: &::gl::rules::Rules) -> GlCheck {
        gl_check(1, day(), &[1].into(), summary, gl, rules).unwrap()
    }

    #[test]
    fn a_deposit_and_a_withdrawal_map_to_both_sides_with_their_legs() {
        let r = gl_rules();
        let summary = [
            row(1, "deposit", false, "2027-02-02", 2, dec!(200)),
            row(1, "withdrawal", false, "2027-02-01", 1, dec!(50)),
        ];
        let expected = rows(&[
            (1, "cash", dec!(200), dec!(50), 3),
            (1, "customer_deposits", dec!(50), dec!(200), 3),
        ]);
        let c = check(&summary, &gl_day(&r, &[1], expected), &r);
        assert_eq!(
            c,
            GlCheck {
                source: "gl".into(),
                transit_id: 1,
                day: day(),
                rules: r.sha256().into(),
                differences: vec![],
                missing_accounts: vec![],
                unknown_accounts: vec![],
                rules_mismatch: false,
                damaged: vec![],
            }
        );
        assert_eq!(c.path(), "reports/dt=2027-02-02/transit=1/checks-gl.json");

        let off = rows(&[
            (1, "cash", dec!(200), dec!(50), 3),
            (1, "customer_deposits", dec!(50), dec!(150), 2),
        ]);
        let c = check(&summary, &gl_day(&r, &[1], off), &r);
        assert_eq!(
            c.differences,
            vec![GlDifference {
                account_id: 1,
                gl_account: "customer_deposits".into(),
                debit: dec!(50),
                credit: dec!(200),
                legs: 3,
                gl_debit: dec!(50),
                gl_credit: dec!(150),
                gl_legs: 2,
            }]
        );
    }

    #[test]
    fn a_negative_fee_refund_swaps_the_sides() {
        let r = gl_rules();
        let summary = [row(1, "fee", true, "2027-01-31", 1, dec!(-5.00))];
        let swapped = rows(&[
            (1, "fee_income", dec!(5), dec!(0), 1),
            (1, "customer_deposits", dec!(0), dec!(5), 1),
        ]);
        assert!(
            check(&summary, &gl_day(&r, &[1], swapped), &r)
                .differences
                .is_empty()
        );
        let unswapped = rows(&[
            (1, "customer_deposits", dec!(5), dec!(0), 1),
            (1, "fee_income", dec!(0), dec!(5), 1),
        ]);
        assert_eq!(
            check(&summary, &gl_day(&r, &[1], unswapped), &r)
                .differences
                .len(),
            2
        );
    }

    #[test]
    fn a_zero_amount_gives_legs_and_no_money() {
        let r = gl_rules();
        let summary = [row(1, "deposit", false, "2027-02-02", 1, dec!(0))];
        let zero = rows(&[
            (1, "cash", dec!(0), dec!(0), 1),
            (1, "customer_deposits", dec!(0), dec!(0), 1),
        ]);
        assert!(
            check(&summary, &gl_day(&r, &[1], zero), &r)
                .differences
                .is_empty()
        );
        let c = check(&summary, &gl_day(&r, &[1], Rows::new()), &r);
        assert_eq!(
            c.differences
                .iter()
                .map(|d| (d.gl_account.as_str(), d.legs, d.gl_legs))
                .collect::<Vec<_>>(),
            vec![("cash", 1, 0), ("customer_deposits", 1, 0)]
        );
    }

    #[test]
    fn a_rules_mismatch_compares_no_rows_but_keeps_the_account_lists_and_damage() {
        let r = gl_rules();
        let summary = [row(1, "deposit", false, "2027-02-02", 1, dec!(10))];
        let mut gl = gl_day(&r, &[2], rows(&[(2, "cash", dec!(4), dec!(0), 1)]));
        gl.rules = "another".into();
        gl.damaged = vec!["z.parquet".into(), "accounts.parquet".into()];
        let c = check(&summary, &gl, &r);
        assert_eq!(
            c,
            GlCheck {
                source: "gl".into(),
                transit_id: 1,
                day: day(),
                rules: r.sha256().into(),
                differences: vec![],
                missing_accounts: vec![1],
                unknown_accounts: vec![2],
                rules_mismatch: true,
                damaged: vec!["accounts.parquet".into(), "z.parquet".into()],
            }
        );
    }

    /// With the test rules: a fee debits `customer_deposits` and credits `fee_income`; a
    /// negative one swaps them.
    #[test]
    fn a_fee_and_a_fee_refund_of_one_day_map_to_opposite_sides() {
        let r = gl_rules();
        let summary = [
            row(1, "deposit", false, "2027-02-02", 1, dec!(10)),
            row(1, "fee", false, "2027-02-02", 1, dec!(5)),
            row(1, "fee", false, "2027-02-02", 1, dec!(-2)),
        ];
        // deposit 10: cash Dr 10, customer_deposits Cr 10
        // fee 5: customer_deposits Dr 5, fee_income Cr 5
        // fee -2, swapped: fee_income Dr 2, customer_deposits Cr 2
        let expected = rows(&[
            (1, "cash", dec!(10), dec!(0), 1),
            (1, "customer_deposits", dec!(5), dec!(12), 3),
            (1, "fee_income", dec!(2), dec!(5), 2),
        ]);
        assert_eq!(
            check(&summary, &gl_day(&r, &[1], expected), &r).differences,
            vec![]
        );
        // Mapping the net fee (3) instead would give one fee leg pair with no refund side.
        let netted = rows(&[
            (1, "cash", dec!(10), dec!(0), 1),
            (1, "customer_deposits", dec!(3), dec!(10), 2),
            (1, "fee_income", dec!(0), dec!(3), 1),
        ]);
        assert_eq!(
            check(&summary, &gl_day(&r, &[1], netted), &r)
                .differences
                .len(),
            2
        );
    }

    #[test]
    fn one_type_with_two_value_dates_sums_into_one_row() {
        let r = gl_rules();
        let summary = [
            row(1, "deposit", false, "2027-02-02", 2, dec!(30)),
            row(1, "deposit", false, "2027-01-29", 1, dec!(7)),
        ];
        let expected = rows(&[
            (1, "cash", dec!(37), dec!(0), 3),
            (1, "customer_deposits", dec!(0), dec!(37), 3),
        ]);
        assert_eq!(
            check(&summary, &gl_day(&r, &[1], expected), &r).differences,
            vec![]
        );
        let one_date = rows(&[
            (1, "cash", dec!(30), dec!(0), 2),
            (1, "customer_deposits", dec!(0), dec!(30), 2),
        ]);
        assert_eq!(
            check(&summary, &gl_day(&r, &[1], one_date), &r)
                .differences
                .len(),
            2
        );
    }

    #[test]
    fn a_missing_account_and_an_account_only_in_the_gl_are_found() {
        let r = gl_rules();
        let summary = [row(1, "deposit", false, "2027-02-02", 1, dec!(10))];
        let gl = gl_day(
            &r,
            &[1, 3],
            rows(&[
                (1, "cash", dec!(10), dec!(0), 1),
                (1, "customer_deposits", dec!(0), dec!(10), 1),
                (3, "cash", dec!(4), dec!(0), 1),
            ]),
        );
        let c = gl_check(1, day(), &[1, 2].into(), &summary, &gl, &r).unwrap();
        assert_eq!(c.missing_accounts, vec![2]);
        assert_eq!(c.unknown_accounts, vec![3]);
        assert_eq!(
            c.differences,
            vec![GlDifference {
                account_id: 3,
                gl_account: "cash".into(),
                debit: dec!(0),
                credit: dec!(0),
                legs: 0,
                gl_debit: dec!(4),
                gl_credit: dec!(0),
                gl_legs: 1,
            }]
        );
    }

    #[test]
    fn damaged_files_are_reported_and_rows_not_compared() {
        let r = gl_rules();
        let summary = [row(1, "deposit", false, "2027-02-02", 1, dec!(10))];
        let mut gl = gl_day(&r, &[1], Rows::new());
        gl.damaged = vec!["accounts.parquet".into()];
        let c = check(&summary, &gl, &r);
        assert_eq!(c.damaged, vec!["accounts.parquet".to_string()]);
        assert!(c.differences.is_empty());
    }

    #[test]
    fn a_posting_type_without_a_rule_is_an_error() {
        let r = gl_rules();
        let summary = [row(1, "accrual", false, "2027-02-02", 1, dec!(1))];
        assert!(matches!(
            gl_check(
                1,
                day(),
                &[1].into(),
                &summary,
                &gl_day(&r, &[1], Rows::new()),
                &r
            ),
            Err(ReconError::Config(_))
        ));
    }
}
