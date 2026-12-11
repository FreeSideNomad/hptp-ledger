//! V8 and V9 (spec, "Metrics, harness, deploy and UI") on hand-made recon objects and a
//! hand-made truth: no stack. V8 holds `day-end.json` to the truth's totals and lines; V9 holds
//! both check objects empty of findings, and allows `not_comparable` only for touched accounts.

use std::collections::{BTreeMap, BTreeSet};

use harness::outputs::{ReconDay, ReconRead};
use harness::verify::{self, Check, Finding, Line, Truth, TruthAccount};
use jiff::civil::Date;
use recon::objects::{
    Counted, DayEnd, GlCheck, GlDifference, PositionFinding, PostingFinding, ReadstoreCheck, Total,
};
use rust_decimal::Decimal;

const T: i32 = 1;

fn d(s: &str) -> Date {
    s.parse().unwrap()
}

fn day() -> Date {
    d("2027-02-02")
}

fn line(posting_type: &str, amount: i64) -> Line {
    Line {
        booking_date: day(),
        value_date: day(),
        posting_type: posting_type.into(),
        adjustment: false,
        amount: Decimal::new(amount, 0),
        txn_id: None,
    }
}

fn account(postings: Vec<Line>) -> TruthAccount {
    TruthAccount {
        transit: T,
        opened_on: d("2027-01-30"),
        known: true,
        postings,
        sampled: true,
        closed_through: Some(day()),
    }
}

/// Accounts 7 and 8 of transit 1, with a deposit and a withdrawal booked on the day.
fn truth() -> Truth {
    Truth {
        accounts: BTreeMap::from([
            (7, account(vec![line("deposit", 200)])),
            (8, account(vec![line("withdrawal", -50)])),
        ]),
        keys: vec![(T, day())],
        touched: BTreeSet::new(),
    }
}

/// The three objects recon writes for the truth's day, with no finding.
fn clean(truth: &Truth) -> ReconRead {
    let totals = truth
        .report_totals(T, day())
        .into_iter()
        .map(
            |((event_type, posting_type, adjustment, item), (count, amount))| Total {
                event_type,
                posting_type,
                adjustment,
                item,
                count,
                amount,
            },
        )
        .collect();
    let lines = truth
        .report_lines(T, day())
        .into_iter()
        .map(
            |((event_type, posting_type, adjustment, item, value_date), (count, amount))| {
                recon::objects::Line {
                    event_type,
                    posting_type,
                    adjustment,
                    item,
                    value_date,
                    count,
                    amount,
                }
            },
        )
        .collect();
    let day_end = DayEnd {
        transit_id: T,
        day: day(),
        accounts: Counted { counted: 2 },
        lines,
        totals,
    };
    let readstore = ReadstoreCheck {
        source: "readstore".into(),
        transit_id: T,
        day: day(),
        compared: 2,
        not_comparable: vec![],
        positions: vec![],
        postings: vec![],
        unknown_accounts: vec![],
    };
    let gl = GlCheck {
        source: "gl".into(),
        transit_id: T,
        day: day(),
        rules: "abc".into(),
        differences: vec![],
        missing_accounts: vec![],
        unknown_accounts: vec![],
        rules_mismatch: false,
        damaged: vec![],
    };
    ReconRead {
        days: BTreeMap::from([(
            (T, day()),
            ReconDay {
                report: Some(day_end),
                readstore: Some(readstore),
                gl: Some(gl),
            },
        )]),
        errors: vec![],
    }
}

fn the_day(r: &mut ReconRead) -> &mut ReconDay {
    r.days.get_mut(&(T, day())).unwrap()
}

/// Exactly one finding, of `check`, for the day, naming `account` if given.
fn one(found: Vec<Finding>, check: Check, account: Option<i64>) {
    assert_eq!(found.len(), 1, "{found:#?}");
    let f = &found[0];
    assert_eq!(
        (f.check, f.transit, f.day, f.account),
        (check, Some(T), Some(day()), account),
        "{f}"
    );
}

#[test]
fn a_clean_day_has_no_finding() {
    let truth = truth();
    let read = clean(&truth);
    assert!(verify::report(&truth, &read).is_empty());
    assert!(verify::checks(&truth, &read).is_empty());
}

#[test]
fn v8_holds_the_day_end_to_the_truth() {
    let truth = truth();
    let mut r = clean(&truth);
    the_day(&mut r).report = None;
    one(verify::report(&truth, &r), Check::V8, None);

    let mut r = clean(&truth);
    the_day(&mut r).report.as_mut().unwrap().accounts.counted = 3;
    one(verify::report(&truth, &r), Check::V8, None);

    let mut r = clean(&truth);
    the_day(&mut r).report.as_mut().unwrap().totals[0].amount += Decimal::new(1, 2);
    let found = verify::report(&truth, &r);
    one(found.clone(), Check::V8, None);
    assert!(found[0].detail.starts_with("totals:"), "{}", found[0]);

    let mut r = clean(&truth);
    the_day(&mut r).report.as_mut().unwrap().lines[1].count += 1;
    let found = verify::report(&truth, &r);
    one(found.clone(), Check::V8, None);
    assert!(found[0].detail.starts_with("lines:"), "{}", found[0]);

    let mut r = clean(&truth);
    the_day(&mut r).report.as_mut().unwrap().day = d("2027-02-03");
    one(verify::report(&truth, &r), Check::V8, None);
}

#[test]
fn v9_finds_a_missing_check_object() {
    let truth = truth();
    let mut r = clean(&truth);
    the_day(&mut r).readstore = None;
    let found = verify::checks(&truth, &r);
    one(found.clone(), Check::V9, None);
    assert!(found[0].detail.contains("checks-readstore"), "{}", found[0]);
    let mut r = clean(&truth);
    the_day(&mut r).gl = None;
    let found = verify::checks(&truth, &r);
    one(found.clone(), Check::V9, None);
    assert!(found[0].detail.contains("checks-gl"), "{}", found[0]);
}

#[test]
fn v9_finds_each_read_store_finding_with_its_account() {
    let truth = truth();
    let mut r = clean(&truth);
    the_day(&mut r)
        .readstore
        .as_mut()
        .unwrap()
        .positions
        .push(PositionFinding {
            account_id: 7,
            as_of: day(),
            position: "balance".into(),
            ledger: Some(Decimal::TWO),
            store: None,
        });
    one(verify::checks(&truth, &r), Check::V9, Some(7));

    let mut r = clean(&truth);
    the_day(&mut r)
        .readstore
        .as_mut()
        .unwrap()
        .postings
        .push(PostingFinding {
            account_id: 8,
            posting_type: "withdrawal".into(),
            adjustment: false,
            count: 1,
            amount: Decimal::new(-50, 0),
            store_count: 0,
            store_amount: Decimal::ZERO,
        });
    one(verify::checks(&truth, &r), Check::V9, Some(8));

    let mut r = clean(&truth);
    the_day(&mut r)
        .readstore
        .as_mut()
        .unwrap()
        .unknown_accounts
        .push(99);
    one(verify::checks(&truth, &r), Check::V9, Some(99));
}

#[test]
fn not_comparable_is_a_finding_only_for_an_account_no_fault_touched() {
    let mut truth = truth();
    let mut r = clean(&truth);
    the_day(&mut r)
        .readstore
        .as_mut()
        .unwrap()
        .not_comparable
        .push(7);
    one(verify::checks(&truth, &r), Check::V9, Some(7));
    truth.touched.insert(7);
    assert!(verify::checks(&truth, &r).is_empty());
}

#[test]
fn v9_finds_each_gl_finding() {
    let truth = truth();
    type Change = Box<dyn Fn(&mut GlCheck)>;
    let cases: Vec<(Change, Option<i64>)> = vec![
        (
            Box::new(|c| {
                c.differences.push(GlDifference {
                    account_id: 7,
                    gl_account: "2100-deposits".into(),
                    debit: Decimal::ZERO,
                    credit: Decimal::new(200, 0),
                    legs: 1,
                    gl_debit: Decimal::ZERO,
                    gl_credit: Decimal::ZERO,
                    gl_legs: 0,
                })
            }),
            Some(7),
        ),
        (Box::new(|c| c.missing_accounts.push(8)), Some(8)),
        (Box::new(|c| c.unknown_accounts.push(99)), Some(99)),
        (
            Box::new(|c| c.damaged.push("accounts.parquet".into())),
            None,
        ),
        (Box::new(|c| c.rules_mismatch = true), None),
    ];
    for (change, account) in cases {
        let mut r = clean(&truth);
        change(the_day(&mut r).gl.as_mut().unwrap());
        one(verify::checks(&truth, &r), Check::V9, account);
    }
}

#[test]
fn v9_finds_a_check_object_of_another_transit_or_day() {
    let truth = truth();
    let mut r = clean(&truth);
    the_day(&mut r).readstore.as_mut().unwrap().day = d("2027-02-03");
    let found = verify::checks(&truth, &r);
    one(found.clone(), Check::V9, None);
    assert!(
        found[0]
            .detail
            .starts_with("checks-readstore is of transit"),
        "{}",
        found[0]
    );

    let mut r = clean(&truth);
    the_day(&mut r).gl.as_mut().unwrap().transit_id = T + 1;
    let found = verify::checks(&truth, &r);
    one(found.clone(), Check::V9, None);
    assert!(
        found[0].detail.starts_with("checks-gl is of transit"),
        "{}",
        found[0]
    );
}
