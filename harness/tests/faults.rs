//! The fault schedule (plan 10, Task 7): unit tests, no stack.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use harness::faults::{
    self, Kill, POISON_DEPOSIT, Product, Schedule, Step, When, write_poisoned_product,
};
use harness::generate::Generator;
use harness::profile::{FaultSet, Profile};
use harness::verify::{Allowed, Check, Finding};
use jiff::ToSpan;
use jiff::civil::Date;
use rust_decimal::Decimal;
use uuid::Uuid;

fn ci() -> Profile {
    Profile::load(Path::new(env!("CARGO_MANIFEST_DIR")).join("profiles/ci.toml")).unwrap()
}

fn schedule(profile: &Profile) -> Schedule {
    Schedule::from(profile, &Generator::new(profile)).unwrap()
}

#[test]
fn the_threshold_is_five_billion() {
    assert_eq!(POISON_DEPOSIT, "5000000000.00".parse::<Decimal>().unwrap());
}

#[test]
fn the_ci_profile_places_every_fault() {
    let profile = ci();
    let s = schedule(&profile);
    let f = s.failure().expect("the day-end failure");
    assert_eq!(f.cohort_a.len(), 3);
    assert_eq!(f.cohort_b.len(), 2);
    assert!(f.repair() + 1.day() <= profile.last_day);
    // cohort A spans both transits
    let transits: std::collections::BTreeSet<i32> = f.cohort_a.iter().map(|m| m.transit).collect();
    assert_eq!(transits.len(), 2);
    let kills: Vec<(Kill, When)> = s.kills().values().flatten().copied().collect();
    for k in [
        Kill::Ledger,
        Kill::Connect,
        Kill::Consumer("readstore"),
        Kill::Consumer("gl"),
        Kill::Consumer("archiver"),
        Kill::Consumer("recon"),
    ] {
        assert_eq!(
            kills.iter().filter(|(x, _)| *x == k).count(),
            1,
            "{k:?} once"
        );
    }
    // each kill on a day of its own, none around F, none on the first or last day
    assert_eq!(s.kills().len(), kills.len());
    eprintln!(
        "F = {}; kills {:?}; rewrite {:?}",
        f.day,
        s.kills(),
        s.rewrite()
    );
    for d in s.kills().keys() {
        assert!(*d >= profile.first_day && *d < profile.last_day);
        assert!(*d < f.day - 1.day() || *d > f.repair() + 1.day(), "{d}");
    }
    let (r, x) = s.rewrite().expect("the rewrite");
    assert!(r > profile.first_day && r < profile.last_day);
    assert!(!f.in_a(x.number) && !f.in_b(x.number));
    // the cohorts and X are distinct accounts
    let mut numbers: Vec<u32> = f
        .cohort_a
        .iter()
        .chain(&f.cohort_b)
        .map(|m| m.number)
        .chain([x.number])
        .collect();
    numbers.sort();
    numbers.dedup();
    assert_eq!(numbers.len(), 6);
}

#[test]
fn a_day_end_failure_that_does_not_fit_is_an_error() {
    // too few days: F needs two days before it and F + 3 within the run
    let mut short = ci();
    short.last_day = short.first_day + 3.days();
    let e = Schedule::from(&short, &Generator::new(&short)).unwrap_err();
    assert!(e.contains("day-end failure"), "{e}");
    // too few accounts for cohorts A and B
    let mut small = ci();
    small.accounts = 4;
    let e = Schedule::from(&small, &Generator::new(&small)).unwrap_err();
    assert!(e.contains("cohort"), "{e}");
    // without the failure, neither matters
    short.faults = FaultSet::none();
    assert!(Schedule::from(&short, &Generator::new(&short)).is_ok());
}

#[test]
fn no_faults_no_steps_but_the_day() {
    let mut profile = ci();
    profile.faults = FaultSet::none();
    let s = schedule(&profile);
    assert!(s.failure().is_none() && s.rewrite().is_none() && s.kills().is_empty());
    let d = profile.first_day + 5.days();
    assert_eq!(
        s.steps(d),
        vec![Step::Clock, Step::Intake(vec![]), Step::Barrier]
    );
    assert!(s.allowed().rules.is_empty());
}

#[test]
fn the_steps_on_f_plus_2_are_in_the_spec_order() {
    let s = schedule(&ci());
    let f = s.failure().unwrap();
    assert_eq!(
        s.steps(f.day),
        vec![
            Step::Clock,
            Step::RestartLedger(Product::Poisoned),
            Step::Intake(vec![]),
            Step::Barrier
        ]
    );
    assert_eq!(
        s.steps(f.second()),
        vec![Step::Clock, Step::Intake(vec![]), Step::Barrier]
    );
    // 1. the clock; 2. cohort A announced for F + 1; 3. cohort B's deposits; 4. the fix;
    // 5. cohort A's late closes, cohort B rolled, the repaired command resent; 6. the rest
    assert_eq!(
        s.steps(f.repair()),
        vec![
            Step::Clock,
            Step::WaitAnnounced(f.second()),
            Step::DepositCohortB,
            Step::RestartLedger(Product::Corrected),
            Step::WaitLateClosed,
            Step::RollCohortB,
            Step::ResendRepaired,
            Step::Intake(vec![]),
            Step::Barrier,
        ]
    );
    let (r, _) = s.rewrite().unwrap();
    assert_eq!(s.steps(r).last(), Some(&Step::Rewrite));
}

#[test]
fn no_generated_command_for_cohort_a_between_f_plus_1_and_its_repair() {
    let profile = ci();
    let generator = Generator::new(&profile);
    let s = Schedule::from(&profile, &generator).unwrap();
    let f = s.failure().unwrap();
    for m in &f.cohort_a {
        // on F: the generator's commands, then the threshold deposit last
        let planned = generator.day(m.number, f.day);
        assert!(!planned.is_empty());
        let on_f = s.commands(f.day, m.number, planned.clone());
        assert_eq!(&on_f[..planned.len()], &planned[..]);
        let last = on_f.last().unwrap();
        assert_eq!(last.amount, POISON_DEPOSIT);
        assert_eq!(last.value_date, f.day);
        // on F + 1: only the parked command, if the account has one
        let generated = generator.day(m.number, f.second());
        assert!(!generated.is_empty());
        let sent = s.commands(f.second(), m.number, generated);
        let parked: Vec<Uuid> = [&f.retried, &f.cancelled]
            .iter()
            .filter(|p| p.member.number == m.number)
            .map(|p| p.command.txn_id)
            .collect();
        assert_eq!(
            sent.iter().map(|c| c.txn_id).collect::<Vec<_>>(),
            parked,
            "account number {}",
            m.number
        );
        // on F + 2 its commands come after the repair steps, unchanged
        let generated = generator.day(m.number, f.repair());
        assert_eq!(
            s.commands(f.repair(), m.number, generated.clone()),
            generated
        );
    }
    let steps = s.steps(f.repair());
    let intake = steps
        .iter()
        .position(|s| matches!(s, Step::Intake(_)))
        .unwrap();
    for repair in [
        Step::WaitLateClosed,
        Step::RollCohortB,
        Step::ResendRepaired,
    ] {
        assert!(steps.iter().position(|s| *s == repair).unwrap() < intake);
    }
    // cohort B and everyone else unchanged on F + 1
    for m in &f.cohort_b {
        let generated = generator.day(m.number, f.second());
        assert_eq!(
            s.commands(f.second(), m.number, generated.clone()),
            generated
        );
    }
    assert_eq!(s.flagged_after(f.day).len(), 3);
    assert!(s.flagged_after(f.second()).is_empty());
}

/// The two commands answered `account_under_repair` on F + 1 (sync-posting spec, "The failure
/// cohort"): two accounts, two `txn_id`s; the one resent on F + 2 is back-valued there.
#[test]
fn the_cohorts_two_f_plus_1_commands_are_apart_and_value_dated_f_plus_1() {
    let s = schedule(&ci());
    let f = s.failure().unwrap();
    assert_ne!(f.retried.command.txn_id, f.cancelled.command.txn_id);
    assert_ne!(f.retried.member.number, f.cancelled.member.number);
    for p in [&f.retried, &f.cancelled] {
        assert!(f.in_a(p.member.number));
        assert_eq!(p.command.value_date, f.second());
    }
}

#[test]
fn the_schedule_allows_cohort_a_on_f_and_f_plus_1_only() {
    let s = schedule(&ci());
    let f = s.failure().unwrap();
    let a = f.cohort_a[0];
    let ids = [(a.opening_txn, 42)].into_iter().collect();
    let allowed = s.allowed();
    let failed = |day: Date| {
        Finding::new(Check::V7, "in accounts_failed")
            .account(42)
            .day(day)
    };
    assert!(allowed.allows(&failed(f.day), &ids));
    assert!(allowed.allows(&failed(f.second()), &ids));
    assert!(!allowed.allows(&failed(f.repair()), &ids));
    assert!(!allowed.allows(&failed(f.day).account(43), &ids));
    let other = Finding::new(Check::V7, "totals: …").account(42).day(f.day);
    assert!(!allowed.allows(&other, &ids));
}

#[test]
fn a_lasting_recon_finding_is_never_allowed() {
    let s = schedule(&ci());
    let f = s.failure().unwrap();
    let (_, x) = s.rewrite().unwrap();
    let ids = [(f.cohort_a[0].opening_txn, 42), (x.opening_txn, 43)]
        .into_iter()
        .collect();
    let allowed = s.allowed();
    for (account, day) in [(42, f.day), (42, f.second()), (43, f.repair())] {
        for f in [
            Finding::new(Check::V8, "totals: …"),
            Finding::new(Check::V9, "checks-readstore: position balance at …"),
            Finding::new(
                Check::V9,
                "checks-readstore: in not_comparable, and no fault …",
            ),
            Finding::new(Check::V9, "checks-gl: in missing_accounts"),
        ] {
            let f = f.account(account).day(day);
            assert!(!allowed.allows(&f, &ids), "{f}");
        }
    }
}

#[test]
fn the_touched_accounts_are_both_cohorts_the_parked_and_x() {
    let s = schedule(&ci());
    let f = s.failure().unwrap();
    let (_, x) = s.rewrite().unwrap();
    let mut want: BTreeSet<Uuid> = f
        .cohort_a
        .iter()
        .chain(&f.cohort_b)
        .map(|m| m.opening_txn)
        .collect();
    want.insert(f.retried.member.opening_txn);
    want.insert(f.cancelled.member.opening_txn);
    want.insert(x.opening_txn);
    assert_eq!(s.touched(), want);
    assert!(!f.cohort_b.is_empty());
    // by the ledger's ids; an account the ledger never opened is left out
    let ids: BTreeMap<Uuid, i64> = want
        .iter()
        .skip(1)
        .zip(100..)
        .map(|(t, i)| (*t, i))
        .chain([(Uuid::from_u128(1), 7)])
        .collect();
    let touched = harness::faults::touched_accounts(&s, &ids);
    assert_eq!(touched.len(), want.len() - 1);
    assert!(!touched.contains(&7));
    // no faults, nothing touched
    let mut profile = ci();
    profile.faults = FaultSet::none();
    assert!(schedule(&profile).touched().is_empty());
}

#[test]
fn an_unanswered_opening_allows_its_own_findings_only() {
    let txn = Uuid::from_u128(7);
    let allowed = Allowed::unanswered_opening(5, txn);
    let ids = [(txn, 9)].into_iter().collect();
    let day: Date = "2027-02-01".parse().unwrap();
    let yes = [
        // its one finding under the contract: its account_opened settles it
        Finding::new(
            Check::V3,
            format!(
                "{} {txn} got no answer at its last attempt",
                harness::verify::UNRESOLVED
            ),
        ),
        // should the event never come
        Finding::new(
            Check::V3,
            format!("4 commands for account number 5 not sent: its opening {txn} …"),
        )
        .day(day),
        Finding::new(Check::V2, "events for an account the model never opened: …")
            .account(9)
            .day(day),
        Finding::new(
            Check::V4,
            "the ledger holds an account the model never opened: …",
        )
        .account(9),
    ];
    for f in &yes {
        assert!(allowed.allows(f, &ids), "{f}");
    }
    let no = [
        Finding::new(Check::V2, "missing: …").account(9),
        Finding::new(Check::V2, "events for an account the model never opened").account(10),
        Finding::new(Check::V3, "for account number 6 not sent"),
        // a doubled opening is a finding of its own, never allowed
        Finding::new(
            Check::V3,
            format!("{txn} has 2 outcome events, expected at most 1"),
        ),
        Finding::new(Check::V6, "not in the read store").account(9),
    ];
    for f in &no {
        assert!(!allowed.allows(f, &ids), "{f}");
    }
}

#[test]
fn the_poisoned_product_differs_only_in_its_accrual() {
    let dir = std::env::temp_dir().join(format!("harness-poison-{}", Uuid::now_v7()));
    let path = write_poisoned_product(&dir).unwrap();
    let poisoned: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    let original: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(harness::stack::product_path()).unwrap())
            .unwrap();
    assert_eq!(poisoned["name"], original["name"]);
    assert_eq!(poisoned["positions"], original["positions"]);
    let accrual = |v: &serde_json::Value| -> String {
        v["scheduled_transactions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["transaction_type"] == "accrual")
            .unwrap()["amount_expression"]
            .as_str()
            .unwrap()
            .to_string()
    };
    assert!(accrual(&poisoned).contains("/ (account.balance >= 5000000000 ? 0 : 1)"));
    let mut same = poisoned.clone();
    same["scheduled_transactions"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|s| s["transaction_type"] == "accrual")
        .unwrap()["amount_expression"] = original["scheduled_transactions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["transaction_type"] == "accrual")
        .unwrap()["amount_expression"]
        .clone();
    assert_eq!(same, original);
    // the ledger loads it, under the same name and version, with another fingerprint
    let p = ledger::product::load(&path).unwrap();
    let o = ledger::product::load(&harness::stack::product_path()).unwrap();
    assert_ne!(
        ledger::product::fingerprint(&p).unwrap(),
        ledger::product::fingerprint(&o).unwrap()
    );
    let _ = std::fs::remove_dir_all(dir);
    let _ = faults::POISONED_FILE;
}
