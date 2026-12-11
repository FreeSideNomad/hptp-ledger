//! Every consumer in the local stack, and V4–V9 (plan 10, Task 6). Run alone: several sessions
//! share Docker.
//!
//! One `#[tokio::test]` with steps, as `local.rs`: a stack outlives no runtime, so no container
//! leaks. The first stack runs Task 4's short profile (its lost answer and its ghost included)
//! with the read store, the GL, the archiver and reconciliation; the checks after it reuse what
//! the run read. The second stack runs the `ci` profile with its faults turned off.
//!
//! Written to the answer contract (sync-posting spec, "The load harness under the contract"):
//! every command is decided in its answer. It runs on the sync-posting candidate branches; on
//! the base, whose intake still answers a new command `202`, it is ignored.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use harness::drive::{self, AnswerHook, Driver, Run, RunOutcome, RunState};
use harness::generate::Generator;
use harness::observe::Observer;
use harness::outputs::Outputs;
use harness::profile::{FaultSet, Profile};
use harness::stack::Stack;
use harness::stack::local::Local;
use harness::verify::{self, Allowed, Check, Finding, Scope, Truth};
use harness_model::Model;
use jiff::ToSpan;
use jiff::civil::Date;
use rust_decimal::Decimal;
use uuid::Uuid;

/// Task 4's profile: 2 transits, 20 accounts, 3 commands a day, 5 days across the end of
/// January.
const PROFILE: &str = r#"
name = "consumers-test"
stack = "local"
seed = 20270129
accounts = 20
commands_per_day = 3
first_day = "2027-01-29"
last_day = "2027-02-02"
faults = "none"
drain_timeout_secs = 120

[[transits]]
id = 1
zone = "America/Toronto"

[[transits]]
id = 2
zone = "Asia/Tokyo"

[load]
kind = "closed"
c = 8
"#;

/// How long the driver resends in this test: the ghost's opening is never answered.
const RESEND_LIMIT: Duration = Duration::from_secs(3);

/// As in `local.rs`: the first decided answer of `lost` is discarded, and every one of `ghost`.
struct Hook {
    lost: Uuid,
    ghost: Uuid,
    done: AtomicBool,
}

impl AnswerHook for Hook {
    fn discard(&self, txn_id: Uuid, status: u16) -> bool {
        verify::decided(status)
            && (txn_id == self.ghost
                || (txn_id == self.lost && !self.done.swap(true, Ordering::SeqCst)))
    }
}

/// The ghost: a first-day account whose opening answers are all discarded. The ledger and every
/// consumer hold it; the driver, settling its opening by its `account_opened`, feeds the model
/// from it, so its one finding is V3's `unresolved`.
struct Ghost {
    id: i64,
    allowed: Allowed,
    ids: BTreeMap<Uuid, i64>,
}

impl Ghost {
    /// The findings the ghost must cause, and only these: what the driver's allowed list for an
    /// unanswered opening marks expected ([`Allowed::unanswered_opening`]).
    fn caused(&self, f: &Finding) -> bool {
        self.allowed.allows(f, &self.ids)
    }
}

fn days(profile: &Profile) -> Vec<Date> {
    profile
        .first_day
        .series(1.day())
        .take_while(|d| *d <= profile.last_day)
        .collect()
}

fn transits(profile: &Profile) -> Vec<i32> {
    profile.transits.iter().map(|(t, _)| *t).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_consumer_in_the_local_stack() {
    let started = Instant::now();
    {
        let profile = Profile::parse(PROFILE).unwrap();
        let generator = Generator::new(&profile);
        let plans = generator.accounts();
        let first = &plans[0];
        let lost = drive::opening_deposit_txn(first.opening_txn);
        let directed: Vec<u32> = days(&profile)
            .into_iter()
            .flat_map(|d| generator.directed(d))
            .map(|d| d.account)
            .collect();
        let ghost_plan = plans[1..]
            .iter()
            .find(|p| p.open_day == profile.first_day && !directed.contains(&p.number))
            .expect("a first-day account no directed case uses");

        let stack = Arc::new(Local::start(&profile).await);
        eprintln!("stack started in {:?}", started.elapsed());
        let observer = Arc::new(Observer::start(&stack.brokers()).await.unwrap());
        let driver = Driver::new(
            profile.clone(),
            stack.clone(),
            observer.clone(),
            Model::new(),
        )
        .with_hook(Arc::new(Hook {
            lost,
            ghost: ghost_plan.opening_txn,
            done: AtomicBool::new(false),
        }))
        .allow(Allowed::unanswered_opening(
            ghost_plan.number,
            ghost_plan.opening_txn,
        ))
        .with_resend_limit(RESEND_LIMIT)
        .keep_events();
        let control = Run::new();
        let ran = Instant::now();
        let outcome = driver.run(&control).await.unwrap();
        eprintln!("run, drain and checks took {:?}", ran.elapsed());
        let ghost = Ghost {
            id: outcome.ids[&ghost_plan.opening_txn],
            allowed: Allowed::unanswered_opening(ghost_plan.number, ghost_plan.opening_txn),
            ids: outcome.ids.clone(),
        };

        a_short_run_is_consistent_everywhere(&profile, &outcome, &ghost);
        each_check_finds_its_fault(&profile, &outcome, &driver.model(), &ghost);
    }
    eprintln!("the short run's steps took {:?}", started.elapsed());
    the_ci_profile_passes_without_faults().await;
    eprintln!("whole test took {:?}", started.elapsed());
}

/// After the drain V1–V9 find nothing but the ghost's one `unresolved`; every (transit, day) of
/// the run has its GL manifest, its `day-end.json` and both check objects.
fn a_short_run_is_consistent_everywhere(profile: &Profile, outcome: &RunOutcome, ghost: &Ghost) {
    for f in &outcome.findings {
        eprintln!("finding: {f}");
    }
    let other: Vec<&Finding> = outcome
        .findings
        .iter()
        .filter(|f| !ghost.caused(f))
        .collect();
    assert!(other.is_empty(), "{other:#?}");
    let caused: Vec<&Finding> = outcome
        .findings
        .iter()
        .filter(|f| ghost.caused(f))
        .collect();
    assert_eq!(caused.len(), 1, "{caused:#?}");
    assert_eq!(caused[0].check, Check::V3);
    assert!(
        caused[0].detail.starts_with(verify::UNRESOLVED),
        "{caused:#?}"
    );
    // the ghost's finding on the allowed list, so the run passes
    assert!(
        outcome
            .findings
            .iter()
            .all(|f| f.expected == ghost.caused(f))
    );
    assert_eq!(
        outcome.state,
        RunState::Passed,
        "the ghost's finding is expected"
    );
    assert!(outcome.last_closed);

    let out = outcome.outputs.as_ref().expect("the outputs read");
    for t in transits(profile) {
        for d in days(profile) {
            assert!(
                matches!(out.gl.days.get(&(t, d)), Some(Some(_))),
                "the GL manifest of transit {t} on {d}"
            );
            let r = out.recon.days.get(&(t, d)).expect("read");
            assert!(r.report.is_some(), "day-end.json of transit {t} on {d}");
            assert!(
                r.readstore.is_some(),
                "checks-readstore.json of transit {t} on {d}"
            );
            assert!(r.gl.is_some(), "checks-gl.json of transit {t} on {d}");
        }
    }
    // the ghost is held everywhere, and V6 to V9 compare it with the ledger's record
    assert!(out.readstore.accounts.contains_key(&ghost.id));
    assert!(matches!(out.ledger.accounts.get(&ghost.id), Some(Some(_))));
    assert!(!out.archive.events.is_empty());
}

fn scope<'a>(profile: &Profile, outcome: &'a RunOutcome, model: &'a Model) -> Scope<'a> {
    Scope {
        model,
        ids: &outcome.ids,
        transits: transits(profile),
        first: profile.first_day,
        last: profile.last_day,
        sample: harness::verify::Sample::of(profile),
        touched: BTreeSet::new(),
    }
}

/// Exactly one finding, of `check`, once the ghost's are left out.
fn one(check: Check, found: Vec<Finding>, ghost: &Ghost) {
    let found: Vec<Finding> = found.into_iter().filter(|f| !ghost.caused(f)).collect();
    assert_eq!(found.len(), 1, "{check:?}: {found:#?}");
    assert_eq!(found[0].check, check, "{found:#?}");
}

/// In-memory corruptions of what the run read, one per check: each gives one finding naming
/// its check, and what was read gives none.
fn each_check_finds_its_fault(
    profile: &Profile,
    outcome: &RunOutcome,
    model: &Model,
    ghost: &Ghost,
) {
    let scope = scope(profile, outcome, model);
    let read = outcome.outputs.as_ref().expect("the outputs read");
    let all = verify::outputs(&scope, read);
    let clean: Vec<&Finding> = all.iter().filter(|f| !ghost.caused(f)).collect();
    assert!(clean.is_empty(), "{clean:#?}");
    let (t, d) = (transits(profile)[0], profile.first_day + 1.day());

    // V3: an outcome missing
    let lost = outcome
        .resent
        .iter()
        .find(|c| c.sent.reply.as_ref().is_some_and(|r| r.status == 200) && c.observed == Some(1))
        .expect("the decided command whose first answer was lost");
    one(
        Check::V3,
        verify::outcomes(std::slice::from_ref(&lost.sent), &HashMap::new()),
        ghost,
    );

    // V4: a ledger position off by 0.01
    let mut out: Outputs = read.clone();
    let known = outcome.ids[&Generator::new(profile).accounts()[0].opening_txn];
    let snapshot = out
        .ledger
        .accounts
        .get_mut(&known)
        .and_then(Option::as_mut)
        .expect("the account in the ledger");
    snapshot.positions[0].1 += Decimal::new(1, 2);
    one(Check::V4, verify::ledger(&scope, &out), ghost);

    // V5: an archived event missing
    let mut out = read.clone();
    let any = *out.archive.events.iter().next().expect("an archived event");
    out.archive.events.remove(&any);
    one(Check::V5, verify::archive(&out), ghost);

    // V6: a posting missing from the read store's totals
    let mut out = read.clone();
    let truth = Truth::new(&scope, &out.ledger);
    let posting = out
        .readstore
        .postings
        .values()
        .flatten()
        .find(|p| (p.transit_id, p.booking_date) == (t, d))
        .cloned()
        .expect("a stored posting of the day");
    let total = out
        .readstore
        .totals
        .get_mut(&(t, d))
        .and_then(|m| m.get_mut(&(posting.posting_type.clone(), posting.adjustment)))
        .expect("its total");
    eprintln!("V6: {posting:?} taken out of {total:?}");
    total.0 -= 1;
    total.1 -= posting.amount;
    one(
        Check::V6,
        verify::read_store(&truth, &out.readstore, &out.ledger),
        ghost,
    );

    // V7: a GL total off by 0.01, and a missing manifest
    let mut out = read.clone();
    let day = out
        .gl
        .days
        .get_mut(&(t, d))
        .and_then(Option::as_mut)
        .expect("the GL's day");
    let total = day.totals.values_mut().next().expect("a GL total");
    total.1 += Decimal::new(1, 2);
    one(Check::V7, verify::gl(&truth, &out.gl), ghost);
    let mut out = read.clone();
    out.gl.days.insert((t, d), None);
    one(Check::V7, verify::gl(&truth, &out.gl), ghost);

    // V8: a day-end.json total off by 0.01
    let mut out = read.clone();
    let report = out
        .recon
        .days
        .get_mut(&(t, d))
        .and_then(|r| r.report.as_mut())
        .expect("the day's report");
    report.totals[0].amount += Decimal::new(1, 2);
    one(Check::V8, verify::report(&truth, &out.recon), ghost);

    // V9: a read-store position finding, naming its account
    let mut out = read.clone();
    let check = out
        .recon
        .days
        .get_mut(&(t, d))
        .and_then(|r| r.readstore.as_mut())
        .expect("the day's read-store check");
    check.positions.push(recon::objects::PositionFinding {
        account_id: known,
        as_of: d,
        position: "balance".into(),
        ledger: Some(Decimal::TWO),
        store: Some(Decimal::ONE),
    });
    let found = verify::checks(&truth, &out.recon);
    one(Check::V9, found.clone(), ghost);
    assert_eq!(found[0].account, Some(known));

    // V9: an account in not_comparable that no fault touched; none once it is touched
    let mut out = read.clone();
    out.recon
        .days
        .get_mut(&(t, d))
        .and_then(|r| r.readstore.as_mut())
        .expect("the day's read-store check")
        .not_comparable
        .push(known);
    one(Check::V9, verify::checks(&truth, &out.recon), ghost);
    let mut touched = truth.clone();
    touched.touched.insert(known);
    let found: Vec<Finding> = verify::checks(&touched, &out.recon)
        .into_iter()
        .filter(|f| !ghost.caused(f))
        .collect();
    assert!(found.is_empty(), "{found:#?}");

    // V9: a GL check whose rules differ
    let mut out = read.clone();
    out.recon
        .days
        .get_mut(&(t, d))
        .and_then(|r| r.gl.as_mut())
        .expect("the day's GL check")
        .rules_mismatch = true;
    one(Check::V9, verify::checks(&truth, &out.recon), ghost);
}

/// The `ci` profile with its faults turned off passes: V1–V9 find nothing.
async fn the_ci_profile_passes_without_faults() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("profiles/ci.toml");
    let mut profile = Profile::load(&path).unwrap();
    profile.faults = FaultSet::none();
    let started = Instant::now();
    let stack = Arc::new(Local::start(&profile).await);
    eprintln!("ci: stack started in {:?}", started.elapsed());
    let observer = Arc::new(Observer::start(&stack.brokers()).await.unwrap());
    let driver = Driver::new(profile.clone(), stack.clone(), observer, Model::new());
    let control = Run::new();
    let ran = Instant::now();
    let outcome = driver.run(&control).await.unwrap();
    eprintln!(
        "ci: {} commands sent, {} decided; run, drain and checks took {:?}",
        outcome.sent,
        outcome.decided,
        ran.elapsed()
    );
    for f in &outcome.findings {
        eprintln!("ci finding: {f}");
    }
    assert!(outcome.findings.is_empty(), "{:#?}", outcome.findings);
    assert_eq!(outcome.state, RunState::Passed);
    assert_eq!(control.state(), RunState::Passed);
}

/// The `ci` step alone, with the platform's warnings printed: for diagnosing it
/// (`cargo test -p harness --test consumers -- --ignored --nocapture ci_only_diagnostic`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a diagnostic, run by hand"]
async fn ci_only_diagnostic() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .try_init();
    the_ci_profile_passes_without_faults().await;
}
