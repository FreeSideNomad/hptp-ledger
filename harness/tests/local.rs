//! The local stack, the observer and the driver, with no consumers and no faults (plan 10,
//! Task 4). Run alone: several sessions share Docker.
//!
//! One stack, one run: the simulated clock never moves back and transits are created once, so a
//! stack serves one run only (Global Constraints). The checks after the run reuse its recorded
//! events and its model log; none starts a second run. They are steps of one test because a
//! stack shared between `#[tokio::test]`s would outlive their runtimes and leak its containers.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use harness::drive::{
    self, AnswerHook, DriveError, Driver, ModelOp, RunControl, RunOutcome, RunState,
};
use harness::generate::Generator;
use harness::observe::Observer;
use harness::profile::Profile;
use harness::stack::Stack;
use harness::stack::local::Local;
use harness::verify;
use harness_model::{Kind, Model};
use jiff::ToSpan;
use jiff::civil::Date;
use rust_decimal::Decimal;
use serde_json::json;
use uuid::Uuid;

/// 2 transits, 20 accounts, 3 commands a day, 5 days across the end of January.
const PROFILE: &str = r#"
name = "local-test"
stack = "local"
seed = 20270129
accounts = 20
commands_per_day = 3
first_day = "2027-01-29"
last_day = "2027-02-02"
faults = "none"
drain_timeout_secs = 60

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

/// Discards the first `202` for one `txn_id`: the request reached the server and was queued,
/// and the driver sees a transport error.
struct LoseOnce {
    txn_id: Uuid,
    done: AtomicBool,
}

impl AnswerHook for LoseOnce {
    fn discard(&self, txn_id: Uuid, status: u16) -> bool {
        txn_id == self.txn_id && status == 202 && !self.done.swap(true, Ordering::SeqCst)
    }
}

async fn eventually(what: &str, mut check: impl FnMut() -> bool) {
    let start = Instant::now();
    while !check() {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "not within 60 s: {what}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_local_stack_runs_a_short_profile() {
    let profile = Profile::parse(PROFILE).unwrap();
    let plans = Generator::new(&profile).accounts();
    let first = &plans[0];
    assert_eq!(first.open_day, profile.first_day);
    let lost = drive::opening_deposit_txn(first.opening_txn);

    let started = Instant::now();
    let stack = Arc::new(Local::start(&profile).await);
    eprintln!("stack started in {:?}", started.elapsed());
    let observer = Arc::new(Observer::start(&stack.brokers()).await.unwrap());
    let driver = Driver::new(
        profile.clone(),
        stack.clone(),
        observer.clone(),
        Model::new(),
    )
    .with_hook(Arc::new(LoseOnce {
        txn_id: lost,
        done: AtomicBool::new(false),
    }))
    .keep_events();
    let control = RunControl::new();
    let ran = Instant::now();
    let outcome = driver.run(&control).await.unwrap();
    eprintln!("run took {:?}", ran.elapsed());

    a_short_run_matches_the_model(&profile, &observer, &control, &outcome, lost);
    a_second_run_is_refused(&profile, &stack, &observer).await;
    a_wrong_expectation_is_found(&profile, &outcome, first.opening_txn, lost);
    a_restarted_service_is_found_on_its_new_port(&profile, &stack, &observer, &driver, &outcome)
        .await;
    eprintln!("whole test took {:?}", started.elapsed());
}

/// V1–V3 find nothing; every day passed its barrier; the last day closed; the command whose
/// answer was lost was sent again, queued twice and has one outcome event.
fn a_short_run_matches_the_model(
    profile: &Profile,
    observer: &Observer,
    control: &RunControl,
    outcome: &RunOutcome,
    lost: Uuid,
) {
    let (known, other): (Vec<_>, Vec<_>) =
        outcome.findings.iter().partition(|f| zero_tax_published(f));
    for f in &other {
        eprintln!("finding: {f}");
    }
    for f in &known {
        eprintln!("known platform bug (a zero tax_withheld published): {f}");
        let day = f.day.unwrap();
        for s in outcome.recorded[&day]
            .iter()
            .filter(|s| Some(s.account) == f.account)
        {
            eprintln!("  observed on {day}: v{} {:?}", s.version, s.event);
        }
    }
    assert!(other.is_empty(), "{} findings", other.len());
    let want = if known.is_empty() {
        RunState::Passed
    } else {
        RunState::Failed
    };
    assert_eq!(outcome.state, want);
    assert_eq!(control.state(), want);
    let days: Vec<Date> = profile.first_day.series(1.day()).take(5).collect();
    assert_eq!(outcome.barriers, days);
    assert_eq!(*days.last().unwrap(), profile.last_day);
    assert!(outcome.last_closed);
    // every booking day of the run was compared
    assert!(days.iter().all(|d| outcome.recorded.contains_key(d)));

    let count = |status: u16, outcome_of_its_own: bool| {
        outcome
            .commands
            .iter()
            .filter(|c| c.sent.expected_status == status && c.sent.outcome == outcome_of_its_own)
            .count()
    };
    eprintln!(
        "commands: {} sent; {} with an outcome, {} duplicate copies, {} malformed, {} unknown \
         accounts, {} conflicts",
        outcome.commands.len(),
        count(202, true),
        count(202, false),
        count(400, false),
        count(404, false),
        count(409, false)
    );

    let cmd = outcome
        .commands
        .iter()
        .find(|c| c.sent.txn_id == lost)
        .expect("the command whose answer is lost");
    assert_eq!(cmd.sent.status, Some(202));
    assert!(cmd.attempts.len() >= 2, "{:?}", cmd.attempts);
    assert!(cmd.attempts[0].discarded, "{:?}", cmd.attempts);
    assert!(!cmd.attempts.last().unwrap().discarded);
    assert_eq!(observer.outcome_count(lost), 1);
    // every 202 the server gave was a message queued, the discarded one included
    let resent = outcome
        .commands
        .iter()
        .map(|c| c.attempts.iter().filter(|a| a.discarded).count())
        .sum::<usize>();
    assert_eq!(resent, 1);
    assert_eq!(outcome.queued as u64, outcome.answered_202);
    let first_answers = outcome
        .commands
        .iter()
        .filter(|c| c.sent.status == Some(202))
        .count() as u64;
    assert_eq!(outcome.answered_202, first_answers + 1);
}

/// A platform bug V2 found (plan 10, Task 4 report): the ledger publishes the `tax_withheld` of a
/// capitalisation of 0.01 or 0.02, whose 20% rounds to 0.00. deposit-product.md, "Zero amounts":
/// "the platform stores no zero-amount posting, so it produces no ledger entry and no event". The
/// platform is not changed here; the finding is named so that any other fails the test.
fn zero_tax_published(f: &verify::Finding) -> bool {
    f.check == verify::Check::V2
        && f.detail.starts_with("missing: []; unexpected: [")
        && f.detail.matches("Posted {").count() == 1
        && f.detail.contains("event: TaxWithheld")
        && f.detail.contains("amount: 0.00,")
        && f.detail.contains("adjustment: false")
}

/// The stack has run: the driver refuses a second run on it.
async fn a_second_run_is_refused(profile: &Profile, stack: &Arc<Local>, observer: &Arc<Observer>) {
    let again = Driver::new(
        profile.clone(),
        stack.clone(),
        observer.clone(),
        Model::new(),
    );
    match again.run(&RunControl::new()).await {
        Err(DriveError::StackNotFresh(reasons)) => {
            assert!(reasons.iter().any(|r| r.contains("clock")), "{reasons:?}");
            assert!(
                reasons.iter().any(|r| r.contains("transits")),
                "{reasons:?}"
            );
        }
        other => panic!("a second run on the stack: {other:?}"),
    }
}

/// V2 again over the recorded events, against a model fed one deposit with another amount: it
/// names that account, from that deposit's day.
fn a_wrong_expectation_is_found(
    profile: &Profile,
    outcome: &RunOutcome,
    opening_txn: Uuid,
    deposit: Uuid,
) {
    let mut log = outcome.log.clone();
    let mut altered = false;
    for op in &mut log {
        if let ModelOp::Post { cmd, .. } = op {
            if cmd.txn_id == deposit {
                assert_eq!(cmd.kind, Kind::Deposit);
                cmd.amount += Decimal::ONE;
                altered = true;
            }
        }
    }
    assert!(altered);
    let wrong = drive::replay(&log);
    let account = outcome.ids[&opening_txn];
    let mut findings = Vec::new();
    for (day, seen) in &outcome.recorded {
        findings.extend(
            verify::events(*day, &wrong, &outcome.ids, seen)
                .into_iter()
                .filter(|f| !zero_tax_published(f)),
        );
    }
    assert!(!findings.is_empty());
    for f in &findings {
        assert_eq!(f.check, verify::Check::V2, "{f}");
        assert_eq!(f.account, Some(account), "{f}");
    }
    let first_day = findings.iter().filter_map(|f| f.day).min();
    assert_eq!(first_day, Some(profile.first_day));
    // the right model, replayed, finds nothing
    let right = drive::replay(&outcome.log);
    for (day, seen) in &outcome.recorded {
        let found: Vec<_> = verify::events(*day, &right, &outcome.ids, seen)
            .into_iter()
            .filter(|f| !zero_tax_published(f))
            .collect();
        assert!(found.is_empty(), "{found:?}");
    }
}

/// The service task is aborted and started again on new ports; the driver's next request
/// reaches it.
async fn a_restarted_service_is_found_on_its_new_port(
    profile: &Profile,
    stack: &Arc<Local>,
    observer: &Observer,
    driver: &Driver,
    outcome: &RunOutcome,
) {
    let before = stack.intake_url();
    stack.faults().restart_ledger(None, false).await.unwrap();
    let after = stack.intake_url();
    assert_ne!(before, after);

    let account = *outcome.ids.values().next().unwrap();
    let txn = Uuid::now_v7();
    let today = profile.last_day + 1.day();
    let body = json!({ "txn_id": txn, "amount": "1.00", "value_date": today.to_string() });
    let (status, attempts) = driver
        .send(&format!("/accounts/{account}/deposits"), &body, txn)
        .await;
    assert_eq!(status, Some(202), "{attempts:?}");
    eventually("the deposit after the restart", || {
        observer.outcome_count(txn) == 1
    })
    .await;
}
