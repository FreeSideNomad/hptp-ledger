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

mod support;

use harness::drive::{
    self, AnswerHook, DriveError, Driver, ModelOp, RunControl, RunOutcome, RunState,
};
use harness::generate::{AccountPlan, Generator};
use harness::observe::Observer;
use harness::profile::Profile;
use harness::stack::Stack;
use harness::stack::local::Local;
use harness::verify::{self, Check, Finding};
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

/// How long the driver resends in this test: the ghost's opening is never answered.
const RESEND_LIMIT: Duration = Duration::from_secs(3);

/// Discards the first `202` for `lost` (the request reached the server and was queued, and the
/// driver sees a transport error), and every `202` for `ghost`, whose opening the driver
/// therefore never sees answered.
struct Hook {
    lost: Uuid,
    ghost: Uuid,
    done: AtomicBool,
}

impl AnswerHook for Hook {
    fn discard(&self, txn_id: Uuid, status: u16) -> bool {
        status == 202
            && (txn_id == self.ghost
                || (txn_id == self.lost && !self.done.swap(true, Ordering::SeqCst)))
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

/// The ghost: the account opened after the first day, whose opening answers are all discarded.
/// The ledger opens it (every resend is the same, idempotent command), the driver never learns
/// it did, so the model never holds it.
struct Ghost<'a> {
    plan: &'a AccountPlan,
    id: i64,
}

impl Ghost<'_> {
    /// The findings the ghost must cause, and only these: its opening never answered, and its
    /// one outcome event; its commands not sent; the ledger's events for it, and the ledger's
    /// account, unknown to the model.
    fn caused(&self, f: &Finding) -> bool {
        let txn = self.plan.opening_txn.to_string();
        match f.check {
            Check::V3 => {
                f.detail.starts_with(&txn)
                    || f.detail
                        .contains(&format!("for account number {} not sent", self.plan.number))
            }
            Check::V2 => {
                f.account == Some(self.id)
                    && f.detail
                        .starts_with("events for an account the model never opened")
            }
            // the ledger holds it (V4); the consumers are held to the ledger's record of it
            Check::V4 => {
                f.account == Some(self.id)
                    && f.detail
                        .starts_with("the ledger holds an account the model never opened")
            }
            _ => false,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_local_stack_runs_a_short_profile() {
    let profile = Profile::parse(PROFILE).unwrap();
    let plans = Generator::new(&profile).accounts();
    let first = &plans[0];
    assert_eq!(first.open_day, profile.first_day);
    let lost = drive::opening_deposit_txn(first.opening_txn);
    // the ghost: a first-day account no directed case uses, so every directed case is compared
    let generator = Generator::new(&profile);
    let directed: Vec<u32> = profile
        .first_day
        .series(1.day())
        .take_while(|d| *d <= profile.last_day)
        .flat_map(|d| generator.directed(d))
        .map(|d| d.account)
        .collect();
    let ghost_plan = plans[1..]
        .iter()
        .find(|p| p.open_day == profile.first_day && !directed.contains(&p.number))
        .expect("a first-day account no directed case uses");
    // the account opened the day before the month-end (a directed case) is not the ghost
    let eve = plans
        .iter()
        .find(|p| p.open_day > profile.first_day)
        .expect("an account opened after the first day");
    assert_ne!(eve.number, ghost_plan.number);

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
    .with_hook(Arc::new(Hook {
        lost,
        ghost: ghost_plan.opening_txn,
        done: AtomicBool::new(false),
    }))
    .with_resend_limit(RESEND_LIMIT)
    .keep_events()
    .keep_log();
    let control = RunControl::new();
    let ran = Instant::now();
    let outcome = driver.run(&control).await.unwrap();
    eprintln!("run took {:?}", ran.elapsed());
    let ghost = Ghost {
        plan: ghost_plan,
        id: outcome.ids[&ghost_plan.opening_txn],
    };

    a_short_run_matches_the_model(&profile, &control, &outcome, lost);
    the_account_opened_before_the_month_end_is_compared(&outcome, eve);
    an_unanswered_opening_is_a_finding_and_the_run_goes_on(&profile, &outcome, &ghost);
    a_second_run_is_refused(&profile, &stack, &observer).await;
    a_wrong_expectation_is_found(&profile, &outcome, &ghost, first.opening_txn, lost);
    a_restarted_service_is_found_on_its_new_port(&profile, &stack, &observer, &driver, &outcome)
        .await;
    eprintln!("whole test took {:?}", started.elapsed());
}

/// V1–V3 find nothing but the ghost's findings; every day passed
/// its barrier; the last day closed; the command whose answer was lost was sent again, queued
/// twice and has one outcome event.
fn a_short_run_matches_the_model(
    profile: &Profile,
    control: &RunControl,
    outcome: &RunOutcome,
    lost: Uuid,
) {
    for f in &outcome.findings {
        eprintln!("finding: {f}");
    }
    // the ghost's findings make the run fail
    assert_eq!(outcome.state, RunState::Failed);
    assert_eq!(control.state(), RunState::Failed);
    let days: Vec<Date> = profile.first_day.series(1.day()).take(5).collect();
    assert_eq!(outcome.barriers, days);
    assert_eq!(*days.last().unwrap(), profile.last_day);
    assert!(outcome.last_closed);
    // every booking day of the run was compared
    assert!(days.iter().all(|d| outcome.recorded.contains_key(d)));
    eprintln!(
        "commands: {} sent, {} accepted, {} answers discarded",
        outcome.sent, outcome.accepted, outcome.discarded
    );

    let cmd = outcome
        .resent
        .iter()
        .find(|c| c.sent.txn_id == lost)
        .expect("the command whose answer is lost");
    assert_eq!(cmd.sent.status, Some(202));
    assert_eq!(cmd.attempts.len(), 2, "{:?}", cmd.attempts);
    assert!(cmd.attempts[0].discarded, "{:?}", cmd.attempts);
    assert!(!cmd.attempts[1].discarded);
    assert_eq!(cmd.observed, Some(1));
    // every 202 the server gave was a message queued, the discarded ones included
    assert_eq!(outcome.queued as u64, outcome.answered_202);
    assert_eq!(outcome.answered_202, outcome.accepted + outcome.discarded);
}

/// The directed case "an account opened the day before a month-end": V2 compared its events
/// (its opening on its day among them) and found nothing.
fn the_account_opened_before_the_month_end_is_compared(outcome: &RunOutcome, eve: &AccountPlan) {
    let id = outcome.ids[&eve.opening_txn];
    let opened = outcome.recorded[&eve.open_day].iter().any(|s| {
        s.account == id
            && matches!(
                &s.event,
                Ok(harness_model::Expected::AccountOpened { txn_id, .. }) if *txn_id == eve.opening_txn
            )
    });
    assert!(
        opened,
        "the eve account's opening was not among {}'s events",
        eve.open_day
    );
    let compared_days = outcome
        .recorded
        .iter()
        .filter(|(_, seen)| seen.iter().any(|s| s.account == id))
        .count();
    assert!(compared_days >= 2, "{compared_days}");
    assert!(
        outcome.findings.iter().all(|f| f.account != Some(id)),
        "{:?}",
        outcome.findings
    );
}

/// The ghost's opening, never answered within the resend limit, is a V3 finding; its commands
/// are not sent (a V3 finding each day), the ledger's events for it are V2 findings, and the run
/// goes on to its end. Nothing else is found.
fn an_unanswered_opening_is_a_finding_and_the_run_goes_on(
    profile: &Profile,
    outcome: &RunOutcome,
    ghost: &Ghost,
) {
    let opening = outcome
        .resent
        .iter()
        .find(|c| c.sent.txn_id == ghost.plan.opening_txn)
        .expect("the ghost's opening was sent more than once");
    assert_eq!(opening.sent.status, None);
    assert!(opening.attempts.iter().all(|a| a.discarded));
    assert_eq!(opening.observed, Some(1));
    let caused: Vec<&Finding> = outcome
        .findings
        .iter()
        .filter(|f| ghost.caused(f))
        .collect();
    let never = format!("{} was never answered", ghost.plan.opening_txn);
    assert!(caused.iter().any(|f| f.detail.contains(&never)));
    assert!(caused.iter().any(|f| f.detail.contains("not sent")));
    // the ledger's events for it, on every booking day from its opening to the last
    let v2_days: Vec<Date> = caused
        .iter()
        .filter(|f| f.check == Check::V2)
        .filter_map(|f| f.day)
        .collect();
    let want: Vec<Date> = ghost
        .plan
        .open_day
        .series(1.day())
        .take_while(|d| *d <= profile.last_day)
        .collect();
    assert_eq!(v2_days, want);
    // and reconciliation's read race, a platform bug left as it is (support::recon_read_race)
    let race = support::recon_read_race(&outcome.findings);
    let other: Vec<&Finding> = outcome
        .findings
        .iter()
        .filter(|f| !ghost.caused(f) && !support::is_in(&race, f))
        .collect();
    assert!(other.is_empty(), "{other:?}");
}

/// The stack has run: the driver refuses a second run on it, and the control ends `failed`.
async fn a_second_run_is_refused(profile: &Profile, stack: &Arc<Local>, observer: &Arc<Observer>) {
    let again = Driver::new(
        profile.clone(),
        stack.clone(),
        observer.clone(),
        Model::new(),
    );
    let control = RunControl::new();
    match again.run(&control).await {
        Err(DriveError::StackNotFresh(reasons)) => {
            assert!(reasons.iter().any(|r| r.contains("clock")), "{reasons:?}");
            assert!(
                reasons.iter().any(|r| r.contains("transits")),
                "{reasons:?}"
            );
        }
        other => panic!("a second run on the stack: {other:?}"),
    }
    assert_eq!(control.state(), RunState::Failed);
}

/// V2 again over the recorded events, against a model fed one deposit with another amount: it
/// names that account, from that deposit's day.
fn a_wrong_expectation_is_found(
    profile: &Profile,
    outcome: &RunOutcome,
    ghost: &Ghost,
    opening_txn: Uuid,
    deposit: Uuid,
) {
    let known = |f: &Finding| ghost.caused(f);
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
                .filter(|f| !known(f)),
        );
    }
    assert!(!findings.is_empty());
    for f in &findings {
        assert_eq!(f.check, Check::V2, "{f}");
        assert_eq!(f.account, Some(account), "{f}");
    }
    let first_day = findings.iter().filter_map(|f| f.day).min();
    assert_eq!(first_day, Some(profile.first_day));
    // the right model, replayed, finds nothing
    let right = drive::replay(&outcome.log);
    for (day, seen) in &outcome.recorded {
        let found: Vec<_> = verify::events(*day, &right, &outcome.ids, seen)
            .into_iter()
            .filter(|f| !known(f))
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

    let account = outcome.ids[&Generator::new(profile).accounts()[0].opening_txn];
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
