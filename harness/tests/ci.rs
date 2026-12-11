//! The `ci` profile on the local stack with every fault (plan 10, Task 7; spec, "Pass criteria"
//! 1 and 2). Run alone: several sessions share Docker.
//!
//! One `#[tokio::test]` with steps, as `local.rs`: a stack outlives no runtime, so no container
//! leaks. The run's own checks (V1–V9, liveness) decide it; the steps after it read what the run
//! recorded for each fault's expected trace, then restart the GL at once on the same stack.
//!
//! Written to the answer contract (sync-posting spec, "The load harness under the contract"):
//! every command is decided in its answer, and the failure cohort's F + 1 commands are answered
//! `503 account_under_repair`. It runs on each sync-posting candidate branch; on the base, whose
//! intake still answers a new command `202`, it is ignored.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use harness::drive::{Driver, Run, RunOutcome, RunState};
use harness::faults::{Failure, Schedule};
use harness::generate::Generator;
use harness::observe::{Observer, Seen};
use harness::profile::Profile;
use harness::stack::local::{GL_BUSY_LIMIT, Local};
use harness::stack::{GL_BUCKET, Stack};
use harness_model::{Expected, Model};
use jiff::ToSpan;
use jiff::civil::Date;
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjectPath;

/// The `ci` profile, on a pool of 4 (mechanism A decides each command on the api's pool, so
/// that `c = 32` is not served by a single connection).
fn profile() -> Profile {
    let mut p =
        Profile::load(Path::new(env!("CARGO_MANIFEST_DIR")).join("profiles/ci.toml")).unwrap();
    p.api_db_connections = 4;
    p
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_ci_profile_passes() {
    let profile = profile();
    let schedule = Schedule::from(&profile, &Generator::new(&profile)).unwrap();
    let started = Instant::now();
    let stack = Arc::new(Local::start(&profile).await);
    eprintln!("ci: stack started in {:?}", started.elapsed());
    let observer = Arc::new(Observer::start(&stack.brokers()).await.unwrap());
    let driver = Driver::new(
        profile.clone(),
        stack.clone(),
        observer.clone(),
        Model::new(),
    )
    .keep_events();
    let control = Run::new();
    let ran = Instant::now();
    let outcome = driver.run(&control).await.unwrap();
    eprintln!(
        "ci: {} commands sent, {} decided; run, drain and checks took {:?}",
        outcome.sent,
        outcome.decided,
        ran.elapsed()
    );
    eprintln!(
        "ci: {} commands sent more than once (the service kill's and Connect's)",
        outcome.resent.len()
    );
    for f in &outcome.faults {
        eprintln!("ci fault: {f}");
    }
    for f in &outcome.findings {
        eprintln!(
            "ci finding ({}): {f}",
            if f.expected { "expected" } else { "UNEXPECTED" }
        );
    }

    the_run_passes(&control, &outcome);
    the_run_is_measured(&control, &observer, &outcome);
    let f = schedule
        .failure()
        .expect("the ci profile's day-end failure");
    cohort_a_is_announced_twice_and_repaired_late(f, &outcome);
    cohort_b_is_never_announced(f, &outcome);
    one_repaired_command_is_resent_and_decided_one_abandoned_with_no_event(f, &outcome);
    the_audit_finds_exactly_one_rewrite(&schedule, &outcome);
    a_gl_restarted_at_once_starts(&profile, &stack, &observer, &outcome).await;
    eprintln!("ci: whole test took {:?}", started.elapsed());
}

/// Pass criteria 1 and 2: every finding is on the allowed list (V1–V9 and liveness), every day
/// passed its barrier, and the last day closed.
fn the_run_passes(control: &Run, outcome: &RunOutcome) {
    let unexpected = outcome.unexpected();
    assert!(unexpected.is_empty(), "{unexpected:#?}");
    assert_eq!(outcome.state, RunState::Passed);
    assert_eq!(control.state(), RunState::Passed);
    assert!(outcome.last_closed);
    // every fault was applied: the two restarts with a product, the kills, the rewrite
    assert_eq!(outcome.faults.len(), 2 + 6 + 1, "{:#?}", outcome.faults);
}

/// Task 8: the driver's measurements and the observer's counts make every figure: latencies,
/// the headline over the intake, a roll per transit and day, the ledger's rows.
fn the_run_is_measured(control: &Run, observer: &Observer, outcome: &RunOutcome) {
    let m = control.measure();
    m.observed(observer.record().observed());
    let f = m.figures();
    eprintln!(
        "ci: headline {:?}; answered {:?}; publish {:?}; longest stall {} s",
        f.headline, f.latency_ms.answered, f.latency_ms.publish, f.longest_stall_s
    );
    assert_eq!(
        f.latency_ms.answered.count, outcome.decided,
        "every decided answer"
    );
    assert_eq!(f.decided, outcome.decided);
    assert!(f.latency_ms.publish.count > 0);
    assert!(f.headline.published_per_s_median.is_some());
    assert!(f.headline.decided_per_s_median.is_some());
    assert!(f.headline.ordinary_roll_s.is_some());
    // a roll per transit and day after the first, and the final clock move
    let days = outcome.barriers.len(); // the run's days; the last move adds one, the first none
    assert_eq!(f.roll_s.len(), 2 * days, "{:?}", f.roll_s);
    assert_eq!(f.product_change_roll_s.len(), 2 * 2);
    assert!(f.by_outcome.deposited > 0 && f.by_outcome.rejected > 0);
    assert!(outcome.ledger_rows.is_some_and(|n| n > 0));
    let counts = control.finding_counts();
    assert_eq!(counts.unexpected, 0);
    assert_eq!(counts.expected as usize, outcome.findings.len());
}

/// The events observed for `account`, booked on `day`, that read as `Expected`.
fn events(outcome: &RunOutcome, day: Date, account: i64) -> Vec<Expected> {
    outcome
        .recorded
        .get(&day)
        .into_iter()
        .flatten()
        .filter(|s: &&Seen| s.account == account)
        .filter_map(|s| s.event.clone().ok())
        .collect()
}

/// Cohort A: `day_end_failed` at the midnights after F and F + 1, `since` F; after the fix its
/// F and F + 1 closed late, booked on F + 2.
fn cohort_a_is_announced_twice_and_repaired_late(f: &Failure, outcome: &RunOutcome) {
    for m in &f.cohort_a {
        let id = outcome.ids[&m.opening_txn];
        for (booked, day) in [(f.second(), f.day), (f.repair(), f.second())] {
            let failed: Vec<Expected> = events(outcome, booked, id)
                .into_iter()
                .filter(|e| matches!(e, Expected::DayEndFailed { .. }))
                .collect();
            assert_eq!(
                failed,
                vec![Expected::DayEndFailed { day, since: f.day }],
                "account {id} booked {booked}"
            );
        }
        let late: Vec<Date> = events(outcome, f.repair(), id)
            .into_iter()
            .filter_map(|e| match e {
                Expected::DayClosed {
                    day, late: true, ..
                } => Some(day),
                _ => None,
            })
            .collect();
        assert_eq!(late, vec![f.day, f.second()], "account {id}");
        // and nothing booked on F + 1 but its announcement
        assert_eq!(events(outcome, f.second(), id).len(), 1, "account {id}");
    }
}

/// Cohort B: flagged by its deposit on F + 2 and cleared by the operator's roll: never
/// announced, every day closed on its own day.
fn cohort_b_is_never_announced(f: &Failure, outcome: &RunOutcome) {
    for m in &f.cohort_b {
        let id = outcome.ids[&m.opening_txn];
        for (day, seen) in &outcome.recorded {
            for s in seen.iter().filter(|s| s.account == id) {
                match &s.event {
                    Ok(Expected::DayEndFailed { .. }) => {
                        panic!("cohort B's account {id} announced on {day}")
                    }
                    Ok(Expected::DayClosed { late, .. }) => assert!(!late, "{id} on {day}"),
                    _ => {}
                }
            }
        }
        let deposit = f.deposits[&m.number].txn_id;
        assert!(
            events(outcome, f.repair(), id)
                .iter()
                .any(|e| matches!(e, Expected::Posted { txn_id: Some(t), .. } if *t == deposit)),
            "cohort B's deposit booked on F + 2"
        );
    }
}

/// The failure cohort's two F + 1 commands, answered `503 account_under_repair` (V3 holds each
/// answer to the model): `retried`, resent on F + 2 after the repair, decided and booked there,
/// value-dated F + 1; `cancelled`, abandoned, with no event on any day.
fn one_repaired_command_is_resent_and_decided_one_abandoned_with_no_event(
    f: &Failure,
    outcome: &RunOutcome,
) {
    let retried = outcome.ids[&f.retried.member.opening_txn];
    let txn = f.retried.command.txn_id;
    let booked = events(outcome, f.repair(), retried);
    assert!(
        booked.iter().any(|e| matches!(
            e,
            Expected::Posted { txn_id: Some(t), value_date, adjustment: false, .. }
                if *t == txn && *value_date == f.second()
        )),
        "{booked:#?}"
    );
    let abandoned = f.cancelled.command.txn_id;
    let outcome_of = |e: &Expected, t: uuid::Uuid| match e {
        Expected::Posted { txn_id, .. } => *txn_id == Some(t),
        Expected::Rejected { txn_id, .. } => *txn_id == t,
        _ => false,
    };
    for (day, seen) in &outcome.recorded {
        assert!(
            !seen
                .iter()
                .filter_map(|s| s.event.as_ref().ok())
                .any(|e| outcome_of(e, abandoned)),
            "the abandoned command has an event on {day}"
        );
    }
    // the retried one has no outcome on F + 1, the day it was answered under repair
    assert!(
        !events(outcome, f.second(), retried)
            .iter()
            .any(|e| outcome_of(e, txn))
    );
}

/// The harness's archive audit finds the one rewrite, of account X, and nothing else.
fn the_audit_finds_exactly_one_rewrite(schedule: &Schedule, outcome: &RunOutcome) {
    let (_, x) = schedule.rewrite().expect("the ci profile's rewrite");
    let (id, version) = outcome.rewritten.expect("the rewrite was produced");
    assert_eq!(id, outcome.ids[&x.opening_txn]);
    let audit = &outcome
        .outputs
        .as_ref()
        .expect("the outputs read")
        .archive
        .audit;
    assert_eq!(audit.len(), 1, "{audit:#?}");
    assert!(matches!(
        &audit[0],
        archiver::audit::Finding::Rewritten { account_id, version: v, .. }
            if *account_id == id && *v == version
    ));
    // and it is the one expected finding of V5
    let v5: Vec<_> = outcome
        .findings
        .iter()
        .filter(|f| f.check == harness::verify::Check::V5)
        .collect();
    assert_eq!(v5.len(), 1, "{v5:#?}");
    assert!(v5[0].expected);
}

/// After the run, on the same stack: the clock moves a day on, and the GL is aborted as soon as
/// every account has closed the day (it is writing it) and started at once. It starts (its
/// start retries while the aborted session still holds the lock) and writes the day.
async fn a_gl_restarted_at_once_starts(
    profile: &Profile,
    stack: &Local,
    observer: &Observer,
    outcome: &RunOutcome,
) {
    let day = profile.last_day + 1.day();
    let admin = ledger::db::connect(&stack.admin_db_url()).await.unwrap();
    let noon = (day + 1.day())
        .at(12, 0, 0, 0)
        .in_tz("UTC")
        .unwrap()
        .timestamp();
    ledger::clock::set(&admin, noon).await.unwrap();
    let ids: Vec<i64> = outcome.ids.values().copied().collect();
    let start = Instant::now();
    while !observer.record().missing_closed(day, &ids).is_empty() {
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "the closes of {day}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let restarted = Instant::now();
    stack.faults().restart_consumer("gl").await.unwrap();
    let gl = stack.objects(GL_BUCKET);
    let transits: Vec<i32> = profile.transits.iter().map(|(t, _)| *t).collect();
    for t in transits {
        let path = ObjectPath::from(format!("gl/dt={day}/transit={t}/_manifest.json"));
        while gl.head(&path).await.is_err() {
            assert!(
                stack.consumer_failures().await.is_empty(),
                "{:?}",
                stack.consumer_failures().await
            );
            assert!(
                restarted.elapsed() < GL_BUSY_LIMIT * 2,
                "no manifest of transit {t} on {day} within {:?}",
                GL_BUSY_LIMIT * 2
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    eprintln!(
        "the GL restarted at once wrote {day} in {:?}",
        restarted.elapsed()
    );
    assert!(stack.consumer_failures().await.is_empty());
}
