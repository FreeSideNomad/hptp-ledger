//! A staircase on the local stack (plan 13, Task 5): `staircase.toml` at 300 accounts, a history
//! day of 5 commands each, then a stair of 50, 100 and 150 TPS, 20 s a step. The run passes, each
//! step carries its planned draws at about its offered rate, and the history's rows were read
//! before the stair. Run alone: several sessions share Docker.

use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use harness::drive::{Driver, Run, RunState};
use harness::generate::Generator;
use harness::measure::now_ms;
use harness::observe::Observer;
use harness::profile::{Load, Profile, StackKind};
use harness::stack::Stack;
use harness::stack::local::Local;
use harness::stair::StairPlan;
use harness_model::Model;

const PLAN: StairPlan = StairPlan {
    start: 50.0,
    step: 50.0,
    steps: 3,
    step_secs: 20,
    warmup_secs: 0,
    history_c: 256,
};

/// `staircase.toml` on the local stack, small: 1,000 + 2,000 + 3,000 = 6,000 stair draws.
fn profile() -> Profile {
    let mut p =
        Profile::load(Path::new(env!("CARGO_MANIFEST_DIR")).join("profiles/staircase.toml"))
            .unwrap();
    p.stack = StackKind::Local;
    p.accounts = 300;
    p.api_db_connections = 4;
    p.commands_per_day = 5;
    p.load = Load::Staircase(PLAN);
    p.check_staircase().unwrap();
    p
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_local_staircase_passes_and_measures_each_step() {
    let profile = profile();
    let stair_day = profile.stair_day().expect("a stair day");
    let generator = Generator::new(&profile);
    let draws: u64 = (0..profile.accounts)
        .map(|k| u64::from(generator.draws_on(k, stair_day)))
        .sum();
    assert_eq!(draws, 6_000);
    assert_eq!(PLAN.total(), 6_000);

    let started = Instant::now();
    let stack = Arc::new(Local::start(&profile).await);
    let observer = Arc::new(Observer::start(&stack.brokers()).await.unwrap());
    let driver = Driver::new(
        profile.clone(),
        stack.clone(),
        observer.clone(),
        Model::new(),
    );
    let control = Run::new();
    let outcome = driver.run(&control).await.unwrap();
    eprintln!(
        "staircase: {} sent, {} decided in {:?}",
        outcome.sent,
        outcome.decided,
        started.elapsed()
    );
    for f in &outcome.findings {
        eprintln!(
            "staircase finding ({}): {f}",
            if f.expected { "expected" } else { "UNEXPECTED" }
        );
    }
    assert!(
        outcome.unexpected().is_empty(),
        "{:#?}",
        outcome.unexpected()
    );
    assert_eq!(outcome.state, RunState::Passed);

    let m = control.measure();
    m.observed(observer.record().observed());
    let s = m.staircase(now_ms()).expect("the staircase");
    eprintln!("staircase: {}", serde_json::to_string_pretty(&s).unwrap());
    assert_eq!(s.steps.len(), 3);
    assert_eq!(s.assessed_steps, 3);
    for (i, step) in s.steps.iter().enumerate() {
        let offered = PLAN.rate(i as u32);
        assert_eq!(step.offered_per_s, offered);
        assert!(step.complete, "step {i}");
        assert_eq!(step.errors, 0, "step {i}");
        assert!(step.latency_ms.count > 0, "step {i}");
        // every slot of the step is a command due in it: decided but for the few 400s, 404s and
        // 409s the generator sends on purpose
        let planned = PLAN.step_draws(i as u32) as f64;
        let count = step.latency_ms.count as f64;
        assert!(
            (count - planned).abs() <= 0.01 * planned,
            "step {i}: {count} decided of {planned} planned"
        );
        let decided = step.decided_per_s_median.expect("a median");
        assert!(
            (decided - offered).abs() <= 0.2 * offered,
            "step {i}: {decided}/s decided at {offered}/s offered"
        );
    }
    let in_stair: u64 = s.steps.iter().map(|s| s.latency_ms.count).sum::<u64>() + s.tail.count;
    assert!(
        in_stair >= 5_900 && in_stair <= outcome.decided,
        "{in_stair}"
    );
    assert!(
        m.ledger_rows_start().is_some_and(|n| n > 0),
        "{:?}",
        m.ledger_rows_start()
    );
    eprintln!("staircase: whole test took {:?}", started.elapsed());
}
