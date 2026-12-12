//! A mixed staircase on the local stack (spec, "Mixed measurement"): `mixed.toml` at 300
//! accounts, a stair of 50, 100 and 150 TPS (20 s a step) on the online accounts while the batch
//! accounts' postings drain as files. The run passes, the stair counts online answers only, and
//! each drain is recorded. Run alone: several sessions share Docker.
use std::path::Path;
use std::sync::Arc;

use harness::drive::{Driver, Run, RunState};
use harness::generate::{Generator, Kind};
use harness::measure::now_ms;
use harness::observe::Observer;
use harness::profile::{Intake, Load, Profile, StackKind};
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

fn profile() -> Profile {
    let mut p =
        Profile::load(Path::new(env!("CARGO_MANIFEST_DIR")).join("profiles/mixed.toml")).unwrap();
    assert_eq!(p.intake, Intake::Mixed);
    p.stack = StackKind::Local;
    p.accounts = 300;
    p.api_db_connections = 4;
    p.prepared_statements = false;
    p.commands_per_day = 5;
    p.postings_sample = 1.0;
    p.drain_timeout = std::time::Duration::from_secs(300);
    p.load = Load::Staircase(PLAN);
    p.check_staircase().unwrap();
    p.check_batch().unwrap();
    p
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_local_mixed_staircase_passes_and_keeps_the_stair_online() {
    let p = profile();
    let stair_day = p.stair_day().expect("a stair day");
    let g = Generator::new(&p);
    let (online, batch): (Vec<u32>, Vec<u32>) = (0..p.accounts).partition(|a| g.is_online(*a));
    assert!(!online.is_empty() && !batch.is_empty());
    let stair: u64 = online
        .iter()
        .map(|a| u64::from(g.draws_on(*a, stair_day)))
        .sum();
    assert_eq!(stair, PLAN.total());
    let batch_draws: u64 = batch
        .iter()
        .map(|a| u64::from(g.draws_on(*a, stair_day)))
        .sum();
    assert_eq!(batch_draws, u64::from(g.stair_batch_accounts()) * 5);
    let want = batch
        .iter()
        .flat_map(|a| g.day(*a, stair_day))
        .filter(|c| !matches!(c.kind, Kind::Malformed | Kind::ConflictAfterOutcome))
        .count() as u64;

    let stack = Arc::new(Local::start(&p).await);
    let observer = Arc::new(Observer::start(&stack.brokers()).await.unwrap());
    let driver = Driver::new(p.clone(), stack.clone(), observer.clone(), Model::new());
    let control = Run::new();
    let outcome = driver.run(&control).await.unwrap();
    assert_eq!(
        outcome.state,
        RunState::Passed,
        "{:#?}",
        outcome.unexpected()
    );

    // every batch line was checked
    let lines = outcome.answers.get("batch_lines").copied().unwrap_or(0);
    assert!(
        lines >= want,
        "{lines} batch lines checked, {want} on the stair day"
    );
    // one record per drain; on a mixed run each says whether it outlasted the online sends
    let m = control.measure();
    let drains = m.drains();
    let stair_drains: Vec<_> = drains.iter().filter(|d| d.day == stair_day).collect();
    assert!(!stair_drains.is_empty(), "{drains:?}");
    assert!(stair_drains[0].lines >= want, "{drains:?}");
    assert!(stair_drains[0].lines_per_s.is_some(), "{drains:?}");
    assert!(
        drains.iter().all(|d| d.outlasted_online.is_some()),
        "{drains:?}"
    );
    // the stair counts online answers only: about its draws, never the batch's lines
    m.observed(observer.record().observed());
    let s = m.staircase(now_ms()).expect("the staircase");
    assert_eq!(s.assessed_steps, 3);
    let in_stair: u64 = s.steps.iter().map(|s| s.latency_ms.count).sum::<u64>() + s.tail.count;
    assert!((5_900..=PLAN.total()).contains(&in_stair), "{in_stair}");
}
