//! The `batch` profile on the local stack, shortened: postings go in as files, the model
//! predicts each line in file order per account, and V3 checks every line's result. Run alone:
//! several sessions share Docker.
//!
//! The brief's `run_local` does not exist: the profile is run as `ci.rs` and `local.rs` run
//! theirs (a fresh local stack, the observer, the driver).
use std::sync::Arc;

use harness::drive::{Driver, Run, RunState};
use harness::generate::{Generator, Kind};
use harness::observe::Observer;
use harness::profile::{Intake, Profile, StackKind};
use harness::stack::Stack;
use harness::stack::local::Local;
use harness_model::Model;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_short_batch_run_passes_every_check() {
    let mut p = Profile::load(std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/profiles/batch.toml"
    )))
    .unwrap();
    assert_eq!(p.intake, Intake::Batch);
    p.stack = StackKind::Local;
    // enough postings that the rare kinds occur: duplicates, conflicts and unknown accounts
    // (each a 0.05%–0.5% draw) go through the later file and the not_found result
    p.accounts = 400;
    p.commands_per_day = 25;
    p.batch_lines = 3000;
    let generator = Generator::new(&p);
    let day = jiff::civil::date(2027, 1, 1);
    let kinds: Vec<Kind> = generator
        .accounts()
        .iter()
        .filter(|a| a.open_day <= day)
        .flat_map(|a| generator.day(a.number, day))
        .map(|c| c.kind)
        .collect();
    let count = |k: Kind| kinds.iter().filter(|x| **x == k).count();
    for k in [
        Kind::Duplicate,
        Kind::ConflictAfterOutcome,
        Kind::UnknownAccount,
        Kind::CertainOverdraft,
        Kind::OutOfWindow,
    ] {
        assert!(
            count(k) > 0,
            "no {k:?} on {day}: the test covers less than it says"
        );
    }
    // every generated command is a checked line but the malformed ones (not sent), plus each
    // duplicate's second copy
    let want = (kinds.len() - count(Kind::Malformed) + count(Kind::Duplicate)) as u64;
    // the local stack's service: few connections, no statement cache
    p.api_db_connections = 4;
    p.prepared_statements = false;
    p.postings_sample = 1.0;
    p.drain_timeout = std::time::Duration::from_secs(300);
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
    eprintln!(
        "answers {:?}, sent {}, decided {}, queue messages {}",
        outcome.answers, outcome.sent, outcome.decided, outcome.queued
    );
    let lines = outcome.answers.get("batch_lines").copied().unwrap_or(0);
    // at least: the opening deposits of the accounts opened that day are lines too
    assert!(
        lines >= want,
        "{lines} batch lines checked, {want} generated"
    );
    // the postings went through the batch queue: one message per partition with lines, in
    // every file (the 3,000-line limit splits the full-volume day into several)
    assert!(outcome.queued > 64, "{} queue messages", outcome.queued);
    // the online answers are the openings' only (201)
    assert!(
        outcome
            .answers
            .keys()
            .all(|k| k == "201" || k == "batch_lines"),
        "{:?}",
        outcome.answers
    );
}
