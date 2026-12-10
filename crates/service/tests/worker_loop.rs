//! The worker loop's outer stages, without a database: a fake `run_once` that sleeps for its
//! read, runs a fake handler through `Counted` (which sets the worker's cell), sleeps for its
//! ack and returns a set result. Each case records exactly the stages of its row in the
//! profiling plan's cell table, and they add up to the loop's wall time.
use ::metrics::set_default_local_recorder;
use ledger::commands::Outcome;
use reliable_command::worker::{Failure, Handler};
use serde_json::{Value, json};
use service::metrics;
use service::workers::{Counted, Outer, Run, RunOnce, run_loop};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio_postgres::Client;

struct Fake;

impl Handler for Fake {
    async fn handle(&self, _: &mut Client, _: &Value) -> Result<(), Failure> {
        unreachable!("Counted calls run")
    }
}

impl Run for Fake {
    async fn run(
        &self,
        _: &mut Client,
        _: &ledger::prepared::Prepared,
        _: &Value,
        _: jiff::Timestamp,
    ) -> (Result<(), Failure>, Option<Outcome>) {
        unreachable!("the fake run_once calls observe")
    }
}

const READ: Duration = Duration::from_millis(20);
const HANDLE: Duration = Duration::from_millis(30);
const ACK: Duration = Duration::from_millis(10);
const IDLE: Duration = Duration::from_millis(25);
const RESTART: Duration = Duration::from_millis(40);
/// How long before the read the command was accepted (its `accepted_at`).
const QUEUED: Duration = Duration::from_millis(500);

/// One `run_once`: sleep `READ`, then (when `handled`) a `HANDLE`-long handle through `Counted`
/// and an `ACK`-long ack, then return `result`. `stop_after` sends stop on return.
struct Step {
    handled: bool,
    result: Result<bool, String>,
    stop_after: bool,
}

struct FakeOnce {
    counted: Counted<Fake>,
    steps: std::vec::IntoIter<Step>,
    stop: watch::Sender<bool>,
}

impl RunOnce for FakeOnce {
    type Error = String;

    async fn run_once(&mut self) -> Result<bool, String> {
        let step = self.steps.next().expect("a step for each run_once");
        tokio::time::sleep(READ).await;
        if step.handled {
            let accepted = jiff::Timestamp::now().as_microsecond() - QUEUED.as_micros() as i64;
            let body = json!({ "accepted_at": accepted });
            let _ = self
                .counted
                .observe_from(&body, async {
                    tokio::time::sleep(HANDLE).await;
                    (Ok(()), None)
                })
                .await;
            tokio::time::sleep(ACK).await;
        }
        if step.stop_after {
            self.stop.send(true).unwrap();
        }
        step.result
    }
}

fn step(handled: bool, result: Result<bool, String>, stop_after: bool) -> Step {
    Step {
        handled,
        result,
        stop_after,
    }
}

/// `(count, sum)` per stage of worker 1's `hptp_worker_stage_seconds`.
fn stages(text: &str) -> BTreeMap<String, (f64, f64)> {
    let mut out: BTreeMap<String, (f64, f64)> = BTreeMap::new();
    for line in text.lines() {
        let (kind, rest) = if let Some(r) = line.strip_prefix("hptp_worker_stage_seconds_count{") {
            (0, r)
        } else if let Some(r) = line.strip_prefix("hptp_worker_stage_seconds_sum{") {
            (1, r)
        } else {
            continue;
        };
        assert!(rest.contains("worker=\"1\""), "{line}");
        let stage = rest
            .split("stage=\"")
            .nth(1)
            .unwrap()
            .split('"')
            .next()
            .unwrap()
            .to_string();
        let v: f64 = line.rsplit(' ').next().unwrap().parse().unwrap();
        let e = out.entry(stage).or_default();
        if kind == 0 {
            e.0 += v;
        } else {
            e.1 += v;
        }
    }
    out.retain(|_, (count, _)| *count > 0.0);
    out
}

/// Run `steps` through the loop, as `supervise` would: after an `Err`, wait `RESTART` (the
/// reconnect) and run the loop again with the same `Outer`. Returns the stages recorded and
/// the wall time from the first loop's start to the last loop's end.
async fn run(steps: Vec<Step>) -> (BTreeMap<String, (f64, f64)>, Duration) {
    let (recorder, handle) = metrics::recorder();
    let _guard = set_default_local_recorder(&recorder);
    let (stop, stopped) = watch::channel(false);
    let counted = Counted::new(Arc::new(Fake), 1);
    let mut outer = Outer::new(1, counted.cell());
    let mut once = FakeOnce {
        counted,
        steps: steps.into_iter(),
        stop,
    };
    let started = Instant::now();
    loop {
        match run_loop(&mut once, &mut outer, IDLE, stopped.clone()).await {
            Ok(()) => break,
            Err(_) => tokio::time::sleep(RESTART).await,
        }
    }
    let wall = started.elapsed();
    (stages(&handle.render()), wall)
}

fn names(s: &BTreeMap<String, (f64, f64)>) -> Vec<&str> {
    s.keys().map(String::as_str).collect()
}

/// The wall-time stages (all but `queue_wait`) add up to `wall`, to within 1 ms.
fn covers(s: &BTreeMap<String, (f64, f64)>, wall: Duration) {
    let total: f64 = s
        .iter()
        .filter(|(k, _)| *k != "queue_wait")
        .map(|(_, (_, sum))| sum)
        .sum();
    let diff = (total - wall.as_secs_f64()).abs();
    assert!(
        diff < 0.001,
        "stages {total} s against wall {wall:?}: {s:?}"
    );
}

fn about(s: &BTreeMap<String, (f64, f64)>, stage: &str, want: Duration) {
    let got = s[stage].1;
    let want = want.as_secs_f64();
    assert!(
        got >= want - 0.0005 && got < want + 0.015,
        "{stage}: {got} s, want about {want} s"
    );
}

#[tokio::test]
async fn ok_true_with_the_cell_set_records_read_handle_ack_and_queue_wait() {
    let (s, wall) = run(vec![step(true, Ok(true), true)]).await;
    assert_eq!(names(&s), ["ack", "handle", "queue_wait", "read"]);
    for (stage, (count, _)) in &s {
        assert_eq!(*count, 1.0, "{stage}");
    }
    about(&s, "read", READ);
    about(&s, "handle", HANDLE);
    about(&s, "ack", ACK);
    assert!(s["queue_wait"].1 >= QUEUED.as_secs_f64(), "{s:?}");
    covers(&s, wall);
}

#[tokio::test]
async fn ok_true_with_the_cell_empty_records_tsq_unread() {
    let (s, wall) = run(vec![step(false, Ok(true), true)]).await;
    assert_eq!(names(&s), ["tsq_unread"]);
    about(&s, "tsq_unread", READ);
    covers(&s, wall);
}

#[tokio::test]
async fn ok_false_records_read_empty_then_idle_for_the_sleep() {
    let (s, wall) = run(vec![
        step(false, Ok(false), false),
        step(false, Ok(false), true),
    ])
    .await;
    assert_eq!(names(&s), ["idle", "read_empty"]);
    assert_eq!(s["read_empty"].0, 2.0);
    // the first sleep runs its full length; the second ends at once on the stop
    assert!(s["idle"].1 >= IDLE.as_secs_f64(), "{s:?}");
    covers(&s, wall);
}

#[tokio::test]
async fn err_with_the_cell_empty_records_reconnect_to_the_next_run_once() {
    // after the reconnect, one empty read and a stop
    let (s, wall) = run(vec![
        step(false, Err("timeout".into()), false),
        step(false, Ok(false), true),
    ])
    .await;
    assert_eq!(names(&s), ["idle", "read_empty", "reconnect"]);
    assert_eq!(s["reconnect"].0, 1.0);
    about(&s, "reconnect", READ + RESTART);
    covers(&s, wall);
}

#[tokio::test]
async fn err_with_the_cell_set_records_read_handle_then_reconnect_from_the_handle_end() {
    // the ack failed after handle; then one empty read and a stop
    let (s, wall) = run(vec![
        step(true, Err("delete failed".into()), false),
        step(false, Ok(false), true),
    ])
    .await;
    assert_eq!(
        names(&s),
        ["handle", "idle", "read", "read_empty", "reconnect"]
    );
    about(&s, "read", READ);
    about(&s, "handle", HANDLE);
    // from the handle's end: the failed ack and the restart
    about(&s, "reconnect", ACK + RESTART);
    covers(&s, wall);
}
