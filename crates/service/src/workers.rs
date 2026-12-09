//! Intake workers, each restarted on a fresh connection when its connection fails.
use crate::metrics as names;
use crate::{db, shutdown};
use intake::handler::LedgerHandler;
use ledger::commands::Outcome;
use metrics::{Counter, Histogram};
use reliable_command::worker::{self, Config, Failure, Handler};
use serde_json::Value;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio_postgres::{Client, Transaction};

/// The pause before a failed worker reconnects.
pub const RESTART_AFTER: Duration = Duration::from_secs(1);

/// One count in `live` while it lives: released however the worker's run ends.
struct Holding(Arc<AtomicUsize>);

impl Holding {
    fn new(live: &Arc<AtomicUsize>) -> Holding {
        live.fetch_add(1, Ordering::SeqCst);
        Holding(live.clone())
    }
}

impl Drop for Holding {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A handler that can say more than `Ok`: the posting's outcome, so a rejection is told from an
/// acceptance.
pub trait Run: Handler {
    fn run(
        &self,
        c: &mut Client,
        body: &Value,
    ) -> impl Future<Output = (Result<(), Failure>, Option<Outcome>)> + Send;
}

impl Run for LedgerHandler {
    async fn run(&self, c: &mut Client, body: &Value) -> (Result<(), Failure>, Option<Outcome>) {
        self.handle_detailed(c, body).await
    }
}

/// One worker's handler: times each `handle()` and counts it under the worker's number, as
/// `hptp_worker_commands_total{worker,outcome}`, `hptp_worker_handle_seconds{worker}`; the histogram's `_sum` is the worker's busy seconds. The inner handler is shared by all workers.
pub struct Counted<H> {
    inner: Arc<H>,
    ok: Counter,
    rejected: Counter,
    transient: Counter,
    permanent: Counter,
    handle_seconds: Histogram,
}

impl<H: Run> Counted<H> {
    /// For worker `n` (1 for the first). Records to the recorder installed now; every outcome's
    /// series starts at 0.
    pub fn new(inner: Arc<H>, n: usize) -> Self {
        let worker = n.to_string();
        let counter = |outcome: &'static str| metrics::counter!(names::WORKER_COMMANDS, "worker" => worker.clone(), "outcome" => outcome);
        let c = Counted {
            inner,
            ok: counter("ok"),
            rejected: counter("rejected"),
            transient: counter("transient"),
            permanent: counter("permanent"),
            handle_seconds: metrics::histogram!(names::WORKER_HANDLE_SECONDS, "worker" => worker),
        };
        for counter in [&c.ok, &c.rejected, &c.transient, &c.permanent] {
            counter.absolute(0);
        }
        c
    }

    /// Count one `handle()` that took `elapsed` and ended in `result`; `outcome` is the posting's,
    /// when it got that far: a business rejection is `rejected`, any other `Ok` is `ok`.
    pub fn record(
        &self,
        elapsed: Duration,
        result: &Result<(), Failure>,
        outcome: &Option<Outcome>,
    ) {
        match (result, outcome) {
            (Ok(()), Some(Outcome::Rejected { .. })) => self.rejected.increment(1),
            (Ok(()), _) => self.ok.increment(1),
            (Err(Failure::Transient(_)), _) => self.transient.increment(1),
            (Err(Failure::Permanent(_)), _) => self.permanent.increment(1),
        }
        self.handle_seconds.record(elapsed.as_secs_f64());
    }
}

impl<H: Run> Counted<H> {
    /// Await `run`, a handler's result, timing and counting it; return the result.
    pub async fn observe(
        &self,
        run: impl Future<Output = (Result<(), Failure>, Option<Outcome>)>,
    ) -> Result<(), Failure> {
        let started = Instant::now();
        let (result, outcome) = run.await;
        self.record(started.elapsed(), &result, &outcome);
        result
    }
}

impl<H: Run> Handler for Counted<H> {
    async fn handle(&self, c: &mut Client, body: &Value) -> Result<(), Failure> {
        self.observe(self.inner.run(c, body)).await
    }

    async fn cancelled(&self, tx: &Transaction<'_>, body: &Value) -> Result<(), String> {
        self.inner.cancelled(tx, body).await
    }
}

/// Run one worker until `stop` turns true or its sender is dropped: after the command in hand,
/// or at once while connecting. `worker::run` returns on a database error; then this
/// reconnects and runs it again. `live` counts this worker while it holds a connection and
/// runs on it.
pub async fn supervise<H: Handler + Send + Sync + 'static>(
    url: String,
    handler: Arc<H>,
    cfg: Config,
    stop: watch::Receiver<bool>,
    live: Arc<AtomicUsize>,
) {
    let queue = intake::db::queue();
    while !*stop.borrow() {
        let connected = tokio::select! {
            c = db::worker(&url) => c,
            _ = shutdown::requested(stop.clone()) => return,
        };
        match connected {
            Ok(mut c) => {
                let _live = Holding::new(&live);
                match worker::run(&mut c, &queue, &*handler, &cfg, stop.clone()).await {
                    Ok(()) => return,
                    Err(e) => tracing::warn!("worker: {e}; reconnecting"),
                }
            }
            Err(e) => tracing::warn!("worker: connect: {e}"),
        }
        let mut stop = stop.clone();
        tokio::select! {
            _ = tokio::time::sleep(RESTART_AFTER) => {}
            _ = stop.changed() => {}
        }
    }
}
