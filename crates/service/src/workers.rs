//! Intake workers, each restarted on a fresh connection when its connection fails.
use crate::metrics as names;
use crate::{db, shutdown};
use intake::handler::LedgerHandler;
use ledger::commands::Outcome;
use metrics::{Counter, Gauge, Histogram};
use reliable_command::worker::{self, Config, Failure, Handler};
use serde_json::Value;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio_postgres::{Client, Transaction};

/// The pause before a failed worker reconnects.
pub const RESTART_AFTER: Duration = Duration::from_secs(1);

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
/// `hptp_worker_commands_total{worker,outcome}`, `hptp_worker_handle_seconds{worker}` and
/// `hptp_worker_busy_seconds_total{worker}`. The inner handler is shared by all workers.
pub struct Counted<H> {
    inner: Arc<H>,
    ok: Counter,
    rejected: Counter,
    transient: Counter,
    permanent: Counter,
    // The facade's counters count whole numbers; seconds of work are fractions, so this is a
    // gauge that only goes up, named like the counter it stands for.
    busy: Gauge,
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
            busy: metrics::gauge!(names::WORKER_BUSY_SECONDS, "worker" => worker.clone()),
            handle_seconds: metrics::histogram!(names::WORKER_HANDLE_SECONDS, "worker" => worker),
        };
        for counter in [&c.ok, &c.rejected, &c.transient, &c.permanent] {
            counter.absolute(0);
        }
        c.busy.set(0.0);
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
        self.busy.increment(elapsed.as_secs_f64());
        self.handle_seconds.record(elapsed.as_secs_f64());
    }
}

impl<H: Run> Handler for Counted<H> {
    async fn handle(&self, c: &mut Client, body: &Value) -> Result<(), Failure> {
        let started = Instant::now();
        let (result, outcome) = self.inner.run(c, body).await;
        self.record(started.elapsed(), &result, &outcome);
        result
    }

    async fn cancelled(&self, tx: &Transaction<'_>, body: &Value) -> Result<(), String> {
        self.inner.cancelled(tx, body).await
    }
}

/// Run worker number `n` (1 for the first) until `stop` turns true or its sender is dropped: after the command in hand,
/// or at once while connecting. `worker::run` returns on a database error; then this
/// reconnects and runs it again.
pub async fn supervise(
    n: usize,
    url: String,
    handler: Arc<LedgerHandler>,
    cfg: Config,
    stop: watch::Receiver<bool>,
) {
    let queue = intake::db::queue();
    let handler = Counted::new(handler, n);
    while !*stop.borrow() {
        let connected = tokio::select! {
            c = db::worker(&url) => c,
            _ = shutdown::requested(stop.clone()) => return,
        };
        match connected {
            Ok(mut c) => match worker::run(&mut c, &queue, &handler, &cfg, stop.clone()).await {
                Ok(()) => return,
                Err(e) => tracing::warn!("worker: {e}; reconnecting"),
            },
            Err(e) => tracing::warn!("worker: connect: {e}"),
        }
        let mut stop = stop.clone();
        tokio::select! {
            _ = tokio::time::sleep(RESTART_AFTER) => {}
            _ = stop.changed() => {}
        }
    }
}
