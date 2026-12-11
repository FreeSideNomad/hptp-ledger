//! Intake workers, each restarted on a fresh connection when its connection fails.
use crate::metrics as names;
use crate::{db, shutdown};
use intake::handler::LedgerHandler;
use ledger::commands::Outcome;
use ledger::prepared::Prepared;
use metrics::{Counter, Histogram};
use reliable_command::worker::{self, Config, Failure, Handler};
use serde_json::Value;
use stages::WORKER_STAGE;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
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
/// acceptance. It runs through `p`, the connection's statement cache.
pub trait Run: Handler {
    /// Run `body`, stamping its event with `handled_at` (when the handler began).
    fn run(
        &self,
        c: &mut Client,
        p: &Prepared,
        body: &Value,
        handled_at: jiff::Timestamp,
    ) -> impl Future<Output = (Result<(), Failure>, Option<Outcome>)> + Send;
}

impl Run for LedgerHandler {
    async fn run(
        &self,
        c: &mut Client,
        p: &Prepared,
        body: &Value,
        handled_at: jiff::Timestamp,
    ) -> (Result<(), Failure>, Option<Outcome>) {
        self.handle_detailed_at(c, p, body, handled_at).await
    }
}

/// A handler a worker runs on its connection's statement cache (`PREPARED_STATEMENTS`): the
/// worker makes one [`Prepared`] per connection and passes it next to the client. The default
/// ignores it and calls [`Handler::handle`], as before the cache.
pub trait HandleOn: Handler {
    fn handle_on(
        &self,
        c: &mut Client,
        p: &Prepared,
        body: &Value,
    ) -> impl Future<Output = Result<(), Failure>> + Send {
        let _ = p;
        self.handle(c, body)
    }
}

impl HandleOn for LedgerHandler {
    async fn handle_on(&self, c: &mut Client, p: &Prepared, body: &Value) -> Result<(), Failure> {
        self.handle_detailed_with(c, p, body).await.0
    }
}

impl<H: Run> HandleOn for Counted<H> {
    async fn handle_on(&self, c: &mut Client, p: &Prepared, body: &Value) -> Result<(), Failure> {
        // one clock read: the event's `handled_at` stamp and the cell's `queue_wait` share it
        let handled_at = jiff::Timestamp::now();
        self.observe_at(body, handled_at, self.inner.run(c, p, body, handled_at))
            .await
    }
}

/// `handler` on one connection: its `handle` is the handler's `handle_on` with the connection's
/// statement cache.
struct OnPrepared<'a, H> {
    handler: &'a H,
    prepared: &'a Prepared,
}

impl<H: HandleOn> Handler for OnPrepared<'_, H> {
    fn handle(
        &self,
        c: &mut Client,
        body: &Value,
    ) -> impl Future<Output = Result<(), Failure>> + Send {
        self.handler.handle_on(c, self.prepared, body)
    }

    fn cancelled(
        &self,
        tx: &Transaction<'_>,
        body: &Value,
    ) -> impl Future<Output = Result<(), String>> + Send {
        self.handler.cancelled(tx, body)
    }
}

/// One `handle()`, as the worker's loop reads it after `run_once`: when it started and ended,
/// and the command's `queue_wait` (`accepted_at` to the start), when the body had a stamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Handled {
    pub start: Instant,
    pub end: Instant,
    pub queue_wait: Option<Duration>,
}

/// A worker's cell: [`Counted`] sets it when `handle()` ends; the loop clears it before each
/// `run_once` and reads it after.
pub type Cell = Arc<Mutex<Option<Handled>>>;

/// One worker's handler: times each `handle()` and counts it under the worker's number, as
/// `hptp_worker_commands_total{worker,outcome}`, `hptp_worker_handle_seconds{worker}`; the histogram's `_sum` is the worker's busy seconds. The inner handler is shared by all workers.
/// It also records `handle` in `hptp_worker_stage_seconds{worker,stage}` and sets the worker's
/// [`Cell`] for the loop's outer stages.
pub struct Counted<H> {
    inner: Arc<H>,
    worker: u32,
    cell: Cell,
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
            worker: n as u32,
            cell: Cell::default(),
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

    /// The worker's cell, for its loop ([`Outer::new`]).
    pub fn cell(&self) -> Cell {
        self.cell.clone()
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
        stages::record_worker(WORKER_STAGE, self.worker, "handle", elapsed);
    }
}

impl<H: Run> Counted<H> {
    /// Await `run`, a handler's result, timing and counting it; return the result.
    pub async fn observe(
        &self,
        run: impl Future<Output = (Result<(), Failure>, Option<Outcome>)>,
    ) -> Result<(), Failure> {
        self.observe_timed(None, run).await
    }

    /// As [`Counted::observe`], for the command `body`: its `accepted_at` gives the
    /// `queue_wait` the cell carries.
    pub async fn observe_from(
        &self,
        body: &Value,
        run: impl Future<Output = (Result<(), Failure>, Option<Outcome>)>,
    ) -> Result<(), Failure> {
        self.observe_at(body, jiff::Timestamp::now(), run).await
    }

    /// As [`Counted::observe_from`], for a handler that began at `handled_at`: the
    /// `handled_at` its event is stamped with, so the cell's `queue_wait` is the event leg's.
    pub async fn observe_at(
        &self,
        body: &Value,
        handled_at: jiff::Timestamp,
        run: impl Future<Output = (Result<(), Failure>, Option<Outcome>)>,
    ) -> Result<(), Failure> {
        let stamps = intake::handler::stamps_of(body, handled_at);
        let queue_wait = stamps.accepted_at.zip(stamps.handled_at).map(|(a, h)| {
            let us = h.as_microsecond() - a.as_microsecond();
            Duration::from_micros(us.max(0) as u64)
        });
        self.observe_timed(queue_wait, run).await
    }

    async fn observe_timed(
        &self,
        queue_wait: Option<Duration>,
        run: impl Future<Output = (Result<(), Failure>, Option<Outcome>)>,
    ) -> Result<(), Failure> {
        let start = Instant::now();
        let (result, outcome) = run.await;
        let end = Instant::now();
        self.record(end - start, &result, &outcome);
        *self.cell.lock().unwrap_or_else(|e| e.into_inner()) = Some(Handled {
            start,
            end,
            queue_wait,
        });
        result
    }
}

impl<H: Run> Handler for Counted<H> {
    async fn handle(&self, c: &mut Client, body: &Value) -> Result<(), Failure> {
        self.handle_on(c, &Prepared::off(), body).await
    }

    async fn cancelled(&self, tx: &Transaction<'_>, body: &Value) -> Result<(), String> {
        self.inner.cancelled(tx, body).await
    }
}

/// One call of `reliable_command::worker::run_once`, as the loop sees it (a trait, so the loop's
/// stage rules can be tested without a database).
pub trait RunOnce {
    type Error: std::fmt::Display;
    /// Read one message and run it; whether there was one.
    fn run_once(&mut self) -> impl Future<Output = Result<bool, Self::Error>> + Send;
}

/// `worker::run_once` on one connection, with the queue's read prepared on it.
struct OnConnection<'a, H> {
    c: &'a mut Client,
    queue: &'a reliable_command::queue::Queue,
    handler: &'a H,
    cfg: &'a Config,
    read: reliable_command::queue::ReadStatement,
}

impl<H: Handler> RunOnce for OnConnection<'_, H> {
    type Error = tokio_postgres::Error;

    fn run_once(&mut self) -> impl Future<Output = Result<bool, Self::Error>> + Send {
        worker::run_once_with(self.c, self.queue, self.handler, self.cfg, &self.read)
    }
}

/// A worker's loop state across reconnects: its number, its cell, and when the reconnect in
/// progress began (recorded as `reconnect` when the next `run_once` starts).
pub struct Outer {
    worker: u32,
    cell: Cell,
    reconnect_from: Option<Instant>,
}

impl Outer {
    /// For worker `worker`, whose handler sets `cell`.
    pub fn new(worker: u32, cell: Cell) -> Outer {
        Outer {
            worker,
            cell,
            reconnect_from: None,
        }
    }

    fn record(&self, stage: &'static str, d: Duration) {
        stages::record_worker(WORKER_STAGE, self.worker, stage, d);
    }

    fn take(&self) -> Option<Handled> {
        self.cell.lock().unwrap_or_else(|e| e.into_inner()).take()
    }
}

/// `reliable_command::worker::run`'s loop, timed: until `stop` turns true or its sender is
/// dropped, clear the cell, call `run_once`, and record the outer stages under the worker's
/// number by what it returned and whether `handle()` ran (the profiling plan's cell table):
///
/// - `Ok(true)`, handled: `read` (start to `handle()`), `ack` (`handle()`'s end to the
///   return) and `queue_wait`; `handle` is recorded by [`Counted`];
/// - `Ok(true)`, not handled: `tsq_unread`, the whole call;
/// - `Ok(false)`: `read_empty`, the whole call, then `idle`, the sleep;
/// - `Err`, not handled: `reconnect` from the call's start to the next call's start;
/// - `Err`, handled: `read`, then `reconnect` from `handle()`'s end to the next call's start.
///
/// On `Err` it returns the error; the reconnect is recorded by the next call on `outer`.
///
/// A copy of `reliable_command::worker::run` as of reliable-command 0.1.0, reading with the read prepared once per connection (0.2.1): a later release that
/// changes `run` (a heartbeat, say) does not reach this loop; re-check it on an upgrade.
pub async fn run_loop<R: RunOnce>(
    r: &mut R,
    outer: &mut Outer,
    idle: Duration,
    mut stop: watch::Receiver<bool>,
) -> Result<(), R::Error> {
    while !*stop.borrow() {
        outer.take();
        let t0 = Instant::now();
        if let Some(from) = outer.reconnect_from.take() {
            outer.record("reconnect", t0.saturating_duration_since(from));
        }
        let result = r.run_once().await;
        let t1 = Instant::now();
        let handled = outer.take();
        match (&result, handled) {
            (Ok(true), Some(h)) => {
                outer.record("read", h.start.saturating_duration_since(t0));
                outer.record("ack", t1.saturating_duration_since(h.end));
                if let Some(q) = h.queue_wait {
                    outer.record("queue_wait", q);
                }
            }
            (Ok(true), None) => outer.record("tsq_unread", t1 - t0),
            (Ok(false), _) => {
                outer.record("read_empty", t1 - t0);
                let ended = tokio::select! {
                    _ = tokio::time::sleep(idle) => false,
                    changed = stop.changed() => changed.is_err(),
                };
                outer.record("idle", t1.elapsed());
                if ended {
                    break;
                }
            }
            (Err(_), None) => outer.reconnect_from = Some(t0),
            (Err(_), Some(h)) => {
                outer.record("read", h.start.saturating_duration_since(t0));
                outer.reconnect_from = Some(h.end);
            }
        }
        result?;
    }
    Ok(())
}

/// `reliable_command::worker::run`, timed: set the connection's `statement_timeout`, then
/// [`run_loop`] on `worker::run_once`, with `handler` running on `prepared`, the connection's
/// statement cache. On a database error it returns the error.
pub async fn run<H: HandleOn>(
    c: &mut Client,
    prepared: &Prepared,
    queue: &reliable_command::queue::Queue,
    handler: &H,
    cfg: &Config,
    stop: watch::Receiver<bool>,
    outer: &mut Outer,
) -> Result<(), tokio_postgres::Error> {
    let set = Instant::now();
    if let Err(e) = c
        .batch_execute(&format!(
            "SET statement_timeout = '{}s'",
            cfg.statement_timeout_secs
        ))
        .await
    {
        outer.reconnect_from = outer.reconnect_from.or(Some(set));
        return Err(e);
    }
    let read = match queue.prepare_read(&*c).await {
        Ok(read) => read,
        Err(e) => {
            outer.reconnect_from = outer.reconnect_from.or(Some(set));
            return Err(e);
        }
    };
    let handler = OnPrepared { handler, prepared };
    let mut once = OnConnection {
        c,
        queue,
        handler: &handler,
        cfg,
        read,
    };
    run_loop(&mut once, outer, cfg.idle, stop).await
}

/// Run worker `n` until `stop` turns true or its sender is dropped: after the command in hand,
/// or at once while connecting. [`run`] returns on a database error; then this reconnects and
/// runs it again. `live` counts this worker while it holds a connection and runs on it.
/// `cell` is the one `handler` sets (a [`Counted`]'s); a handler that sets none makes every
/// read count as `tsq_unread`. Each connection gets a new statement cache, on when
/// `prepared_statements` is (`PREPARED_STATEMENTS`).
#[allow(clippy::too_many_arguments)]
pub async fn supervise<H: HandleOn + Send + Sync + 'static>(
    url: String,
    handler: Arc<H>,
    n: usize,
    cell: Cell,
    cfg: Config,
    prepared_statements: bool,
    stop: watch::Receiver<bool>,
    live: Arc<AtomicUsize>,
) {
    let queue = intake::db::queue();
    let mut outer = Outer::new(n as u32, cell);
    while !*stop.borrow() {
        let connected = tokio::select! {
            c = db::worker(&url, n) => c,
            _ = shutdown::requested(stop.clone()) => return,
        };
        match connected {
            Ok(mut c) => {
                let _live = Holding::new(&live);
                let prepared = Prepared::new(prepared_statements);
                let ran = run(
                    &mut c,
                    &prepared,
                    &queue,
                    &*handler,
                    &cfg,
                    stop.clone(),
                    &mut outer,
                )
                .await;
                match ran {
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
