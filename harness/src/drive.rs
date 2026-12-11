//! Runs a profile (spec, "Driving a run"): the clock, the HTTP commands with resend, the day
//! barrier and the last day, feeding the reference model in the order the queue receives each
//! account's commands, and V1 to V3 at the barriers.
//!
//! After the last day the driver drains (every consumer's output for every (transit, day), or
//! a liveness finding after the profile's `drain_timeout`), reads the outputs and runs V4 to V9.
//!
//! Each day runs the fault schedule's steps ([`crate::faults::Schedule::steps`]): the clock, the
//! restarts with the poisoned and the corrected product, the repair on F + 2, the intake with
//! the day's kills, the barrier and the rewrite. The run's state, phase, findings so far and
//! measurements go to its [`Run`] (the control API's).
//!
//! A command that is never answered, or answered otherwise than its kind must be, is a V3
//! finding and the run goes on: the driver waits only for what was accepted.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::StreamExt;
use harness_model::{Booking, Cmd, Kind as ModelKind, Model};
use jiff::ToSpan;
use jiff::civil::Date;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::control::Phase;
pub use crate::control::{Run, RunState};
use crate::faults::{self, Failure, Kill, Member, Product, Schedule, Step, When};
use crate::generate::{AccountPlan, Generator, Kind, Planned, Side};
use crate::measure::{Measure, now_ms};
use crate::observe::{Observer, Seen};
use crate::outputs::{self, Outputs};
use crate::preflight;
use crate::profile::{Load, Profile, StackKind};
use crate::stack::{ARCHIVE_BUCKET, Stack};
use crate::verify::{self, Allowed, Check, Finding, Rule};

/// How long a command is sent again before it counts as unanswered (spec, M4's rule: longer
/// than a service restart).
pub const RESEND_LIMIT: Duration = Duration::from_secs(120);
/// One attempt's timeout.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const FIRST_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(2);
/// How long a wait (the barrier, an opening, an outcome) may go without progress: neither fewer
/// items missing nor more messages read by the observer (a backlog still draining publishes
/// events, so it is not a stall; see [`Progress`]).
pub const STALL_LIMIT: Duration = Duration::from_secs(120);
const POLL: Duration = Duration::from_millis(50);
/// The workers of an open-loop run.
const OPEN_LOOP_WORKERS: usize = 256;

/// A wait's progress: the fewest items missing so far, the observer's message count at the last
/// poll, and when either last moved. Fewer missing, or more messages read (published output still
/// advancing, as while a backlog drains), restarts the clock; the wait has stalled once neither
/// has moved for [`STALL_LIMIT`].
#[derive(Debug, Clone, Copy)]
struct Progress {
    best: usize,
    messages: Option<u64>,
    since: Instant,
}

impl Progress {
    fn new(now: Instant) -> Self {
        Progress {
            best: usize::MAX,
            messages: None,
            since: now,
        }
    }

    /// Records a poll; `true` once neither `missing` has fallen below its best nor `messages`
    /// has risen for longer than [`STALL_LIMIT`].
    fn stalled(&mut self, missing: usize, messages: u64, now: Instant) -> bool {
        let fewer = missing < self.best;
        let more = self.messages.is_some_and(|m| messages > m);
        if fewer {
            self.best = missing;
        }
        self.messages = Some(messages);
        if fewer || more {
            self.since = now;
            return false;
        }
        now.duration_since(self.since) > STALL_LIMIT
    }
}

/// A client-side hook on each answer: `true` discards it, so the driver sees a transport error
/// although the server answered (the lost-answer case: the request reached the server).
pub trait AnswerHook: Send + Sync {
    fn discard(&self, txn_id: Uuid, status: u16) -> bool;
}

/// What the driver fed the model, in order: replaying it gives the same model.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ModelOp {
    Open {
        key: Uuid,
        transit: i32,
        day: Date,
    },
    Post {
        key: Uuid,
        cmd: Cmd,
        accepted: Date,
        business: Date,
    },
    Roll {
        key: Uuid,
        to: Date,
        booking: Booking,
    },
    /// The fault schedule: the account's day-end failed after its commands on `day`.
    Flag {
        key: Uuid,
        day: Date,
    },
    /// The sweep after the midnight before `run_date` found it still flagged.
    Announce {
        key: Uuid,
        run_date: Date,
    },
    /// An operator cancelled a parked command.
    Cancel {
        key: Uuid,
        txn_id: Uuid,
        booking: Date,
    },
    /// A fix cleared the flag before any announcement.
    Clear {
        key: Uuid,
    },
}

fn apply(m: &mut Model, op: &ModelOp) {
    match op {
        ModelOp::Open { key, transit, day } => {
            m.open(*key, *transit, *day);
        }
        ModelOp::Post {
            key,
            cmd,
            accepted,
            business,
        } => {
            m.post(*key, cmd.clone(), *accepted, *business);
        }
        ModelOp::Roll { key, to, booking } => {
            m.roll(*key, *to, *booking);
        }
        ModelOp::Flag { key, day } => m.flag(*key, *day),
        ModelOp::Announce { key, run_date } => {
            m.announce(*key, *run_date);
        }
        ModelOp::Cancel {
            key,
            txn_id,
            booking,
        } => {
            m.cancel(*key, *txn_id, *booking);
        }
        ModelOp::Clear { key } => m.clear(*key),
    }
}

/// A model built from `ops`.
pub fn replay(ops: &[ModelOp]) -> Model {
    let mut m = Model::new();
    for op in ops {
        apply(&mut m, op);
    }
    m
}

/// One attempt's answer: its status, or `None` for a transport error or a timeout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Answer {
    pub status: Option<u16>,
    /// When the attempt was sent, in Unix milliseconds.
    pub at_ms: i64,
    /// The server answered, and the hook discarded the answer.
    pub discarded: bool,
}

/// Every attempt's answer, counted by HTTP status (`"none"` for a transport error or a
/// timeout), and the resends: attempts after a command's first.
#[derive(Debug, Default)]
pub struct Answers {
    by_status: Mutex<BTreeMap<String, u64>>,
    resends: AtomicU64,
}

impl Answers {
    /// Count attempt number `attempt` (1 for the first) of a command, answered `status`.
    pub fn add(&self, status: Option<u16>, attempt: usize) {
        let key = status.map_or_else(|| "none".to_string(), |s| s.to_string());
        *self
            .by_status
            .lock()
            .expect("the answers")
            .entry(key)
            .or_default() += 1;
        if attempt > 1 {
            self.resends.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// The answers by status, and the resends.
    pub fn counts(&self) -> (BTreeMap<String, u64>, u64) {
        (
            self.by_status.lock().expect("the answers").clone(),
            self.resends.load(Ordering::SeqCst),
        )
    }
}

/// One command as sent: the record V3 reads, and every attempt. The driver holds a day's
/// commands until that day's V3; only those sent more than once are kept in the outcome.
#[derive(Clone, Debug)]
pub struct Command {
    pub sent: verify::Sent,
    pub attempts: Vec<Answer>,
    /// Its outcome events, as V3 counted them.
    pub observed: Option<u32>,
}

#[derive(Debug)]
pub enum DriveError {
    /// The stack has run before (Global Constraints, "One run per stack").
    StackNotFresh(Vec<String>),
    Setup(String),
    /// A wait made no progress for [`STALL_LIMIT`].
    Stalled {
        day: Date,
        detail: String,
    },
    /// The observer stopped reading `events`.
    Observer(String),
}

impl fmt::Display for DriveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DriveError::StackNotFresh(r) => write!(f, "the stack is not fresh: {}", r.join("; ")),
            DriveError::Setup(e) => write!(f, "setup: {e}"),
            DriveError::Stalled { day, detail } => write!(f, "{day}: {detail}"),
            DriveError::Observer(e) => write!(f, "the observer: {e}"),
        }
    }
}

impl std::error::Error for DriveError {}

/// What a run did and found.
#[derive(Debug)]
pub struct RunOutcome {
    pub state: RunState,
    /// Every finding, marked expected or not.
    pub findings: Vec<Finding>,
    /// The days whose barrier passed, in order.
    pub barriers: Vec<Date>,
    /// Whether every account's last day closed after the final clock move.
    pub last_closed: bool,
    /// Commands sent more than once (a lost answer, a restart), with what V3 counted.
    pub resent: Vec<Command>,
    /// Commands sent, copies and HTTP-level cases included.
    pub sent: u64,
    /// Commands whose last answer was `202`.
    pub accepted: u64,
    /// What the model was fed, when the driver keeps it ([`Driver::keep_log`]); empty otherwise.
    pub log: Vec<ModelOp>,
    /// The observed events by booking day, when the driver keeps them ([`Driver::keep_events`]).
    pub recorded: BTreeMap<Date, Vec<Seen>>,
    /// The ledger's account ids, by opening `txn_id`.
    pub ids: BTreeMap<Uuid, i64>,
    /// Messages the command queue ever received (`pgmq.metrics`' `total_messages`).
    pub queued: i64,
    /// `202` answers the server gave, discarded ones included.
    pub answered_202: u64,
    /// `202` answers the hook discarded.
    pub discarded: u64,
    /// Every attempt's answer by HTTP status (`"none"`: no answer), resends included.
    pub answers: BTreeMap<String, u64>,
    /// Attempts after a command's first (a `5xx`, a `429`, a timeout, a transport error).
    pub resends: u64,
    /// What V4 to V9 read, when the driver keeps the events ([`Driver::keep_events`]).
    pub outputs: Option<Outputs>,
    /// The faults applied, in order: the day, what, and how long it took.
    pub faults: Vec<String>,
    /// Account X's id and the version rewritten, if the rewrite was produced.
    pub rewritten: Option<(i64, i64)>,
    /// Rows of `ledger_entry` at the end.
    pub ledger_rows: Option<i64>,
    /// The drain's timeline and per-consumer completion, when the run drained.
    pub drain: Option<outputs::DrainReport>,
}

impl RunOutcome {
    pub fn unexpected(&self) -> Vec<&Finding> {
        self.findings.iter().filter(|f| !f.expected).collect()
    }
}

/// Why a stack is not fresh (Global Constraints): the clock is set, a transit exists, or the
/// archive bucket is not empty. Empty when it is fresh. The CLI and the control API share it.
pub async fn freshness(stack: &dyn Stack) -> Result<Vec<String>, String> {
    let c = crate::db::connect(&stack.admin_db_url())
        .await
        .map_err(|e| format!("the ledger's database: {e}"))?;
    let mut reasons = Vec::new();
    match ledger::clock::now(
        &c,
        &ledger::prepared::Prepared::off(),
        ledger::clock::Clock::Simulated,
    )
    .await
    {
        Ok(at) => reasons.push(format!("the ledger's clock is set (to {at})")),
        // unset: the one clock error a fresh stack gives
        Err(ledger::LedgerError::Clock(_)) => {}
        Err(e) => return Err(format!("the ledger's clock: {e}")),
    }
    let transits: i64 = c
        .query_one("SELECT count(*) FROM transit", &[])
        .await
        .map_err(|e| e.to_string())?
        .get(0);
    if transits > 0 {
        reasons.push(format!("{transits} transits exist"));
    }
    let archive = stack.objects(ARCHIVE_BUCKET);
    let first = archive.list(None).next().await;
    match first {
        None => {}
        Some(Ok(_)) => reasons.push("the archive bucket is not empty".to_string()),
        Some(Err(e)) => return Err(format!("the archive bucket: {e}")),
    }
    Ok(reasons)
}

/// The opening deposit's `txn_id`: derived from the opening's, so a run is repeatable.
pub fn opening_deposit_txn(opening_txn: Uuid) -> Uuid {
    Uuid::from_u128(opening_txn.as_u128() ^ 1)
}

/// An account id no account has: for the generator's unknown-account commands.
fn unknown_account(number: u32) -> i64 {
    i64::MAX - number as i64
}

fn noon(day: Date) -> jiff::Timestamp {
    day.at(12, 0, 0, 0)
        .in_tz("UTC")
        .expect("UTC exists")
        .timestamp()
}

fn short<T: fmt::Debug>(items: impl IntoIterator<Item = T>) -> String {
    let all: Vec<String> = items.into_iter().map(|i| format!("{i:?}")).collect();
    if all.len() > 5 {
        format!("{} … ({} in all)", all[..5].join(", "), all.len())
    } else {
        all.join(", ")
    }
}

/// Round-robin over the command API's addresses (api replicas): each send takes the next one.
/// Counts the sends per address, for the report's spread check.
#[derive(Default)]
pub struct Spread {
    next: AtomicU64,
    counts: Mutex<BTreeMap<String, u64>>,
}

impl Spread {
    /// The next of `urls` (never empty), counted.
    pub fn pick(&self, urls: &[String]) -> String {
        let n = self.next.fetch_add(1, Ordering::Relaxed) as usize;
        let url = urls[n % urls.len()].clone();
        *self
            .counts
            .lock()
            .expect("the spread")
            .entry(url.clone())
            .or_default() += 1;
        url
    }

    /// The sends so far, by address.
    pub fn counts(&self) -> BTreeMap<String, u64> {
        self.counts.lock().expect("the spread").clone()
    }
}

pub struct Driver {
    profile: Profile,
    generator: Generator,
    plans: Vec<AccountPlan>,
    stack: Arc<dyn Stack>,
    observer: Arc<Observer>,
    schedule: Schedule,
    /// Why the profile's faults could not be placed: the run fails at its start with it.
    schedule_error: Option<String>,
    model: Mutex<Model>,
    /// The keys the model holds: accounts whose opening was answered `202`.
    opened: Mutex<HashSet<Uuid>>,
    log: Mutex<Vec<ModelOp>>,
    /// Commands by the day they were sent, until that day's V3.
    commands: Mutex<BTreeMap<Date, Vec<Command>>>,
    /// Commands the driver did not send (their account never opened, a conflict whose first
    /// copy was not accepted): V3 findings.
    skipped: Mutex<Vec<Finding>>,
    resent: Mutex<Vec<Command>>,
    resend_limit: Duration,
    sent: AtomicU64,
    accepted: AtomicU64,
    answered_202: AtomicU64,
    discarded: AtomicU64,
    answers: Answers,
    http: reqwest::Client,
    /// The sends' round-robin over the stack's intake addresses.
    spread: Spread,
    hook: Option<Arc<dyn AnswerHook>>,
    keep_events: bool,
    keep_log: bool,
    /// Open loop: the current intake's arrival schedule (none outside an intake).
    arrivals: Mutex<Option<Arrivals>>,
    /// Findings a test causes on purpose ([`Driver::allow`]), besides the schedule's.
    allowed: Allowed,
    /// Whether the service runs the poisoned product now.
    poisoned: AtomicBool,
    /// Account X's id and the version rewritten.
    rewritten: Mutex<Option<(i64, i64)>>,
    /// The faults applied.
    applied: Mutex<Vec<String>>,
    /// The run's measurements, from its [`Run`].
    measure: Mutex<Option<Arc<Measure>>>,
    /// Whether preflight's topic part has run (once `events` exists).
    topic_checked: AtomicBool,
}

impl Driver {
    pub fn new(
        profile: Profile,
        stack: Arc<dyn Stack>,
        observer: Arc<Observer>,
        model: Model,
    ) -> Driver {
        let generator = Generator::new(&profile);
        let plans = generator.accounts();
        let (schedule, schedule_error) = match Schedule::from(&profile, &generator) {
            Ok(s) => (s, None),
            Err(e) => (Schedule::none(), Some(e)),
        };
        let opened = model.accounts().collect();
        Driver {
            profile,
            generator,
            plans,
            stack,
            observer,
            schedule,
            schedule_error,
            model: Mutex::new(model),
            opened: Mutex::new(opened),
            log: Mutex::new(Vec::new()),
            commands: Mutex::new(BTreeMap::new()),
            skipped: Mutex::new(Vec::new()),
            resent: Mutex::new(Vec::new()),
            resend_limit: RESEND_LIMIT,
            sent: AtomicU64::new(0),
            accepted: AtomicU64::new(0),
            answered_202: AtomicU64::new(0),
            discarded: AtomicU64::new(0),
            answers: Answers::default(),
            http: reqwest::Client::new(),
            spread: Spread::default(),
            hook: None,
            keep_events: false,
            keep_log: false,
            arrivals: Mutex::new(None),
            allowed: Allowed::none(),
            poisoned: AtomicBool::new(false),
            rewritten: Mutex::new(None),
            applied: Mutex::new(Vec::new()),
            measure: Mutex::new(None),
            topic_checked: AtomicBool::new(false),
        }
    }

    /// Findings `allowed` marks are expected, besides the fault schedule's: what a test does on
    /// purpose (an opening whose answers it discards, [`Allowed::unanswered_opening`]).
    pub fn allow(mut self, allowed: Allowed) -> Driver {
        self.allowed.extend(allowed);
        self
    }

    /// The run's fault schedule.
    pub fn schedule(&self) -> &Schedule {
        &self.schedule
    }

    /// Every answer goes through `hook` first.
    pub fn with_hook(mut self, hook: Arc<dyn AnswerHook>) -> Driver {
        self.hook = Some(hook);
        self
    }

    /// Resend for at most `limit` instead of [`RESEND_LIMIT`] (tests of the unanswered case).
    pub fn with_resend_limit(mut self, limit: Duration) -> Driver {
        self.resend_limit = limit;
        self
    }

    /// Keep every observed event in [`RunOutcome::recorded`] (tests; memory grows with the run).
    pub fn keep_events(mut self) -> Driver {
        self.keep_events = true;
        self
    }

    /// Keep every operation fed to the model in [`RunOutcome::log`], for [`replay`] (tests;
    /// memory grows with the run).
    pub fn keep_log(mut self) -> Driver {
        self.keep_log = true;
        self
    }

    /// The model, locked.
    pub fn model(&self) -> std::sync::MutexGuard<'_, Model> {
        self.model.lock().expect("the model")
    }

    fn measure(&self) -> Option<Arc<Measure>> {
        self.measure.lock().expect("the measure").clone()
    }

    /// The findings allowed as far as known during the run (the schedule's and the test's);
    /// the rewrite's audit finding is added at the end.
    fn allowed_so_far(&self) -> Allowed {
        let mut allowed = self.schedule.allowed();
        allowed.extend(self.allowed.clone());
        allowed
    }

    /// New findings: marked as far as known, shown on the run, and kept.
    fn found(&self, control: &Run, all: &mut Vec<Finding>, mut new: Vec<Finding>) {
        if new.is_empty() {
            return;
        }
        let ids = self.observer.record().ids();
        self.allowed_so_far().mark(&mut new, &ids);
        control.add_findings(&new);
        all.extend(new);
    }

    fn holds(&self, key: Uuid) -> bool {
        self.opened.lock().expect("the opened keys").contains(&key)
    }

    fn feed(&self, op: ModelOp) {
        let mut m = self.model.lock().expect("the model");
        apply(&mut m, &op);
        if let ModelOp::Open { key, .. } = &op {
            self.opened.lock().expect("the opened keys").insert(*key);
        }
        if self.keep_log {
            self.log.lock().expect("the model log").push(op);
        }
    }

    /// Records a command for V3, under the day it is booked: its send day, or for a parked
    /// command the day it is retried or cancelled.
    fn record(&self, sent: verify::Sent, attempts: Vec<Answer>) {
        self.sent.fetch_add(1, Ordering::SeqCst);
        if sent.status == Some(202) {
            self.accepted.fetch_add(1, Ordering::SeqCst);
        }
        let booked = self
            .schedule
            .booked_on(sent.txn_id)
            .filter(|_| sent.outcome)
            .unwrap_or(sent.day);
        self.commands
            .lock()
            .expect("the commands")
            .entry(booked)
            .or_default()
            .push(Command {
                sent,
                attempts,
                observed: None,
            });
    }

    /// The sends so far, by intake address (the report's replica spread).
    pub fn sends_by_address(&self) -> BTreeMap<String, u64> {
        self.spread.counts()
    }

    fn skip(&self, f: Finding) {
        self.skipped.lock().expect("the skipped").push(f);
    }

    /// POSTs `body` to `path` on the command API until it is answered `202`, `400`, `404` or
    /// `409`, resending the same body after a transport error, a timeout, a `5xx` or a `429`,
    /// for at most [`RESEND_LIMIT`]. Another `4xx` is final too (V3 then names it). The last
    /// answer counts; `None` if none came. The service's address is read on each attempt, so a
    /// restarted service is found.
    pub async fn send(&self, path: &str, body: &Value, txn_id: Uuid) -> (Option<u16>, Vec<Answer>) {
        // open loop: the command is due at its slot, and its latency counts from there, however
        // late the account's previous answer let it be sent (no coordinated omission)
        let slot = self
            .arrivals
            .lock()
            .expect("the arrivals")
            .as_mut()
            .map(Arrivals::take);
        let due = match slot {
            Some(at) => {
                tokio::time::sleep_until(at.into()).await;
                at
            }
            None => Instant::now(),
        };
        let start = Instant::now();
        let mut backoff = FIRST_BACKOFF;
        let mut answers = Vec::new();
        loop {
            // the addresses are read on each attempt (a restart may change them), and each
            // attempt takes the next one: Docker's DNS is not relied on to spread the load
            let url = format!("{}{path}", self.spread.pick(&self.stack.intake_urls()));
            let at_ms = now_ms();
            let status = match self
                .http
                .post(url)
                .json(body)
                .timeout(REQUEST_TIMEOUT)
                .send()
                .await
            {
                Ok(r) => Some(r.status().as_u16()),
                Err(_) => None,
            };
            let mut discarded = false;
            if status == Some(202) {
                self.answered_202.fetch_add(1, Ordering::SeqCst);
                discarded = self.hook.as_ref().is_some_and(|h| h.discard(txn_id, 202));
                if discarded {
                    self.discarded.fetch_add(1, Ordering::SeqCst);
                }
            }
            answers.push(Answer {
                status,
                at_ms,
                discarded,
            });
            self.answers.add(status, answers.len());
            let again = |s: u16| s == 429 || (500..600).contains(&s);
            if let Some(s) = status.filter(|s| !discarded && !again(*s)) {
                if s == 202
                    && let Some(m) = self.measure()
                {
                    m.accepted(now_ms(), latency(due, Instant::now()));
                }
                return (Some(s), answers);
            }
            if start.elapsed() + backoff > self.resend_limit {
                return (None, answers);
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
    }

    async fn admin(&self) -> Result<tokio_postgres::Client, DriveError> {
        crate::db::connect(&self.stack.admin_db_url())
            .await
            .map_err(|e| DriveError::Setup(format!("the admin connection: {e}")))
    }

    async fn set_clock(&self, c: &tokio_postgres::Client, day: Date) -> Result<(), DriveError> {
        ledger::clock::set(c, noon(day))
            .await
            .map_err(|e| DriveError::Setup(format!("the clock to {day}: {e}")))
    }

    /// Waits until `check` returns nothing missing; fails once neither the number missing has
    /// fallen nor the observer has read more messages for [`STALL_LIMIT`] ([`Progress`]), or at
    /// once if the observer has stopped.
    async fn wait<F>(&self, day: Date, what: &str, mut check: F) -> Result<(), DriveError>
    where
        F: FnMut() -> Vec<String>,
    {
        let mut progress = Progress::new(Instant::now());
        loop {
            if let Some(e) = self.observer.failure() {
                return Err(DriveError::Observer(e));
            }
            let missing = check();
            if missing.is_empty() {
                return Ok(());
            }
            let messages = self.observer.record().messages();
            if progress.stalled(missing.len(), messages, Instant::now()) {
                return Err(DriveError::Stalled {
                    day,
                    detail: format!("{what}: still missing {}", short(missing)),
                });
            }
            tokio::time::sleep(POLL).await;
        }
    }

    async fn wait_healthy(&self) -> Result<(), DriveError> {
        let start = Instant::now();
        loop {
            let url = format!("{}/health", self.stack.intake_url());
            if let Ok(r) = self.http.get(url).timeout(REQUEST_TIMEOUT).send().await
                && r.status() == 200
            {
                return Ok(());
            }
            if start.elapsed() > STALL_LIMIT {
                return Err(DriveError::Setup("the service is not healthy".into()));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// A preflight part's report: each difference a `preflight` finding, and any stops the run.
    fn preflight(
        &self,
        control: &Run,
        report: Result<preflight::Report, String>,
    ) -> Result<(), DriveError> {
        let report = report.map_err(|e| DriveError::Setup(format!("preflight: {e}")))?;
        tracing::info!("preflight:\n{report}");
        // the deployed stack has three brokers: a check not covered is a difference there
        let differences = report.differences_strict();
        if differences.is_empty() {
            return Ok(());
        }
        let found: Vec<Finding> = differences
            .iter()
            .map(|d| Finding::new(Check::Preflight, d.clone()))
            .collect();
        control.add_findings(&found);
        Err(DriveError::Setup(format!(
            "preflight: {}",
            differences.join("; ")
        )))
    }

    /// Runs the profile on a fresh stack. On an error the run ends `failed`; if the service
    /// runs the poisoned product then (an error on F or F + 1), it is restarted with the
    /// corrected one first.
    pub async fn run(&self, control: &Run) -> Result<RunOutcome, DriveError> {
        control.measure().set_transits(self.transits());
        *self.measure.lock().expect("the measure") = Some(control.measure());
        let r = self.run_steps(control).await;
        if let Err(e) = &r {
            if self.poisoned.load(Ordering::SeqCst) {
                let day = control.day().unwrap_or(self.profile.first_day);
                if let Err(again) = self.restart_ledger(day, Product::Corrected).await {
                    tracing::error!("after {e}: restoring the corrected product: {again}");
                }
            }
            control.set(RunState::Failed);
        }
        r
    }

    async fn run_steps(&self, control: &Run) -> Result<RunOutcome, DriveError> {
        control.set(RunState::Preparing);
        if let Some(e) = &self.schedule_error {
            return Err(DriveError::Setup(e.clone()));
        }
        let reasons = freshness(self.stack.as_ref())
            .await
            .map_err(DriveError::Setup)?;
        if !reasons.is_empty() {
            return Err(DriveError::StackNotFresh(reasons));
        }
        if self.stack.kind() == StackKind::Deployed {
            // preflight's broker part, before anything is sent
            let r = preflight::brokers(&self.stack.brokers()).await;
            self.preflight(control, r)?;
        }
        let admin = self.admin().await?;
        for (id, zone) in &self.profile.transits {
            ledger::open::create_transit(&admin, *id, zone)
                .await
                .map_err(|e| DriveError::Setup(format!("transit {id}: {e}")))?;
        }
        self.wait_healthy().await?;

        control.set(RunState::Running);
        let (first, last) = (self.profile.first_day, self.profile.last_day);
        let mut findings = Vec::new();
        let mut recorded = BTreeMap::new();
        let mut barriers = Vec::new();
        let mut stopped = false;
        let mut day = first;
        while day <= last {
            if control.stopped() {
                stopped = true;
                // a stop between F and F + 2 leaves the corrected product deployed
                if self.poisoned.load(Ordering::SeqCst) {
                    self.restart_ledger(day, Product::Corrected).await?;
                }
                break;
            }
            control.set_day(day);
            self.day(control, &admin, day).await?;
            barriers.push(day);
            if day > first {
                // V1 to V3 at the barrier: booking day D − 1 is complete once D's barrier passed
                let booking = day.yesterday().expect("a day after the first");
                let new = self.verify_day(booking, &mut recorded);
                self.found(control, &mut findings, new);
            }
            day += 1.day();
        }

        let mut last_closed = false;
        // the drain's timeline (profiling spec, "The drain, per consumer"), once it ran
        let mut drain: Option<outputs::DrainReport> = None;
        if !stopped {
            // the last day: the clock moves once more, and every account closes the last day
            control.set(RunState::Draining);
            let after = last + 1.day();
            control.set_day(after);
            control.set_phase(Phase::LastDay);
            self.set_clock(&admin, after).await?;
            if let Some(m) = self.measure() {
                m.clock_moved(after, now_ms(), false);
            }
            self.roll_model(after);
            let want = self.opened_before(after);
            self.wait(after, "the last day's closes", || {
                self.observer
                    .record()
                    .missing_closed(last, &want)
                    .into_iter()
                    .map(|a| format!("account {a}"))
                    .collect()
            })
            .await?;
            last_closed = true;
            let closes_ms = now_ms();
            let new = self.verify_day(last, &mut recorded);
            self.found(control, &mut findings, new);
            let new = self.verify_day(after, &mut recorded);
            self.found(control, &mut findings, new);
            control.set_phase(Phase::Drain);
            let drained = outputs::drain(
                self.stack.as_ref(),
                &self.observer,
                &self.transits(),
                first,
                last,
                self.profile.drain_timeout,
            )
            .await;
            self.found(control, &mut findings, drained.findings);
            let mut report = drained.report;
            report.timeline.last_day_closes_ms = Some(closes_ms);
            drain = Some(report);
        }

        control.set(RunState::Verifying);
        // V3 for whatever days are left (a stopped run's)
        let left: Vec<Date> = self
            .commands
            .lock()
            .expect("the commands")
            .keys()
            .copied()
            .collect();
        for d in left {
            let new = self.verify_outcomes(d);
            self.found(control, &mut findings, new);
        }
        let skipped = std::mem::take(&mut *self.skipped.lock().expect("the skipped"));
        self.found(control, &mut findings, skipped);
        // a stopped run leaves commands queued and parked by design: V3's end checks are a
        // finished run's
        if !stopped {
            let new = self.queue_empty(&admin).await;
            self.found(control, &mut findings, new);
            let new = self.tsq_empty().await;
            self.found(control, &mut findings, new);
        }
        let new = self.observer.take_findings();
        self.found(control, &mut findings, new);
        let rewritten = *self.rewritten.lock().expect("the rewrite");
        let mut allowed = self.allowed_so_far();
        let mut kept = None;
        if !stopped {
            // V4 to V9, over the outputs read after the drain
            let read = outputs::read(
                self.stack.as_ref(),
                &self.observer,
                &self.transits(),
                first,
                last,
            )
            .await;
            let ids = self.observer.record().ids();
            {
                let m = self.model.lock().expect("the model");
                let scope = verify::Scope {
                    model: &m,
                    ids: &ids,
                    transits: self.transits(),
                    first,
                    last,
                    sample: verify::Sample::of(&self.profile),
                };
                let new = verify::outputs(&scope, &read);
                self.found(control, &mut findings, new);
            }
            // the one required finding: the audit finds the rewrite, once
            match rewritten {
                Some((id, version)) => {
                    allowed.add(
                        Rule::new(Check::V5)
                            .account(id)
                            .detail(format!("the audit: version {version} rewritten")),
                    );
                    let found = read
                        .archive
                        .audit
                        .iter()
                        .filter(|f| {
                            matches!(f, archiver::audit::Finding::Rewritten { account_id, version: v, .. }
                                if *account_id == id && *v == version)
                        })
                        .count();
                    if found != 1 {
                        findings.push(
                            Finding::new(
                                Check::V5,
                                format!(
                                    "the audit found the rewrite of version {version} {found}                                      times, expected once"
                                ),
                            )
                            .account(id),
                        );
                    }
                }
                None if self.schedule.rewrite().is_some() => findings.push(Finding::new(
                    Check::V5,
                    "the scheduled rewrite was not produced",
                )),
                None => {}
            }
            if self.keep_events {
                kept = Some(read);
            }
        }
        if let Some(report) = &mut drain {
            report.timeline.verify_end_ms = Some(now_ms());
            report.timeline.queue_empty_ms = self.measure().and_then(|m| m.queue_emptied_ms());
        }
        let queued: i64 = admin
            .query_one(
                "SELECT total_messages FROM pgmq.metrics($1)",
                &[&intake::db::QUEUE],
            )
            .await
            .map_err(|e| DriveError::Setup(format!("pgmq.metrics: {e}")))?
            .get(0);
        let ledger_rows: Option<i64> = admin
            .query_one("SELECT count(*) FROM ledger_entry", &[])
            .await
            .ok()
            .map(|r| r.get(0));
        allowed.mark(&mut findings, &self.observer.record().ids());
        control.set_findings(findings.clone());
        let state = if stopped {
            RunState::Stopped
        } else if findings.iter().any(|f| !f.expected) {
            RunState::Failed
        } else {
            RunState::Passed
        };
        control.set(state);
        Ok(RunOutcome {
            state,
            findings,
            barriers,
            last_closed,
            resent: std::mem::take(&mut *self.resent.lock().expect("the resent")),
            sent: self.sent.load(Ordering::SeqCst),
            accepted: self.accepted.load(Ordering::SeqCst),
            log: std::mem::take(&mut *self.log.lock().expect("the model log")),
            recorded,
            ids: self.observer.record().ids(),
            queued,
            answered_202: self.answered_202.load(Ordering::SeqCst),
            discarded: self.discarded.load(Ordering::SeqCst),
            answers: self.answers.counts().0,
            resends: self.answers.counts().1,
            outputs: kept,
            faults: std::mem::take(&mut *self.applied.lock().expect("the faults")),
            rewritten,
            ledger_rows,
            drain,
        })
    }

    fn transits(&self) -> Vec<i32> {
        self.profile.transits.iter().map(|(t, _)| *t).collect()
    }

    /// V1, V2 and V3 for booking day `day`: the chain findings so far, the events the observer
    /// holds for the day, and the commands sent on it with their outcome events. The day's
    /// events, outcomes, closes and commands are dropped afterwards.
    fn verify_day(&self, day: Date, recorded: &mut BTreeMap<Date, Vec<Seen>>) -> Vec<Finding> {
        let seen = self.observer.take_day(day);
        let ids = self.observer.record().ids();
        let mut found = {
            let mut m = self.model.lock().expect("the model");
            let found = verify::events(day, &m, &ids, &seen);
            m.forget_through(day);
            found
        };
        if self.keep_events {
            recorded.insert(day, seen);
        }
        found.extend(self.verify_outcomes(day));
        found.extend(self.observer.take_findings());
        found
    }

    /// V3 for the commands sent on `day`, with the outcome events booked on it (a parked command
    /// is booked on its repair day, its V3 there), and their submit-to-published latency.
    fn verify_outcomes(&self, day: Date) -> Vec<Finding> {
        let commands = self
            .commands
            .lock()
            .expect("the commands")
            .remove(&day)
            .unwrap_or_default();
        let outcomes = self.observer.record().take_outcomes(day);
        let counts: HashMap<Uuid, u32> = outcomes.iter().map(|(t, o)| (*t, o.count)).collect();
        // submit to published: the broker's timestamp minus the first send; a parked command,
        // published after its repair, is left out
        if let Some(m) = self.measure() {
            for c in &commands {
                let accepted = c.sent.outcome && c.sent.status == Some(202);
                let parked = self.schedule.booked_on(c.sent.txn_id).is_some();
                let published = outcomes.get(&c.sent.txn_id).and_then(|o| o.published);
                if let (true, false, Some(p), Some(first)) =
                    (accepted, parked, published, c.attempts.first())
                {
                    m.published(p - first.at_ms);
                }
            }
        }
        let sent: Vec<verify::Sent> = commands.iter().map(|c| c.sent.clone()).collect();
        let found = verify::outcomes(&sent, &counts);
        let mut resent = self.resent.lock().expect("the resent");
        for mut c in commands.into_iter().filter(|c| c.attempts.len() > 1) {
            c.observed = Some(counts.get(&c.sent.txn_id).copied().unwrap_or(0));
            resent.push(c);
        }
        found
    }

    /// V3's last part: the TSQ is empty at the end (and the queue with it).
    async fn queue_empty(&self, admin: &tokio_postgres::Client) -> Vec<Finding> {
        let sql = format!("SELECT count(*) FROM pgmq.q_{}", intake::db::QUEUE);
        let start = Instant::now();
        loop {
            let n: i64 = match admin.query_one(&sql, &[]).await {
                Ok(r) => r.get(0),
                Err(e) => return vec![Finding::new(Check::V3, format!("the queue: {e}"))],
            };
            if n == 0 {
                return vec![];
            }
            if start.elapsed() > Duration::from_secs(30) {
                return vec![Finding::new(
                    Check::V3,
                    format!("{n} messages are still in the queue at the end"),
                )];
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// V3's last part: the TSQ is empty at the end, every parked command retried or cancelled.
    async fn tsq_empty(&self) -> Vec<Finding> {
        match self.operator(reqwest::Method::GET, "/tsq", None).await {
            Ok((200, Value::Array(items))) if items.is_empty() => vec![],
            Ok((status, list)) => vec![Finding::new(
                Check::V3,
                format!("the TSQ at the end: {status} {list}"),
            )],
            Err(e) => vec![Finding::new(Check::V3, format!("the TSQ at the end: {e}"))],
        }
    }

    /// The ids of the accounts opened before `day` (as the observer saw them opened).
    fn opened_before(&self, day: Date) -> Vec<i64> {
        let r = self.observer.record();
        self.plans
            .iter()
            .filter(|p| p.open_day < day)
            .filter_map(|p| r.account_id(p.opening_txn))
            .collect()
    }

    /// Rolls every opened account of the model to `day`, as the sweep and each account's first
    /// command after midnight roll the ledger (index item 5). A flagged account is not rolled:
    /// the sweep announces it (`day_end_failed`, booked on `day`).
    fn roll_model(&self, day: Date) {
        let due: Vec<(Uuid, bool)> = {
            let m = self.model.lock().expect("the model");
            m.accounts()
                .map(|k| (k, m.state(k)))
                .filter(|(_, s)| s.open_day < day)
                .map(|(k, s)| (k, s.failed_day.is_some()))
                .collect()
        };
        for (key, flagged) in due {
            self.feed(if flagged {
                ModelOp::Announce { key, run_date: day }
            } else {
                ModelOp::Roll {
                    key,
                    to: day,
                    booking: Booking::OwnDay,
                }
            });
        }
    }

    /// One simulated day: the schedule's steps in order (spec, "The clock and the day barrier"
    /// and "The order on F + 2").
    async fn day(
        &self,
        control: &Run,
        admin: &tokio_postgres::Client,
        day: Date,
    ) -> Result<(), DriveError> {
        let steps = self.schedule.steps(day);
        let product_change = steps.iter().any(|s| matches!(s, Step::RestartLedger(_)));
        let mut intake_from = None;
        for step in steps {
            control.set_phase(match step {
                Step::Clock | Step::Intake(_) => Phase::Intake,
                Step::Barrier => Phase::Barrier,
                _ => Phase::Fault,
            });
            match step {
                Step::Clock => {
                    self.set_clock(admin, day).await?;
                    if let Some(m) = self.measure() {
                        m.clock_moved(day, now_ms(), product_change);
                    }
                    self.roll_model(day);
                }
                Step::RestartLedger(product) => self.restart_ledger(day, product).await?,
                Step::WaitAnnounced(on) => {
                    // only the accounts actually flagged (their threshold deposit accepted)
                    let a: Vec<(Member, i64)> = {
                        let m = self.model();
                        self.held(|f| &f.cohort_a)
                            .into_iter()
                            .filter(|(a, _)| m.state(a.opening_txn).failed_day.is_some())
                            .collect()
                    };
                    self.wait(day, "cohort A's day_end_failed", || {
                        let r = self.observer.record();
                        a.iter()
                            .filter(|(_, id)| !r.announced(*id, on))
                            .map(|(_, id)| format!("account {id}'s day_end_failed for {on}"))
                            .collect()
                    })
                    .await?;
                }
                Step::DepositCohortB => self.deposit_cohort_b(day).await?,
                Step::WaitLateClosed => self.repair_cohort_a(day).await?,
                Step::RollCohortB => self.roll_cohort_b(day).await?,
                Step::RetryParked => self.resolve_parked(day, true).await?,
                Step::CancelParked => self.resolve_parked(day, false).await?,
                Step::Intake(kills) => {
                    intake_from = Some(now_ms());
                    self.intake(control, day, &kills).await?
                }
                Step::Barrier => {
                    self.barrier(day).await?;
                    // the day's outputs' lag counts from its own barrier (spec, "Output lag")
                    if let Some(m) = self.measure() {
                        m.barrier(day, now_ms());
                    }
                    // a full-volume day's intake, to its barrier: the headline's window
                    if let (Some(from), Some(m)) = (intake_from, self.measure())
                        && self.profile.has_commands(day)
                    {
                        m.intake(day, from, now_ms());
                    }
                }
                Step::Rewrite => self.rewrite(day).await?,
            }
        }
        Ok(())
    }

    /// The members of the failure's `cohort` the model holds, with their ledger ids.
    fn held(&self, cohort: impl Fn(&Failure) -> &Vec<Member>) -> Vec<(Member, i64)> {
        let Some(f) = self.schedule.failure() else {
            return vec![];
        };
        cohort(f)
            .iter()
            .filter(|m| self.holds(m.opening_txn))
            .filter_map(|m| self.observer.account_id(m.opening_txn).map(|id| (*m, id)))
            .collect()
    }

    /// The service restarted gracefully with `product` (the poisoned one written into the
    /// stack's products directory first).
    async fn restart_ledger(&self, day: Date, product: Product) -> Result<(), DriveError> {
        let path = match product {
            Product::Poisoned => {
                let dir = self.stack.products_dir();
                faults::write_poisoned_product(&dir).map_err(DriveError::Setup)?
            }
            Product::Corrected => crate::stack::product_path(),
        };
        let started = Instant::now();
        self.stack
            .faults()
            .restart_ledger(Some(&path), true)
            .await
            .map_err(|e| DriveError::Setup(format!("restarting the service: {e}")))?;
        self.poisoned
            .store(product == Product::Poisoned, Ordering::SeqCst);
        self.wait_healthy().await?;
        self.note(
            day,
            format!("the service restarted with the {product:?} product"),
            started,
        );
        Ok(())
    }

    /// Step 3 on F + 2: cohort B's deposits of the threshold, before the fix; each accepted one
    /// flags its account (the model is told), and their outcome events are awaited.
    async fn deposit_cohort_b(&self, day: Date) -> Result<(), DriveError> {
        let f = self.schedule.failure().expect("a failure");
        let mut want = BTreeSet::new();
        for (m, id) in self.held(|f| &f.cohort_b) {
            let c = f.deposits[&m.number].clone();
            let p = &self.plans[m.number as usize];
            if self.command(p, id, day, &c, &HashMap::new()).await? == Some(202) {
                self.feed(ModelOp::Flag {
                    key: m.opening_txn,
                    day,
                });
                want.insert(c.txn_id);
            }
        }
        self.wait(day, "cohort B's deposits", || {
            self.observer
                .record()
                .missing_outcomes(day, &want)
                .into_iter()
                .map(|t| format!("the outcome of {t}"))
                .collect()
        })
        .await
    }

    /// Step 5 on F + 2: the fixed service's sweep rolls cohort A's F and F + 1, booked late on
    /// F + 2; the model rolls them so.
    async fn repair_cohort_a(&self, day: Date) -> Result<(), DriveError> {
        let f = self.schedule.failure().expect("a failure");
        let flagged: Vec<(Member, i64)> = {
            let m = self.model();
            self.held(|f| &f.cohort_a)
                .into_iter()
                .filter(|(a, _)| m.state(a.opening_txn).failed_day.is_some())
                .collect()
        };
        let days = [f.day, f.second()];
        self.wait(day, "cohort A's late day_closed", || {
            let r = self.observer.record();
            flagged
                .iter()
                .flat_map(|(_, id)| days.iter().map(move |d| (*id, *d)))
                .filter(|(id, d)| !r.closed_late(*id, *d))
                .map(|(id, d)| format!("account {id}'s late day_closed for {d}"))
                .collect()
        })
        .await?;
        for (m, _) in flagged {
            self.feed(ModelOp::Roll {
                key: m.opening_txn,
                to: day,
                booking: Booking::Late(day),
            });
        }
        Ok(())
    }

    /// Sends `body` to the operator API, resending after a transport error, a `5xx` (the
    /// service may be restarting) or a `409` (a busy account), until another answer or
    /// [`STALL_LIMIT`]. For requests a second copy cannot harm only (the TSQ's list, a roll):
    /// a TSQ retry or cancel goes through [`Driver::tsq_action`].
    async fn operator(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<(u16, Value), DriveError> {
        let start = Instant::now();
        loop {
            let url = format!("{}{path}", self.stack.operator_url());
            let mut req = self
                .http
                .request(method.clone(), url)
                .bearer_auth(self.stack.operator_token())
                .timeout(REQUEST_TIMEOUT);
            if let Some(b) = &body {
                req = req.json(b);
            }
            let last = match req.send().await {
                Ok(r) => {
                    let status = r.status().as_u16();
                    let value = r.json::<Value>().await.unwrap_or(Value::Null);
                    if status < 500 && status != 409 {
                        return Ok((status, value));
                    }
                    format!("{status} {value}")
                }
                Err(e) => e.to_string(),
            };
            if start.elapsed() > STALL_LIMIT {
                return Err(DriveError::Setup(format!(
                    "the operator API, {method} {path}: {last}"
                )));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Step 5 on F + 2: each cohort B account rolled through the operator API, which clears
    /// its flag (the fix recomputes its pending); nothing is booked, nothing announced.
    async fn roll_cohort_b(&self, day: Date) -> Result<(), DriveError> {
        for (m, id) in self.held(|f| &f.cohort_b) {
            if self.model().state(m.opening_txn).failed_day.is_none() {
                continue; // its deposit was not accepted
            }
            let (status, r) = self
                .operator(reqwest::Method::POST, &format!("/accounts/{id}/roll"), None)
                .await?;
            let cleared = status == 200
                && r["failed"].is_null()
                && r["rolled"].as_array().is_some_and(|a| a.is_empty())
                && r["announced_now"] == false;
            if !cleared {
                self.skip(
                    Finding::new(
                        Check::V4,
                        format!(
                            "cohort B: the operator's roll answered {status} {r}, expected the \
                             account cleared with nothing rolled or announced"
                        ),
                    )
                    .day(day)
                    .account(id),
                );
            }
            self.feed(ModelOp::Clear { key: m.opening_txn });
        }
        Ok(())
    }

    /// Step 5 on F + 2: the parked command retried (`retry`) or cancelled through the TSQ, and
    /// its outcome awaited, booked on F + 2.
    async fn resolve_parked(&self, day: Date, retry: bool) -> Result<(), DriveError> {
        let f = self.schedule.failure().expect("a failure");
        let p = if retry { &f.retried } else { &f.cancelled };
        let txn = p.command.txn_id;
        let accepted = self
            .commands
            .lock()
            .expect("the commands")
            .get(&day)
            .into_iter()
            .flatten()
            .any(|c| c.sent.txn_id == txn && c.sent.status == Some(202));
        if !accepted {
            return Ok(()); // never queued: V3 reports it
        }
        // the entry appears once a worker has run the command and parked it
        let mut entry = None;
        let start = Instant::now();
        while entry.is_none() {
            let (status, list) = self.operator(reqwest::Method::GET, "/tsq", None).await?;
            entry = list.as_array().and_then(|items| {
                items
                    .iter()
                    .find(|i| i["message"]["txn_id"] == txn.to_string())
                    .and_then(|i| i["id"].as_i64())
            });
            if entry.is_none() {
                if start.elapsed() > STALL_LIMIT {
                    return Err(DriveError::Stalled {
                        day,
                        detail: format!("{txn} is not in the TSQ ({status} {list})"),
                    });
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
        let entry = entry.expect("found");
        let key = p.member.opening_txn;
        self.tsq_action(day, entry, txn, retry).await?;
        if retry {
            self.feed(ModelOp::Post {
                key,
                cmd: Cmd {
                    txn_id: txn,
                    kind: match p.command.side {
                        Side::Deposit => ModelKind::Deposit,
                        Side::Withdrawal => ModelKind::Withdrawal,
                    },
                    amount: p.command.amount,
                    value_date: p.command.value_date,
                },
                accepted: f.second(),
                business: day,
            });
        } else {
            self.feed(ModelOp::Cancel {
                key,
                txn_id: txn,
                booking: day,
            });
        }
        self.wait(day, "a parked command's outcome", || {
            if self.observer.record().has_outcome(day, txn) {
                vec![]
            } else {
                vec![format!("the outcome of {txn}")]
            }
        })
        .await
    }

    /// Retries (`retry`) or cancels TSQ entry `entry`, of `txn`. Neither is idempotent: a second
    /// retry or cancel of an entry the first closed answers `404`. So an answer other than the
    /// success one (a transport error, a `5xx`, cancel's `409`, a `404`) is settled by looking:
    /// the entry gone from the TSQ means the action took effect, and the caller then waits for
    /// the outcome; the entry still open means it did not, and it is sent again.
    async fn tsq_action(
        &self,
        day: Date,
        entry: i64,
        txn: Uuid,
        retry: bool,
    ) -> Result<(), DriveError> {
        let (path, body, want) = if retry {
            (format!("/tsq/{entry}/retry"), None, 202)
        } else {
            (
                format!("/tsq/{entry}/cancel"),
                Some(json!({ "note": "plan 10 harness: the repair's second parked command" })),
                204,
            )
        };
        let start = Instant::now();
        loop {
            let url = format!("{}{path}", self.stack.operator_url());
            let mut req = self
                .http
                .post(url)
                .bearer_auth(self.stack.operator_token())
                .timeout(REQUEST_TIMEOUT);
            if let Some(b) = &body {
                req = req.json(b);
            }
            let (status, last) = match req.send().await {
                Ok(r) => {
                    let status = r.status().as_u16();
                    let value = r.json::<Value>().await.unwrap_or(Value::Null);
                    (Some(status), format!("{status} {value}"))
                }
                Err(e) => (None, e.to_string()),
            };
            match tsq_answer(status, want) {
                TsqAnswer::Done => return Ok(()),
                TsqAnswer::Refused => {
                    return Err(DriveError::Setup(format!(
                        "the TSQ entry {entry} of {txn}: answered {last}, expected {want}"
                    )));
                }
                TsqAnswer::Look => {}
            }
            let (_, list) = self.operator(reqwest::Method::GET, "/tsq", None).await?;
            let open = list
                .as_array()
                .is_some_and(|items| items.iter().any(|i| i["id"].as_i64() == Some(entry)));
            if !open {
                return Ok(());
            }
            if start.elapsed() > STALL_LIMIT {
                return Err(DriveError::Stalled {
                    day,
                    detail: format!("the TSQ entry {entry} of {txn} is still open: {last}"),
                });
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// The openings, then the day's commands, many accounts at once; the day's kills meanwhile.
    async fn intake(
        &self,
        control: &Run,
        day: Date,
        kills: &[(Kill, When)],
    ) -> Result<(), DriveError> {
        // openings, then the ids of those accepted, from `account_opened`
        // open loop: the openings' own arrival schedule, from the intake's start
        self.schedule_arrivals();
        let r = self.intake_steps(control, day, kills).await;
        *self.arrivals.lock().expect("the arrivals") = None;
        r
    }

    /// Open loop: a fresh arrival schedule from now (closed loop: none).
    fn schedule_arrivals(&self) {
        *self.arrivals.lock().expect("the arrivals") =
            Arrivals::for_load(&self.profile.load, Instant::now());
    }

    async fn intake_steps(
        &self,
        control: &Run,
        day: Date,
        kills: &[(Kill, When)],
    ) -> Result<(), DriveError> {
        let opening: Vec<&AccountPlan> = self.plans.iter().filter(|p| p.open_day == day).collect();
        if !opening.is_empty() {
            control.set_phase(Phase::Opening);
        }
        let workers = self.workers();
        futures::stream::iter(opening.iter())
            .for_each_concurrent(workers, |p| async move {
                let body = json!({ "txn_id": p.opening_txn, "transit_id": p.transit });
                let (status, attempts) = self.send("/accounts", &body, p.opening_txn).await;
                if status == Some(202) {
                    self.feed(ModelOp::Open {
                        key: p.opening_txn,
                        transit: p.transit,
                        day,
                    });
                }
                self.record(
                    verify::Sent {
                        txn_id: p.opening_txn,
                        day,
                        account: None,
                        status,
                        expected_status: 202,
                        outcome: true,
                    },
                    attempts,
                );
            })
            .await;
        let accepted: Vec<&AccountPlan> = opening
            .iter()
            .copied()
            .filter(|p| self.holds(p.opening_txn))
            .collect();
        self.wait(day, "the openings' account ids", || {
            let r = self.observer.record();
            accepted
                .iter()
                .filter(|p| r.account_id(p.opening_txn).is_none())
                .map(|p| format!("account number {}", p.number))
                .collect()
        })
        .await?;
        // preflight's topic part: the connector created `events` with the first opening, and
        // no other command has been sent
        if self.stack.kind() == StackKind::Deployed
            && !accepted.is_empty()
            && !self.topic_checked.swap(true, Ordering::SeqCst)
        {
            let r = preflight::topic(&self.stack.brokers(), crate::observe::TOPIC).await;
            self.preflight(control, r)?;
        }
        // account X's messages are kept for its rewrite
        if let Some((_, x)) = self.schedule.rewrite()
            && let Some(id) = self.observer.account_id(x.opening_txn)
        {
            self.observer.record().watch(id);
        }

        // each account's commands in order, many accounts at once, on their own schedule from
        // now: the wait for the openings' ids is not counted against them
        control.set_phase(Phase::Intake);
        self.schedule_arrivals();
        let mut directed: BTreeMap<u32, Vec<Planned>> = BTreeMap::new();
        for d in self.generator.directed(day) {
            directed.entry(d.account).or_default().extend(d.commands);
        }
        let accounts: Vec<(&AccountPlan, Vec<Planned>)> = self
            .plans
            .iter()
            .filter(|p| p.open_day <= day)
            .map(|p| {
                let mut cmds = Vec::new();
                if p.open_day == day {
                    cmds.push(Planned {
                        kind: Kind::Ordinary,
                        txn_id: opening_deposit_txn(p.opening_txn),
                        side: Side::Deposit,
                        amount: p.opening_deposit,
                        value_date: day,
                    });
                }
                cmds.extend(directed.remove(&p.number).unwrap_or_default());
                cmds.extend(self.generator.day(p.number, day));
                (p, self.schedule.commands(day, p.number, cmds))
            })
            .filter(|(_, cmds)| !cmds.is_empty())
            .collect();
        let total: u64 = accounts.iter().map(|(_, c)| c.len() as u64).sum();
        let flagged: HashMap<u32, Uuid> = self
            .schedule
            .flagged_after(day)
            .into_iter()
            .map(|(m, txn)| (m.number, txn))
            .collect();
        let base = self.sent.load(Ordering::SeqCst);
        let done = AtomicBool::new(false);
        let failed = Mutex::new(None);
        let send = async {
            futures::stream::iter(accounts)
                .for_each_concurrent(workers, |(p, cmds)| {
                    let (failed, flagged) = (&failed, &flagged);
                    async move {
                        let id = self
                            .observer
                            .account_id(p.opening_txn)
                            .filter(|_| self.holds(p.opening_txn));
                        let Some(id) = id else {
                            // its opening is a V3 finding of its own
                            self.skip(
                                Finding::new(
                                    Check::V3,
                                    format!(
                                        "{} commands for account number {} not sent: its \
                                         opening {} was not accepted",
                                        cmds.len(),
                                        p.number,
                                        p.opening_txn
                                    ),
                                )
                                .day(day),
                            );
                            return;
                        };
                        let mut answered: HashMap<Uuid, Option<u16>> = HashMap::new();
                        for c in &cmds {
                            match self.command(p, id, day, c, &answered).await {
                                Ok(status) => {
                                    answered.entry(c.txn_id).or_insert(status);
                                }
                                Err(e) => {
                                    *failed.lock().expect("the failure") = Some(e);
                                    return;
                                }
                            }
                        }
                        // the threshold deposit flags the account (the fault schedule)
                        if let Some(txn) = flagged.get(&p.number)
                            && answered.get(txn).copied().flatten() == Some(202)
                        {
                            self.feed(ModelOp::Flag {
                                key: p.opening_txn,
                                day,
                            });
                        }
                    }
                })
                .await;
            done.store(true, Ordering::SeqCst);
        };
        let kill = async {
            for (k, when) in kills {
                match when {
                    When::Halfway => {
                        while !done.load(Ordering::SeqCst)
                            && self.sent.load(Ordering::SeqCst) - base < total / 2
                        {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                    }
                    When::Closes => {
                        let want = self.opened_before(day);
                        let before = day.yesterday().expect("a day after the first");
                        self.wait(day, "the closes before a kill", || {
                            self.observer
                                .record()
                                .missing_closed(before, &want)
                                .into_iter()
                                .map(|a| format!("account {a}'s close of {before}"))
                                .collect()
                        })
                        .await?;
                    }
                }
                let started = Instant::now();
                let faults = self.stack.faults();
                let r = match k {
                    Kill::Ledger => faults.restart_ledger(None, false).await,
                    Kill::Connect => faults.restart_connect().await,
                    Kill::Consumer(name) => faults.restart_consumer(name).await,
                };
                r.map_err(|e| DriveError::Setup(format!("{k:?}: {e}")))?;
                self.note(day, format!("{k:?} killed and started ({when:?})"), started);
            }
            Ok::<(), DriveError>(())
        };
        let ((), killed) = tokio::join!(send, kill);
        if let Some(e) = failed.into_inner().expect("the failure") {
            return Err(e);
        }
        killed
    }

    /// The barrier: every accepted command's outcome (the parked ones on the day they are
    /// resolved, under which [`Driver::record`] holds them), and every account's previous day
    /// closed or announced failed.
    async fn barrier(&self, day: Date) -> Result<(), DriveError> {
        let want_outcomes: BTreeSet<Uuid> = self
            .commands
            .lock()
            .expect("the commands")
            .get(&day)
            .into_iter()
            .flatten()
            .filter(|c| c.sent.outcome && c.sent.status == Some(202))
            .map(|c| c.sent.txn_id)
            .collect();
        let want_closed = self.opened_before(day);
        let before = day.yesterday().expect("a day after the first");
        self.wait(day, "the barrier", || {
            let r = self.observer.record();
            let mut missing: Vec<String> = r
                .missing_outcomes(day, &want_outcomes)
                .into_iter()
                .map(|t| format!("the outcome of {t}"))
                .collect();
            missing.extend(
                r.missing_closed(before, &want_closed)
                    .into_iter()
                    .map(|a| format!("account {a}'s close of {before}")),
            );
            missing
        })
        .await
    }

    /// After the barrier: a copy of one of account X's posting events, with the same key and
    /// version and another amount, produced onto `events` (spec, the rewritten event).
    async fn rewrite(&self, day: Date) -> Result<(), DriveError> {
        let (_, x) = self.schedule.rewrite().expect("a rewrite");
        let Some(id) = self.observer.account_id(x.opening_txn) else {
            self.skip(Finding::new(
                Check::V5,
                format!("the rewrite: account number {} was never opened", x.number),
            ));
            return Ok(());
        };
        let raw = self
            .observer
            .record()
            .watched()
            .iter()
            .rev()
            .find(|r| matches!(r.event_type.as_str(), "deposited" | "withdrawn"))
            .cloned();
        let Some(raw) = raw else {
            self.skip(
                Finding::new(
                    Check::V5,
                    "the rewrite: no posting event of account X was read",
                )
                .account(id),
            );
            return Ok(());
        };
        let altered = rewritten(&raw.value).map_err(DriveError::Setup)?;
        self.observer.record().allow_rewrite(id, raw.version);
        let key = raw
            .key
            .clone()
            .unwrap_or_else(|| id.to_string().into_bytes());
        let started = Instant::now();
        self.stack
            .faults()
            .produce_raw(&key, &altered)
            .await
            .map_err(|e| DriveError::Setup(format!("the rewrite: {e}")))?;
        *self.rewritten.lock().expect("the rewrite") = Some((id, raw.version));
        self.note(
            day,
            format!(
                "account {id}'s version {} ({}, booked {}) rewritten",
                raw.version, raw.event_type, raw.booking_date
            ),
            started,
        );
        Ok(())
    }

    /// A fault applied: what, when, and how long it took.
    fn note(&self, day: Date, what: String, started: Instant) {
        let line = format!("{day}: {what} in {:?}", started.elapsed());
        tracing::info!("{line}");
        self.applied.lock().expect("the faults").push(line);
    }

    fn workers(&self) -> usize {
        match self.profile.load {
            Load::Closed { c } => c.max(1) as usize,
            Load::Open { .. } => OPEN_LOOP_WORKERS,
        }
    }

    /// One planned command for account `id`; the model is fed once the queue has it. `answered`
    /// holds the last answer of the account's earlier commands today, by `txn_id`. Returns this
    /// command's last answer.
    async fn command(
        &self,
        p: &AccountPlan,
        id: i64,
        day: Date,
        c: &Planned,
        answered: &HashMap<Uuid, Option<u16>>,
    ) -> Result<Option<u16>, DriveError> {
        let side = match c.side {
            Side::Deposit => "deposits",
            Side::Withdrawal => "withdrawals",
        };
        let body = json!({
            "txn_id": c.txn_id,
            "amount": c.amount.to_string(),
            "value_date": c.value_date.to_string(),
        });
        let sent = |status, expected_status, outcome| verify::Sent {
            txn_id: c.txn_id,
            day,
            account: Some(id),
            status,
            expected_status,
            outcome,
        };
        let status = match c.kind {
            Kind::Malformed => {
                let body = json!({
                    "txn_id": c.txn_id,
                    "amount": "not an amount",
                    "value_date": c.value_date.to_string(),
                });
                let (status, attempts) = self
                    .send(&format!("/accounts/{id}/{side}"), &body, c.txn_id)
                    .await;
                self.record(sent(status, 400, false), attempts);
                status
            }
            Kind::UnknownAccount => {
                let other = unknown_account(p.number);
                let (status, attempts) = self
                    .send(&format!("/accounts/{other}/{side}"), &body, c.txn_id)
                    .await;
                self.record(
                    verify::Sent {
                        account: None,
                        ..sent(status, 404, false)
                    },
                    attempts,
                );
                status
            }
            Kind::ConflictAfterOutcome => {
                if answered.get(&c.txn_id).copied().flatten() != Some(202) {
                    // the first copy was not accepted, so no outcome will come to wait for
                    self.skip(
                        Finding::new(
                            Check::V3,
                            format!(
                                "the conflicting copy of {} not sent: its first copy was not \
                                 accepted",
                                c.txn_id
                            ),
                        )
                        .day(day)
                        .account(id),
                    );
                    return Ok(None);
                }
                // intake answers 409 only once the first copy has run (spec, HTTP-level cases)
                let txn = c.txn_id;
                self.wait(day, "a conflict's first copy", || {
                    if self.observer.record().has_outcome(day, txn) {
                        vec![]
                    } else {
                        vec![format!("the outcome of {txn}")]
                    }
                })
                .await?;
                let (status, attempts) = self
                    .send(&format!("/accounts/{id}/{side}"), &body, c.txn_id)
                    .await;
                self.record(sent(status, 409, false), attempts);
                status
            }
            Kind::Duplicate
            | Kind::Ordinary
            | Kind::BackValued
            | Kind::OutOfWindow
            | Kind::CertainOverdraft => {
                let path = format!("/accounts/{id}/{side}");
                let (status, attempts) = self.send(&path, &body, c.txn_id).await;
                // a parked command is fed to the model when it is retried
                if status == Some(202) && self.schedule.booked_on(c.txn_id).is_none() {
                    self.feed(ModelOp::Post {
                        key: p.opening_txn,
                        cmd: Cmd {
                            txn_id: c.txn_id,
                            kind: match c.side {
                                Side::Deposit => ModelKind::Deposit,
                                Side::Withdrawal => ModelKind::Withdrawal,
                            },
                            amount: c.amount,
                            value_date: c.value_date,
                        },
                        accepted: day,
                        business: day,
                    });
                }
                self.record(sent(status, 202, true), attempts);
                if c.kind == Kind::Duplicate {
                    // the same txn_id and body again: one outcome, the second answer also 202
                    let (again, attempts) = self.send(&path, &body, c.txn_id).await;
                    self.record(sent(again, 202, false), attempts);
                }
                status
            }
        };
        Ok(status)
    }
}

/// An open loop's arrival schedule (spec, "Load shape"): the n-th command of an intake is due
/// at its start + n / rate, whatever the answers. A slot already past is taken as it is: the
/// schedule never moves to now, so a slow answer shows in the latency of the commands after it.
#[derive(Clone, Copy, Debug)]
pub struct Arrivals {
    next: Instant,
    gap: Duration,
}

impl Arrivals {
    /// The schedule of a phase starting at `start`: open loop only.
    pub fn for_load(load: &Load, start: Instant) -> Option<Arrivals> {
        match load {
            Load::Open { rate } => Some(Arrivals::new(start, *rate)),
            Load::Closed { .. } => None,
        }
    }

    pub fn new(start: Instant, rate: f64) -> Arrivals {
        Arrivals {
            next: start,
            gap: Duration::from_secs_f64(1.0 / rate),
        }
    }

    /// The next slot.
    pub fn take(&mut self) -> Instant {
        let at = self.next;
        self.next += self.gap;
        at
    }
}

/// A command's latency: from when it was due (its slot in an open loop, its send in a closed
/// one) to its answer.
pub fn latency(due: Instant, answered: Instant) -> Duration {
    answered.saturating_duration_since(due)
}

/// What an answer to a TSQ retry or cancel means.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TsqAnswer {
    /// The success answer: the action took effect.
    Done,
    /// Unsettled: whether it took effect is read from the TSQ.
    Look,
    /// Refused (a `400`, a `401`): an error of the harness's.
    Refused,
}

fn tsq_answer(status: Option<u16>, want: u16) -> TsqAnswer {
    match status {
        Some(s) if s == want => TsqAnswer::Done,
        None | Some(404) | Some(409) => TsqAnswer::Look,
        Some(s) if s >= 500 => TsqAnswer::Look,
        Some(_) => TsqAnswer::Refused,
    }
}

/// An event's bytes with its `amount` 1.00 more: the rewrite's altered copy, the same account,
/// version and key.
fn rewritten(value: &[u8]) -> Result<Vec<u8>, String> {
    let mut e: Value =
        serde_json::from_slice(value).map_err(|e| format!("the rewrite's original: {e}"))?;
    let amount: rust_decimal::Decimal = e["amount"]
        .as_str()
        .ok_or("the rewrite's original has no amount")?
        .parse()
        .map_err(|e| format!("the rewrite's original amount: {e}"))?;
    e["amount"] = Value::String((amount + rust_decimal::Decimal::ONE).to_string());
    serde_json::to_vec(&e).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_attempt_is_counted_by_its_answer_and_each_one_after_the_first_is_a_resend() {
        let a = Answers::default();
        // a command answered 202 at once; one answered 503, then not at all, then 202; a 409
        a.add(Some(202), 1);
        a.add(Some(503), 1);
        a.add(None, 2);
        a.add(Some(202), 3);
        a.add(Some(409), 1);
        let (by_status, resends) = a.counts();
        let expected: BTreeMap<String, u64> = [("202", 2), ("409", 1), ("503", 1), ("none", 1)]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect();
        assert_eq!(by_status, expected);
        assert_eq!(resends, 2);
    }

    #[test]
    fn open_loop_slots_follow_the_schedule_not_the_answers() {
        let t = Instant::now();
        let mut a = Arrivals::new(t, 100.0);
        let ms = |n: u64| Duration::from_millis(n);
        assert_eq!(a.take(), t);
        // one account: its first command (slot t) answered slowly, at t + 1 s; its second is
        // sent only then, but its slot stays t + 10 ms
        let answered_first = t + ms(1_000);
        let second = a.take();
        assert_eq!(second, t + ms(10));
        let answered_second = answered_first + ms(5);
        // 995 ms: the slow answer before it counts, not only its own 5 ms
        assert_eq!(latency(second, answered_second), ms(995));
        assert_eq!(latency(t, answered_first), ms(1_000));
        // the schedule does not move to now: the third slot is t + 20 ms
        assert_eq!(a.take(), t + ms(20));
        assert_eq!(latency(t + ms(30), t + ms(20)), Duration::ZERO);
    }

    #[test]
    fn the_commands_first_slot_is_their_phases_start_not_the_intakes() {
        let load = Load::Open { rate: 100.0 };
        let intake = Instant::now();
        let mut openings = Arrivals::for_load(&load, intake).unwrap();
        assert_eq!(openings.take(), intake);
        assert_eq!(openings.take(), intake + Duration::from_millis(10));
        // the openings' ids took 3 s: the commands' schedule starts then
        let commands_start = intake + Duration::from_secs(3);
        let mut commands = Arrivals::for_load(&load, commands_start).unwrap();
        assert_eq!(commands.take(), commands_start);
        assert_eq!(commands.take(), commands_start + Duration::from_millis(10));
        assert!(Arrivals::for_load(&Load::Closed { c: 4 }, intake).is_none());
    }

    #[test]
    fn a_tsq_answer_other_than_success_is_settled_by_looking() {
        assert_eq!(tsq_answer(Some(202), 202), TsqAnswer::Done);
        assert_eq!(tsq_answer(Some(204), 204), TsqAnswer::Done);
        // a lost answer, a restart, a second copy after the first closed the entry, a busy cancel
        for s in [None, Some(500), Some(503), Some(404), Some(409)] {
            assert_eq!(tsq_answer(s, 202), TsqAnswer::Look, "{s:?}");
        }
        assert_eq!(tsq_answer(Some(400), 204), TsqAnswer::Refused);
        assert_eq!(tsq_answer(Some(401), 202), TsqAnswer::Refused);
    }

    /// Three addresses, 300 sends through a fake sender: 100 to each, in turn; a changed set
    /// (after a restart) is spread over the new addresses.
    #[test]
    fn sends_are_spread_round_robin_over_every_address() {
        let urls: Vec<String> = (1..=3).map(|i| format!("http://10.0.0.{i}:8080")).collect();
        let spread = Spread::default();
        let mut sent: Vec<String> = Vec::new();
        for _ in 0..300 {
            sent.push(spread.pick(&urls));
        }
        assert_eq!(
            sent[..4],
            [&urls[0], &urls[1], &urls[2], &urls[0]].map(String::clone)
        );
        for u in &urls {
            assert_eq!(sent.iter().filter(|s| *s == u).count(), 100, "{u}");
            assert_eq!(spread.counts()[u], 100);
        }
        // one address: all of them; after a restart two new ones are found at once
        let moved: Vec<String> = vec!["http://10.0.1.1:8080".into(), "http://10.0.1.2:8080".into()];
        for _ in 0..10 {
            spread.pick(&moved);
        }
        assert_eq!(spread.counts()[&moved[0]], 5);
        assert_eq!(spread.counts()[&moved[1]], 5);
        let one = vec!["http://api:8080".to_string()];
        assert!((0..7).all(|_| Spread::default().pick(&one) == one[0]));
    }

    const SEC: Duration = Duration::from_secs(1);

    #[test]
    fn missing_flat_but_messages_rising_never_stalls() {
        let t0 = Instant::now();
        let mut p = Progress::new(t0);
        assert!(!p.stalled(1, 100, t0));
        for i in 1..=600u64 {
            assert!(
                !p.stalled(1, 100 + i, t0 + SEC * i as u32),
                "stalled at {i} s"
            );
        }
    }

    #[test]
    fn both_flat_past_the_limit_stalls() {
        let t0 = Instant::now();
        let mut p = Progress::new(t0);
        assert!(!p.stalled(1, 100, t0));
        assert!(!p.stalled(1, 100, t0 + STALL_LIMIT));
        assert!(p.stalled(1, 100, t0 + STALL_LIMIT + SEC));
    }

    #[test]
    fn missing_falling_resets() {
        let t0 = Instant::now();
        let mut p = Progress::new(t0);
        assert!(!p.stalled(3, 100, t0));
        assert!(!p.stalled(2, 100, t0 + STALL_LIMIT));
        // the clock restarted at the fall: just under the limit after it is not a stall
        assert!(!p.stalled(2, 100, t0 + STALL_LIMIT * 2 - SEC));
        assert!(p.stalled(2, 100, t0 + STALL_LIMIT * 2 + SEC));
    }

    #[test]
    fn both_flat_just_under_the_limit_is_not_stalled() {
        let t0 = Instant::now();
        let mut p = Progress::new(t0);
        assert!(!p.stalled(1, 100, t0));
        assert!(!p.stalled(1, 100, t0 + STALL_LIMIT - Duration::from_millis(1)));
        assert!(!p.stalled(1, 100, t0 + STALL_LIMIT));
    }

    #[test]
    fn messages_rising_then_flat_stalls_after_the_limit() {
        let t0 = Instant::now();
        let mut p = Progress::new(t0);
        assert!(!p.stalled(1, 100, t0));
        assert!(!p.stalled(1, 200, t0 + SEC * 100));
        assert!(!p.stalled(1, 200, t0 + SEC * 100 + STALL_LIMIT));
        assert!(p.stalled(1, 200, t0 + SEC * 101 + STALL_LIMIT));
    }
}
