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
//! Every command is decided in its answer (sync-posting spec, "The load harness under the
//! contract"): `200`, `201` or `422`, the model's prediction. The driver feeds the model from
//! each decided answer, and from the outcome event of a command whose last attempt got `unknown`
//! or no answer. A command never answered finally, or answered otherwise than the model
//! predicts, is a V3 finding and the run goes on: the barrier waits only for what was decided.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::StreamExt;
use harness_model::{Booking, Cmd, Expected, Kind as ModelKind, Model};
use jiff::ToSpan;
use jiff::civil::Date;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::batch;
use crate::control::Phase;
pub use crate::control::{Run, RunState};
use crate::faults::{self, Failure, Kill, Member, Product, Schedule, Step, When};
use crate::generate::{AccountPlan, Generator, Kind, Planned, Side};
use crate::measure::{Drain, Measure, now_ms};
use crate::observe::{Observer, Seen};
use crate::outputs::{self, Outputs};
use crate::preflight;
use crate::profile::{Intake, Load, Profile, StackKind};
use crate::stack::{ARCHIVE_BUCKET, Stack};
use crate::stair::{self, STAIR_MAX_IN_FLIGHT, StairPlan, late_cause};
use crate::stall;
use crate::verify::{self, Allowed, Check, ExpectedAnswer, Finding, OutcomeKind, Reply, Rule};

/// How long a command is sent again before it counts as unanswered (spec, M4's rule: longer
/// than a service restart).
pub const RESEND_LIMIT: Duration = Duration::from_secs(120);
/// One attempt's timeout: above the API's deadline (`API_REQUEST_DEADLINE_MS`, 5 s), so the
/// API answers `503 unknown` before the client gives up (sync-posting spec, "Unknown outcomes").
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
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
        self.stalled_after(missing, messages, now, STALL_LIMIT)
    }

    /// [`Progress::stalled`] with another limit than [`STALL_LIMIT`].
    fn stalled_after(
        &mut self,
        missing: usize,
        messages: u64,
        now: Instant,
        limit: Duration,
    ) -> bool {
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
        now.duration_since(self.since) > limit
    }
}

/// A client-side hook on each decided answer (`200`, `201`, `422`): `true` discards it, so the
/// driver sees a transport error although the server answered (the lost-answer case: the request
/// reached the server and was decided).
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
    /// A fix cleared the flag before any announcement.
    Clear {
        key: Uuid,
    },
}

/// Applies `op` to `m`; the events it expects.
fn apply(m: &mut Model, op: &ModelOp) -> Vec<Expected> {
    match op {
        ModelOp::Open { key, transit, day } => m.open(*key, *transit, *day),
        ModelOp::Post {
            key,
            cmd,
            accepted,
            business,
        } => m.post(*key, cmd.clone(), *accepted, *business),
        ModelOp::Roll { key, to, booking } => m.roll(*key, *to, *booking),
        ModelOp::Flag { key, day } => {
            m.flag(*key, *day);
            vec![]
        }
        ModelOp::Announce { key, run_date } => vec![m.announce(*key, *run_date)],
        ModelOp::Clear { key } => {
            m.clear(*key);
            vec![]
        }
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

/// One attempt's answer: its status, or `None` for a transport error or a timeout, and its body.
#[derive(Clone, Debug, PartialEq)]
pub struct Answer {
    pub status: Option<u16>,
    /// When the attempt was sent, in Unix milliseconds.
    pub at_ms: i64,
    /// The server answered, and the hook discarded the answer.
    pub discarded: bool,
    /// The answer's body, when it was JSON.
    pub body: Option<Value>,
    /// The address the attempt was sent to: which process answered it.
    pub url: String,
}

/// What the driver saw of a command's last attempt: `None` when it got no answer (a transport
/// error, a timeout, an answer the hook discarded).
pub fn last_reply(attempts: &[Answer]) -> Option<Reply> {
    let a = attempts.last()?;
    match a.status {
        Some(s) if !a.discarded => Some(Reply::of(s, a.body.as_ref())),
        _ => None,
    }
}

/// A command's kind from its path, for the decided/s figures: `open`, `deposit`, `withdrawal`.
fn kind_of(path: &str) -> &'static str {
    if path.ends_with("/deposits") {
        "deposit"
    } else if path.ends_with("/withdrawals") {
        "withdrawal"
    } else if path == "/accounts" {
        "open"
    } else {
        "other"
    }
}

/// The decision an outcome event shows: `201` for `account_opened`, `200` for a posting, `422`
/// for `transaction_rejected`.
fn decision_of(kinds: &[OutcomeKind]) -> Option<u16> {
    kinds.iter().find_map(|(t, _)| match t.as_str() {
        "account_opened" => Some(201),
        "deposited" | "withdrawn" => Some(200),
        "transaction_rejected" => Some(422),
        _ => None,
    })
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
    /// Commands whose last answer was decided: `200`, `201` or `422`.
    pub decided: u64,
    /// What the model was fed, when the driver keeps it ([`Driver::keep_log`]); empty otherwise.
    pub log: Vec<ModelOp>,
    /// The observed events by booking day, when the driver keeps them ([`Driver::keep_events`]).
    pub recorded: BTreeMap<Date, Vec<Seen>>,
    /// The ledger's account ids, by opening `txn_id`.
    pub ids: BTreeMap<Uuid, i64>,
    /// Messages the batch queue ever received (`pgmq.metrics`' `total_messages`).
    pub queued: i64,
    /// Decided answers the server gave, discarded ones and resends' included.
    pub answered_decided: u64,
    /// Decided answers the hook discarded.
    pub discarded: u64,
    /// Every attempt's answer by HTTP status (`"none"`: no answer), resends included; and in a
    /// batch run `"batch_lines"`, the lines whose results V3 checked.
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

/// A stair command's slot (plan 13 spec, "The schedule"): when it is due, the account's previous
/// command's final answer (Unix ms), and what of it was fed to the stair's figures, each once.
/// A duplicate's second copy runs in the same slot.
struct Slot {
    due: Instant,
    due_ms: i64,
    prev_answered_ms: Option<i64>,
    sent: Cell<bool>,
    decided: Cell<bool>,
    errored: Cell<bool>,
}

tokio::task_local! {
    /// The slot of the stair command being sent; unset outside the stair.
    static SLOT: Slot;
}

/// The stair day's schedule for one account: its commands' slot numbers ([`stair::round_robin`])
/// on the plan's times from the commands phase's start.
struct StairSlots<'a> {
    plan: &'a StairPlan,
    start: Instant,
    start_ms: i64,
    seqs: &'a [u64],
    /// The run: a stop ends the stair at once (its steps stay incomplete).
    control: &'a Run,
}

impl StairSlots<'_> {
    /// Command `j`'s slot, the account's previous command answered at `prev_answered_ms`.
    fn slot(&self, j: usize, prev_answered_ms: Option<i64>) -> Slot {
        let off_us = self.plan.slot_offset_us(self.seqs[j]);
        Slot {
            due: self.start + Duration::from_micros(off_us),
            due_ms: self.start_ms + (off_us / 1000) as i64,
            prev_answered_ms,
            sent: Cell::new(false),
            decided: Cell::new(false),
            errored: Cell::new(false),
        }
    }

    /// Waits for `due`: true then, false as soon as the run is stopped (one timer per command,
    /// no polling). A stop gives way only here, before a send, so no answer is ever abandoned.
    async fn reach(&self, due: Instant) -> bool {
        tokio::select! {
            biased;
            () = self.control.until_stopped() => false,
            () = tokio::time::sleep_until(due.into()) => !self.control.stopped(),
        }
    }
}

/// Whether a stair send that returned with `last` (the last attempt's status), `final_` or not,
/// is an error: no final answer (the resend limit, after no answer, a `5xx` or a `429`). A final
/// `400`, `404` or `409` is what the generator meant.
fn stair_error_of(last: Option<u16>, final_: bool) -> bool {
    !final_ || last.is_none()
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
    /// The keys the model holds: accounts whose opening was decided (or settled by its event).
    opened: Mutex<HashSet<Uuid>>,
    /// The ledger's account ids, by opening `txn_id`: from the `201` bodies (or, for an opening
    /// settled by its event, the observer's).
    ids: Mutex<HashMap<Uuid, i64>>,
    /// Accounts with an unresolved command no event settled: their later commands' answers are
    /// not held to the model (sync-posting spec, V3).
    unpredictable: Mutex<HashSet<Uuid>>,
    /// How long the driver waits for an unresolved command's outcome event: the barrier's
    /// [`STALL_LIMIT`].
    settle_limit: Duration,
    log: Mutex<Vec<ModelOp>>,
    /// Commands by the day they were sent, until that day's V3.
    commands: Mutex<BTreeMap<Date, Vec<Command>>>,
    /// Commands the driver did not send (their account never opened, a conflict whose first
    /// copy was not decided): V3 findings.
    skipped: Mutex<Vec<Finding>>,
    resent: Mutex<Vec<Command>>,
    resend_limit: Duration,
    sent: AtomicU64,
    decided: AtomicU64,
    answered_decided: AtomicU64,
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
    /// The stair's requests in flight, at most [`STAIR_MAX_IN_FLIGHT`].
    stair_permits: tokio::sync::Semaphore,
    /// Batch lines whose results were checked (`intake = "batch"`).
    batch_lines: AtomicU64,
}

/// A day's batch half (`intake = "batch"`, and the batch accounts of `"mixed"`): the accounts'
/// ids, their postings as files, and the copies that need an earlier decision.
struct BatchPlan {
    ids: HashMap<Uuid, i64>,
    files: Vec<batch::File>,
    later: Vec<(batch::AccountKey, Planned)>,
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
            ids: Mutex::new(HashMap::new()),
            unpredictable: Mutex::new(HashSet::new()),
            settle_limit: STALL_LIMIT,
            log: Mutex::new(Vec::new()),
            commands: Mutex::new(BTreeMap::new()),
            skipped: Mutex::new(Vec::new()),
            resent: Mutex::new(Vec::new()),
            resend_limit: RESEND_LIMIT,
            sent: AtomicU64::new(0),
            decided: AtomicU64::new(0),
            answered_decided: AtomicU64::new(0),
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
            stair_permits: tokio::sync::Semaphore::new(STAIR_MAX_IN_FLIGHT),
            batch_lines: AtomicU64::new(0),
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

    /// Feeds the model; the events it expects of `op`.
    fn feed(&self, op: ModelOp) -> Vec<Expected> {
        let mut m = self.model.lock().expect("the model");
        let events = apply(&mut m, &op);
        if let ModelOp::Open { key, .. } = &op {
            self.opened.lock().expect("the opened keys").insert(*key);
        }
        if self.keep_log {
            self.log.lock().expect("the model log").push(op);
        }
        events
    }

    /// The ledger's id of the account opened by `key`, as the driver learnt it.
    fn id(&self, key: Uuid) -> Option<i64> {
        self.ids.lock().expect("the ids").get(&key).copied()
    }

    fn is_unpredictable(&self, key: Uuid) -> bool {
        self.unpredictable
            .lock()
            .expect("the unpredictable")
            .contains(&key)
    }

    /// Records a command for V3, under the day it was sent (and decided).
    fn record(&self, sent: verify::Sent, attempts: Vec<Answer>) {
        self.sent.fetch_add(1, Ordering::SeqCst);
        if sent.reply.as_ref().is_some_and(Reply::decided) {
            self.decided.fetch_add(1, Ordering::SeqCst);
        }
        self.commands
            .lock()
            .expect("the commands")
            .entry(sent.day)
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

    /// POSTs `body` to `path` on the command API until a final answer (sync-posting spec,
    /// "Sending"; [`verify::is_final`]): `200`, `201`, `422`, `400`, `404`, `409` (another `4xx`
    /// but `429` too, which V3 then names), or `503` whose `status` is `account_under_repair`.
    /// It resends the same body after a transport error, a timeout, a `429` or any other `5xx`
    /// (`unknown`), for at most [`RESEND_LIMIT`]. Returns the last attempt's answer (`None` if it
    /// got none) and every attempt. The service's address is read on each attempt, so a
    /// restarted service is found.
    pub async fn send(
        &self,
        path: &str,
        body: &Value,
        txn_id: Uuid,
    ) -> (Option<Reply>, Vec<Answer>) {
        // open loop and the stair: the command is due at its slot, and its latency counts from
        // there, however late the account's previous answer let it be sent (no coordinated
        // omission). A stair command's slot is its scope's; an open loop's the next one.
        let stair_due = SLOT.try_with(|s| s.due).ok();
        let slot = stair_due.or_else(|| {
            self.arrivals
                .lock()
                .expect("the arrivals")
                .as_mut()
                .map(Arrivals::take)
        });
        let due = match slot {
            Some(at) => {
                tokio::time::sleep_until(at.into()).await;
                at
            }
            None => Instant::now(),
        };
        // lateness is judged here, at the timer's wake-up: a wait for the in-flight cap below is
        // the system's backlog (in flight = rate × latency), not the driver falling behind, so it
        // counts in the latency (from `due`) and so in the knee, but never as the driver's
        let woke_ms = now_ms();
        // the stair's in-flight cap, held to the end of the send
        let _permit = match stair_due {
            Some(_) => Some(
                self.stair_permits
                    .acquire()
                    .await
                    .expect("the stair's permits are never closed"),
            ),
            None => None,
        };
        self.stair_sent(woke_ms);
        let start = Instant::now();
        let mut backoff = FIRST_BACKOFF;
        let mut answers = Vec::new();
        loop {
            // the addresses are read on each attempt (a restart may change them), and each
            // attempt takes the next one: Docker's DNS is not relied on to spread the load
            let url = format!("{}{path}", self.spread.pick(&self.stack.intake_urls()));
            let at_ms = now_ms();
            let (status, answer) = match self
                .http
                .post(&url)
                .json(body)
                .timeout(REQUEST_TIMEOUT)
                .send()
                .await
            {
                Ok(r) => {
                    let status = r.status().as_u16();
                    // a body cut by the timeout is no answer: the attempt is resent
                    match r.bytes().await {
                        Ok(bytes) => (Some(status), serde_json::from_slice::<Value>(&bytes).ok()),
                        Err(_) => (None, None),
                    }
                }
                Err(_) => (None, None),
            };
            let label = answer
                .as_ref()
                .and_then(|b| b.get("status"))
                .and_then(Value::as_str)
                .map(str::to_string);
            let mut discarded = false;
            if let Some(s) = status.filter(|s| verify::decided(*s)) {
                self.answered_decided.fetch_add(1, Ordering::SeqCst);
                discarded = self.hook.as_ref().is_some_and(|h| h.discard(txn_id, s));
                if discarded {
                    self.discarded.fetch_add(1, Ordering::SeqCst);
                }
            }
            answers.push(Answer {
                status,
                at_ms,
                discarded,
                body: answer,
                url,
            });
            self.answers.add(status, answers.len());
            if let Some(s) = status.filter(|s| !discarded && verify::is_final(*s, label.as_deref()))
            {
                let lat = latency(due, Instant::now());
                if verify::decided(s)
                    && let Some(m) = self.measure()
                {
                    m.decided(
                        now_ms(),
                        lat,
                        kind_of(path),
                        label.as_deref().unwrap_or("none"),
                    );
                }
                self.stair_answered(Some(s), true, lat);
                return (last_reply(&answers), answers);
            }
            if start.elapsed() + backoff > self.resend_limit {
                self.stair_answered(status, false, latency(due, Instant::now()));
                return (last_reply(&answers), answers);
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
    }

    /// In a stair slot, its first send: counted in its step, late or not and why, as of `woke_ms`
    /// (the timer's wake-up, before the in-flight cap).
    fn stair_sent(&self, woke_ms: i64) {
        let Some(m) = self.measure() else { return };
        let _ = SLOT.try_with(|s| {
            if !s.sent.replace(true) {
                m.stair_sent(s.due_ms, late_cause(s.due_ms, woke_ms, s.prev_answered_ms));
            }
        });
    }

    /// In a stair slot, how a send ended (its last status, final or not, `latency` from the
    /// slot): its step's decided or error, once for the slot.
    fn stair_answered(&self, last: Option<u16>, final_: bool, latency: Duration) {
        let Some(m) = self.measure() else { return };
        let _ = SLOT.try_with(|s| {
            if s.decided.get() || s.errored.get() {
                return;
            }
            match last {
                Some(status) if final_ && verify::decided(status) => {
                    s.decided.set(true);
                    m.stair_decided(s.due_ms, latency, status == 422);
                }
                _ if stair_error_of(last, final_) => {
                    s.errored.set(true);
                    m.stair_error(s.due_ms);
                }
                _ => {}
            }
        });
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
        control.measure().set_intake(self.profile.intake);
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
        // a stopped run may leave commands queued by design: V3's end check is a finished run's
        if !stopped {
            let new = self.queue_empty(&admin).await;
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
                    touched: crate::faults::touched_accounts(&self.schedule, &ids),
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
                &[&intake::db::BATCH_QUEUE],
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
            decided: self.decided.load(Ordering::SeqCst),
            log: std::mem::take(&mut *self.log.lock().expect("the model log")),
            recorded,
            ids: self
                .ids
                .lock()
                .expect("the ids")
                .iter()
                .map(|(k, v)| (*k, *v))
                .collect(),
            queued,
            answered_decided: self.answered_decided.load(Ordering::SeqCst),
            discarded: self.discarded.load(Ordering::SeqCst),
            answers: {
                let mut a = self.answers.counts().0;
                let lines = self.batch_lines.load(Ordering::SeqCst);
                if lines > 0 {
                    a.insert("batch_lines".into(), lines);
                }
                a
            },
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

    /// V3 for the commands sent on `day`, with the outcome events booked on it, and their
    /// submit-to-published latency.
    fn verify_outcomes(&self, day: Date) -> Vec<Finding> {
        let commands = self
            .commands
            .lock()
            .expect("the commands")
            .remove(&day)
            .unwrap_or_default();
        let outcomes = self.observer.record().take_outcomes(day);
        // submit to published: the broker's timestamp minus the first send, once a txn_id
        if let Some(m) = self.measure() {
            let mut measured = HashSet::new();
            for c in &commands {
                let decided = c.sent.reply.as_ref().is_some_and(Reply::decided);
                let published = outcomes.get(&c.sent.txn_id).and_then(|o| o.published);
                if let (true, Some(p), Some(first)) = (decided, published, c.attempts.first())
                    && measured.insert(c.sent.txn_id)
                {
                    m.published(p - first.at_ms);
                }
            }
        }
        let events: HashMap<Uuid, Vec<OutcomeKind>> =
            outcomes.into_iter().map(|(t, o)| (t, o.kinds)).collect();
        let sent: Vec<verify::Sent> = commands.iter().map(|c| c.sent.clone()).collect();
        let found = verify::outcomes(&sent, &events);
        let mut resent = self.resent.lock().expect("the resent");
        for mut c in commands.into_iter().filter(|c| c.attempts.len() > 1) {
            c.observed = Some(events.get(&c.sent.txn_id).map_or(0, |k| k.len() as u32));
            resent.push(c);
        }
        found
    }

    /// V3's last part: the batch queue is empty at the end, and no batch is still `queued` (a
    /// parked partition's message stays in the queue, hidden: bounded at 30 s, then a finding).
    async fn queue_empty(&self, admin: &tokio_postgres::Client) -> Vec<Finding> {
        let sql = format!(
            "SELECT (SELECT count(*) FROM pgmq.q_{}),
                    (SELECT count(*) FROM batches WHERE state = 'queued')",
            intake::db::BATCH_QUEUE
        );
        let start = Instant::now();
        loop {
            let (n, queued): (i64, i64) = match admin.query_one(&sql, &[]).await {
                Ok(r) => (r.get(0), r.get(1)),
                Err(e) => return vec![Finding::new(Check::V3, format!("the queue: {e}"))],
            };
            if n == 0 && queued == 0 {
                return vec![];
            }
            if start.elapsed() > Duration::from_secs(30) {
                return vec![Finding::new(
                    Check::V3,
                    format!(
                        "{n} messages are still in the queue and {queued} batches still queued \
                         at the end"
                    ),
                )];
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// The ids of the accounts opened before `day` (as the driver learnt them).
    fn opened_before(&self, day: Date) -> Vec<i64> {
        self.plans
            .iter()
            .filter(|p| p.open_day < day)
            .filter_map(|p| self.id(p.opening_txn))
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
        let mut wal_from = None;
        let stair_day = self.profile.stair_day() == Some(day);
        for step in steps {
            control.set_phase(match step {
                Step::Clock | Step::Intake(_) => Phase::Intake,
                Step::Barrier => Phase::Barrier,
                _ => Phase::Fault,
            });
            match step {
                Step::Clock => {
                    if self.profile.stair_day() == Some(day)
                        && let Some(m) = self.measure()
                    {
                        // the history's size, before the stair day (plan 13 spec, 1.7)
                        m.set_ledger_rows_start(ledger_rows_estimate(admin).await);
                    }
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
                Step::ResendRepaired => self.resend_repaired(day).await?,
                Step::Intake(kills) => {
                    // the stair day's window is its commands phase, marked in the intake
                    if self.profile.is_measured_day(day) && !stair_day {
                        wal_from = self.wal_mark(admin).await;
                    }
                    intake_from = Some(now_ms());
                    self.intake(control, admin, day, &kills).await?
                }
                Step::Barrier => {
                    self.barrier(day).await?;
                    // the day's outputs' lag counts from its own barrier (spec, "Output lag")
                    if let Some(m) = self.measure() {
                        m.barrier(day, now_ms());
                    }
                    // a measured day's intake, to its barrier: the headline's window (a
                    // staircase's: its stair day only, plan 13)
                    if let (Some(from), Some(m)) = (intake_from, self.measure())
                        && self.profile.is_measured_day(day)
                        && !stair_day
                    {
                        // `pg_stat_wal` at the same two edges (sync-posting spec, "What is
                        // measured"): the window is known only now
                        let wal_to = self.wal_mark(admin).await;
                        let to = now_ms();
                        m.intake(day, from, to);
                        if let (Some(a), Some(b)) = (wal_from.take(), wal_to) {
                            m.wal_window(from, to, a, b);
                        }
                    }
                }
                Step::Rewrite => self.rewrite(day).await?,
            }
        }
        Ok(())
    }

    /// `pg_stat_wal` now; `None` (said in the results' notes) when it cannot be read: the run
    /// goes on, and its `wal` is `null`.
    async fn wal_mark(&self, admin: &tokio_postgres::Client) -> Option<crate::measure::WalMark> {
        match crate::db::wal_mark(admin).await {
            Ok(m) => Some(m),
            Err(e) => {
                if let Some(m) = self.measure() {
                    m.add_note(format!("pg_stat_wal was not read: {e}"));
                }
                None
            }
        }
    }

    /// The members of the failure's `cohort` the model holds, with their ledger ids.
    fn held(&self, cohort: impl Fn(&Failure) -> &Vec<Member>) -> Vec<(Member, i64)> {
        let Some(f) = self.schedule.failure() else {
            return vec![];
        };
        cohort(f)
            .iter()
            .filter(|m| self.holds(m.opening_txn))
            .filter_map(|m| self.id(m.opening_txn).map(|id| (*m, id)))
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
    /// flags its account (the model is told). Each is decided in its answer, before the fix's
    /// restart.
    async fn deposit_cohort_b(&self, day: Date) -> Result<(), DriveError> {
        let f = self.schedule.failure().expect("a failure");
        for (m, id) in self.held(|f| &f.cohort_b) {
            let c = f.deposits[&m.number].clone();
            let p = &self.plans[m.number as usize];
            if self.command(p, id, day, &c, &HashMap::new()).await? == Some(200) {
                self.feed(ModelOp::Flag {
                    key: m.opening_txn,
                    day,
                });
            }
        }
        Ok(())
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
    /// [`STALL_LIMIT`]. For requests a second copy cannot harm only (a roll).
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

    /// Step 5 on F + 2, after the repair: the cohort's `retried` command, answered
    /// `503 account_under_repair` on F + 1, is sent again with the same `txn_id` and body and
    /// decided; the model books it on F + 2. Its partner `cancelled` is abandoned: never sent
    /// again, it has no event (sync-posting spec, "The failure cohort").
    async fn resend_repaired(&self, day: Date) -> Result<(), DriveError> {
        let f = self.schedule.failure().expect("a failure");
        let r = &f.retried;
        let key = r.member.opening_txn;
        let Some(id) = self.id(key).filter(|_| self.holds(key)) else {
            return Ok(()); // never opened: V3 reports it
        };
        let p = &self.plans[r.member.number as usize];
        self.command(p, id, day, &r.command, &HashMap::new())
            .await?;
        Ok(())
    }

    /// The openings, then the day's commands, many accounts at once; the day's kills meanwhile.
    async fn intake(
        &self,
        control: &Run,
        admin: &tokio_postgres::Client,
        day: Date,
        kills: &[(Kill, When)],
    ) -> Result<(), DriveError> {
        // openings, their ids from the `201` bodies
        // open loop: the openings' own arrival schedule, from the intake's start
        self.schedule_arrivals();
        let r = self.intake_steps(control, admin, day, kills).await;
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
        admin: &tokio_postgres::Client,
        day: Date,
        kills: &[(Kill, When)],
    ) -> Result<(), DriveError> {
        let opening: Vec<&AccountPlan> = self.plans.iter().filter(|p| p.open_day == day).collect();
        if !opening.is_empty() {
            control.set_phase(Phase::Opening);
        }
        let workers = self.workers();
        futures::stream::iter(opening.iter())
            .for_each_concurrent(workers, |p| async move { self.open(p, day).await })
            .await;
        // preflight's topic part: the connector created `events` with the first opening, and
        // no other command has been sent
        if self.stack.kind() == StackKind::Deployed
            && !self.topic_checked.load(Ordering::SeqCst)
            && let Some(first) = opening.iter().find(|p| self.holds(p.opening_txn))
        {
            let txn = first.opening_txn;
            self.wait(day, "the first account_opened", || {
                if self.observer.account_id(txn).is_some() {
                    vec![]
                } else {
                    vec![format!("the account_opened of {txn}")]
                }
            })
            .await?;
            if !self.topic_checked.swap(true, Ordering::SeqCst) {
                let r = preflight::topic(&self.stack.brokers(), crate::observe::TOPIC).await;
                self.preflight(control, r)?;
            }
        }
        // account X's messages are kept for its rewrite, from its account_opened on
        if let Some((_, x)) = self.schedule.rewrite()
            && let Some(id) = self.id(x.opening_txn)
        {
            self.wait(day, "account X's account_opened", || {
                if self.observer.account_id(x.opening_txn).is_some() {
                    vec![]
                } else {
                    vec![format!("account {id}'s account_opened")]
                }
            })
            .await?;
            self.observer.record().watch(id);
        }

        // each account's commands in order, many accounts at once, on their own schedule from
        // now: the openings and their waits are not counted against them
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
        if self.profile.intake == Intake::Batch {
            if !kills.is_empty() {
                return Err(DriveError::Setup(
                    "a batch run takes no faults (profile::check_batch)".into(),
                ));
            }
            return self.intake_batch(control, day, accounts).await;
        }
        // mixed intake: the batch accounts' postings become files now, before the stair's start
        // is fixed; the online accounts go on below
        let (accounts, batch_plan) = if self.profile.intake == Intake::Mixed {
            if !kills.is_empty() {
                return Err(DriveError::Setup(
                    "a mixed run takes no faults (profile::check_batch)".into(),
                ));
            }
            let (online, offline): (Vec<_>, Vec<_>) = accounts
                .into_iter()
                .partition(|(p, _)| self.generator.is_online(p.number));
            (online, Some(self.batch_plan(day, offline)))
        } else {
            (accounts, None)
        };
        let total: u64 = accounts.iter().map(|(_, c)| c.len() as u64).sum();
        let flagged: HashMap<u32, Uuid> = self
            .schedule
            .flagged_after(day)
            .into_iter()
            .map(|(m, txn)| (m.number, txn))
            .collect();
        // the stair day (plan 13): every account at once, each command at its round-robin slot
        let stair = match self.profile.load {
            Load::Staircase(plan) if self.profile.stair_day() == Some(day) => Some(plan),
            _ => None,
        };
        let seqs: Vec<Vec<u64>> = match stair {
            Some(_) => {
                stair::round_robin(&accounts.iter().map(|(_, c)| c.len()).collect::<Vec<_>>())
            }
            None => vec![],
        };
        let measure = self.measure();
        // the commands phase is the stair day's measured window: its WAL marks at its edges
        let wal_from = match stair {
            Some(_) => self.wal_mark(admin).await,
            None => None,
        };
        let start = Instant::now() + Duration::from_millis(200);
        let start_ms = now_ms() + 200;
        if let (Some(plan), Some(m)) = (stair, &measure) {
            m.stair(plan, start_ms);
        }
        let base = self.sent.load(Ordering::SeqCst);
        let done = AtomicBool::new(false);
        let failed = Mutex::new(None);
        // when the online sends ended (the stair's end); 0 until then
        let online_end = std::sync::atomic::AtomicI64::new(0);
        // an online failure ends the batch half
        let (abort_tx, abort_rx) = tokio::sync::watch::channel(false);
        let send = async {
            futures::stream::iter(accounts.into_iter().enumerate())
                // the stair has no worker cap: its slots set the rate
                .for_each_concurrent(stair.is_none().then_some(workers), |(k, (p, cmds))| {
                    let (failed, flagged, abort_tx) = (&failed, &flagged, &abort_tx);
                    let slots = stair.as_ref().map(|plan| StairSlots {
                        plan,
                        start,
                        start_ms,
                        seqs: &seqs[k],
                        control,
                    });
                    async move {
                        if let Err(e) = self.account_commands(p, &cmds, day, flagged, slots).await {
                            *failed.lock().expect("the failure") = Some(e);
                            abort_tx.send_replace(true);
                        }
                    }
                })
                .await;
            online_end.store(now_ms(), Ordering::SeqCst);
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
        let online = async { tokio::join!(send, kill) };
        // mixed: the files upload and drain beside the online sends
        let drain = async {
            match &batch_plan {
                Some(plan) if !plan.files.is_empty() => {
                    let mut rx = abort_rx.clone();
                    let aborted = async move {
                        let _ = rx.wait_for(|a| *a).await;
                    };
                    self.drain(control, day, &plan.files, aborted).await
                }
                _ => Ok(None),
            }
        };
        // a batch failure ends the online half at once (try_join drops it); an online failure
        // ends the batch half through `abort`
        let joined =
            futures::future::try_join(futures::FutureExt::map(online, Ok::<_, DriveError>), drain)
                .await;
        // mixed: the stair ends with the online sends, not with the drain; otherwise as before
        // (after the sends and the kills)
        let end_ms = match online_end.load(Ordering::SeqCst) {
            t if t > 0 && batch_plan.is_some() => t,
            _ => now_ms(),
        };
        if let (Some(_), Some(m)) = (stair, &measure) {
            // a stopped stair ends at the stop: the steps after it were never offered, however
            // long the commands in flight then took to drain
            m.stair_end(control.stopped_at_ms().map_or(end_ms, |s| s.min(end_ms)));
            m.intake(day, start_ms, end_ms);
            if let (Some(a), Some(b)) = (wal_from, self.wal_mark(admin).await) {
                m.wal_window(start_ms, end_ms, a, b);
            }
        }
        if let Some(e) = failed.into_inner().expect("the failure") {
            return Err(e);
        }
        let (((), killed), drained) = joined?;
        killed?;
        let Some(plan) = batch_plan else {
            return Ok(());
        };
        if control.stopped() {
            return Ok(());
        }
        if let Some(mut d) = drained {
            // against the stair's planned end, not its actual end (which drags under load)
            let planned_end = stair.map_or(end_ms, |p| start_ms + p.duration_ms() as i64);
            d.outlasted_online = Some(d.to_ms >= planned_end);
            self.record_drain(d);
        }
        // the batch's results, checked after the online sends ended; then the later file
        let mut first = HashMap::new();
        self.check_files(day, &plan.files, &mut first).await?;
        self.batch_later(control, day, &plan, &mut first).await
    }

    /// One account's commands of `day`, in order (`slots`: on the stair day, each at its slot);
    /// the threshold deposit's flag after them. An account whose opening was not decided sends
    /// nothing (a V3 finding). An error aborts the run.
    async fn account_commands(
        &self,
        p: &AccountPlan,
        cmds: &[Planned],
        day: Date,
        flagged: &HashMap<u32, Uuid>,
        slots: Option<StairSlots<'_>>,
    ) -> Result<(), DriveError> {
        let id = self.id(p.opening_txn).filter(|_| self.holds(p.opening_txn));
        let Some(id) = id else {
            // its opening is a V3 finding of its own
            self.skip(
                Finding::new(
                    Check::V3,
                    format!(
                        "{} commands for account number {} not sent: its opening {} was not \
                         decided",
                        cmds.len(),
                        p.number,
                        p.opening_txn
                    ),
                )
                .day(day),
            );
            return Ok(());
        };
        let mut answered: HashMap<Uuid, Option<u16>> = HashMap::new();
        // the previous command's final answer: a late send's cause on the stair
        let mut prev_answered_ms = None;
        for (j, c) in cmds.iter().enumerate() {
            let status = match &slots {
                Some(s) => {
                    let slot = s.slot(j, prev_answered_ms);
                    // a stop ends the stair: the rest of the account's commands are never sent
                    if !s.reach(slot.due).await {
                        break;
                    }
                    SLOT.scope(slot, self.command(p, id, day, c, &answered))
                        .await?
                }
                None => self.command(p, id, day, c, &answered).await?,
            };
            prev_answered_ms = Some(now_ms());
            answered.entry(c.txn_id).or_insert(status);
        }
        // the threshold deposit flags the account (the fault schedule)
        if let Some(txn) = flagged.get(&p.number)
            && answered.get(txn).copied().flatten() == Some(200)
        {
            self.feed(ModelOp::Flag {
                key: p.opening_txn,
                day,
            });
        }
        Ok(())
    }

    /// A batch day's postings (`intake = "batch"`): the per-account lists [`Driver::intake_steps`]
    /// built, as files ([`Driver::batch_plan`]), drained ([`Driver::drain`]), every line's result
    /// checked in file order (so per account in its order); then the later file of copies that
    /// need an earlier decision. A file not finished (a parked partition, the time) stops the run:
    /// the model cannot go on without its decisions.
    async fn intake_batch(
        &self,
        control: &Run,
        day: Date,
        accounts: Vec<(&AccountPlan, Vec<Planned>)>,
    ) -> Result<(), DriveError> {
        let plan = self.batch_plan(day, accounts);
        let mut first = HashMap::new();
        if !plan.files.is_empty() {
            match self
                .drain(control, day, &plan.files, std::future::pending::<()>())
                .await?
            {
                Some(d) => self.record_drain(d),
                None => return Ok(()),
            }
            self.check_files(day, &plan.files, &mut first).await?;
        }
        self.batch_later(control, day, &plan, &mut first).await
    }

    /// The batch half's files: each account's postings ([`batch::files`]). An account whose
    /// opening was not decided sends nothing (a V3 finding, as online). CPU only.
    fn batch_plan(&self, day: Date, accounts: Vec<(&AccountPlan, Vec<Planned>)>) -> BatchPlan {
        let mut day_cmds = Vec::new();
        for (p, cmds) in accounts {
            match self.id(p.opening_txn).filter(|_| self.holds(p.opening_txn)) {
                Some(id) => day_cmds.push((p.opening_txn, id, cmds)),
                None => self.skip(
                    Finding::new(
                        Check::V3,
                        format!(
                            "{} commands for account number {} not sent: its opening {} was not \
                             decided",
                            cmds.len(),
                            p.number,
                            p.opening_txn
                        ),
                    )
                    .day(day),
                ),
            }
        }
        let ids: HashMap<Uuid, i64> = day_cmds.iter().map(|(k, id, _)| (*k, *id)).collect();
        let (files, later) = batch::files(day_cmds, self.profile.batch_lines);
        BatchPlan { ids, files, later }
    }

    /// Uploads `files` one after another, then waits until each is `finished` (they drain one at
    /// a time, in upload order): one drain. `None` when the run is stopped meanwhile; an error
    /// when an upload or a wait fails (a parked partition, `drain_timeout`), or when `abort`
    /// resolves (the online half failed).
    async fn drain(
        &self,
        control: &Run,
        day: Date,
        files: &[batch::File],
        abort: impl std::future::Future<Output = ()>,
    ) -> Result<Option<Drain>, DriveError> {
        let base = self.stack.intake_url();
        let stalled = |detail: String| DriveError::Stalled { day, detail };
        let from_ms = now_ms();
        let work = async {
            for f in files {
                let started = Instant::now();
                batch::upload(&self.http, &base, f).await.map_err(stalled)?;
                let put = started.elapsed();
                tracing::info!(
                    "{day}: batch {} of {} lines uploaded in {put:?}",
                    f.batch_id,
                    f.lines.len()
                );
                if let Some(m) = self.measure() {
                    m.add_note(format!(
                        "{day}: batch {} of {} lines: PUT {} ms",
                        f.batch_id,
                        f.lines.len(),
                        put.as_millis()
                    ));
                }
            }
            for f in files {
                let status =
                    batch::wait_finished(&self.http, &base, f.batch_id, self.profile.drain_timeout)
                        .await
                        .map_err(stalled)?;
                tracing::info!("{day}: batch {} finished: {status}", f.batch_id);
                if let Some(m) = self.measure() {
                    m.add_note(format!(
                        "{day}: batch {} uploaded at {}, finished at {}",
                        f.batch_id, status["uploaded_at"], status["finished_at"]
                    ));
                }
            }
            Ok::<i64, DriveError>(now_ms())
        };
        let to_ms = tokio::select! {
            biased;
            () = control.until_stopped() => return Ok(None),
            () = abort => {
                return Err(stalled("the online half failed: the batch half ends with it".into()));
            }
            r = work => r?,
        };
        let lines = files.iter().map(|f| f.lines.len() as u64).sum();
        Ok(Some(Drain::new(day, files.len(), lines, from_ms, to_ms)))
    }

    /// Reads each finished file's results and checks every line ([`Driver::batch_line`]).
    async fn check_files(
        &self,
        day: Date,
        files: &[batch::File],
        first: &mut HashMap<Uuid, (ExpectedAnswer, Option<String>)>,
    ) -> Result<(), DriveError> {
        let base = self.stack.intake_url();
        let stalled = |detail: String| DriveError::Stalled { day, detail };
        for f in files {
            let results = batch::results(&self.http, &base, f.batch_id)
                .await
                .map_err(stalled)?;
            if results.len() != f.lines.len() {
                return Err(stalled(format!(
                    "batch {}: {} results for {} lines",
                    f.batch_id,
                    results.len(),
                    f.lines.len()
                )));
            }
            for (l, r) in f.lines.iter().zip(&results) {
                if r["line"].as_i64() != Some(l.line) || r["txn_id"] != json!(l.txn_id) {
                    return Err(stalled(format!(
                        "batch {}: line {} ({}) has the result {r}",
                        f.batch_id, l.line, l.txn_id
                    )));
                }
                self.batch_line(day, l, r, first);
            }
        }
        Ok(())
    }

    /// The later file: the duplicates' second copies and the conflicting copies, after their
    /// first copies are decided; drained and checked. A conflicting copy whose first copy was not
    /// decided is not sent (a V3 finding).
    async fn batch_later(
        &self,
        control: &Run,
        day: Date,
        plan: &BatchPlan,
        first: &mut HashMap<Uuid, (ExpectedAnswer, Option<String>)>,
    ) -> Result<(), DriveError> {
        let mut lines = Vec::new();
        for (key, c) in &plan.later {
            let id = plan.ids[key];
            let decided = first
                .get(&c.txn_id)
                .and_then(|(_, s)| s.as_deref())
                .is_some_and(|s| matches!(s, "accepted" | "rejected"));
            if c.kind == Kind::ConflictAfterOutcome && !decided {
                // the first copy was not decided, so the txn_id may still be free
                self.skip(
                    Finding::new(
                        Check::V3,
                        format!(
                            "the conflicting copy of {} not sent: its first copy was not decided",
                            c.txn_id
                        ),
                    )
                    .day(day)
                    .account(id),
                );
                continue;
            }
            lines.push(batch::line(*key, id, c));
        }
        let later = batch::pack(lines, self.profile.batch_lines);
        if later.is_empty() {
            return Ok(());
        }
        match self
            .drain(control, day, &later, std::future::pending::<()>())
            .await?
        {
            Some(mut d) => {
                if self.profile.intake == Intake::Mixed {
                    d.outlasted_online = Some(false);
                }
                self.record_drain(d);
            }
            None => return Ok(()),
        }
        self.check_files(day, &later, first).await
    }

    fn record_drain(&self, d: Drain) {
        if let Some(m) = self.measure() {
            m.add_drain(d);
        }
    }

    /// One line's result, held to what it must be (sync-posting spec, V3), and recorded as a
    /// command answered as the online contract would ([`batch::reply`]) so V3's event checks
    /// run unchanged. A line the model predicts feeds it when decided (`accepted`, `rejected`);
    /// a failed one does not, and its account's later answers are not held to the model.
    fn batch_line(
        &self,
        day: Date,
        l: &batch::Line,
        result: &Value,
        first: &mut HashMap<Uuid, (ExpectedAnswer, Option<String>)>,
    ) {
        let reply = batch::reply(result);
        let status = result["status"].as_str().map(str::to_string);
        let unpredictable = self.is_unpredictable(l.key);
        let expected = match (l.expect, l.kind) {
            (batch::Expect::NotFound, _) => ExpectedAnswer::NotFound,
            (_, Kind::ConflictAfterOutcome) => ExpectedAnswer::Conflict,
            // a duplicate's second copy: the first copy's answer
            (_, Kind::Duplicate) if first.contains_key(&l.txn_id) => first[&l.txn_id].0.clone(),
            _ => {
                let cmd = Cmd {
                    txn_id: l.txn_id,
                    kind: match l.side {
                        Side::Deposit => ModelKind::Deposit,
                        Side::Withdrawal => ModelKind::Withdrawal,
                    },
                    amount: l.amount,
                    value_date: l.value_date,
                };
                let expected = if self.model().state(l.key).failed_day.is_some() {
                    ExpectedAnswer::UnderRepair
                } else if reply.as_ref().is_some_and(Reply::decided) {
                    self.feed_post(l.key, cmd, day)
                } else {
                    // not decided (a failure V3 names, or a refusal the model never predicts
                    // for a posting): the model is not fed, and the account's later answers are
                    // not held to it
                    if reply.as_ref().is_none_or(|r| !r.is_final()) {
                        self.unpredictable
                            .lock()
                            .expect("the unpredictable")
                            .insert(l.key);
                    }
                    ExpectedAnswer::Accepted
                };
                first.entry(l.txn_id).or_insert((expected.clone(), status));
                expected
            }
        };
        self.batch_lines.fetch_add(1, Ordering::SeqCst);
        self.record(
            verify::Sent {
                txn_id: l.txn_id,
                body_key: verify::json_key(&l.json()),
                day,
                account: l.account,
                reply,
                expected,
                unpredictable,
            },
            Vec::new(),
        );
    }

    /// The barrier: every decided command's outcome event, and every account's previous day
    /// closed or announced failed.
    async fn barrier(&self, day: Date) -> Result<(), DriveError> {
        let want_outcomes: BTreeSet<Uuid> = self
            .commands
            .lock()
            .expect("the commands")
            .get(&day)
            .into_iter()
            .flatten()
            .filter(|c| c.sent.reply.as_ref().is_some_and(Reply::decided))
            .map(|c| c.sent.txn_id)
            .collect();
        let want_closed = self.opened_before(day);
        let before = day.yesterday().expect("a day after the first");
        let result = self
            .wait(day, "the barrier", || {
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
            .await;
        match result {
            Err(DriveError::Stalled { day, detail }) => {
                let missing = self.observer.record().missing_outcomes(day, &want_outcomes);
                let report = self.stall_report(day, &missing).await;
                eprintln!("the barrier of {day} stalled: {detail}\n{report}");
                Err(DriveError::Stalled {
                    day,
                    detail: format!("{detail}\n{report}"),
                })
            }
            other => other,
        }
    }

    /// What is known of each command whose outcome the barrier of `day` still misses (the
    /// first [`stall::DESCRIBED`]): the driver's attempts and the process each went to, the
    /// days the observer read an outcome of it on, the ledger's rows, and the topic's messages
    /// that name it.
    async fn stall_report(&self, day: Date, missing: &[Uuid]) -> String {
        let txns: Vec<Uuid> = missing.iter().take(stall::DESCRIBED).copied().collect();
        let mut lines = vec![format!(
            "{} commands miss their outcome on {day}; describing {}",
            missing.len(),
            txns.len()
        )];
        let (ledger, slots) = match self.admin().await {
            Ok(db) => (
                stall::ledger_view(&db, &txns).await,
                stall::slots(&db).await,
            ),
            Err(e) => (BTreeMap::new(), format!("{e:?}")),
        };
        lines.push(slots);
        let brokers = self.stack.brokers();
        let scan = txns.clone();
        let topic = tokio::task::spawn_blocking(move || stall::topic_view(&brokers, &scan))
            .await
            .map_err(|e| e.to_string())
            .and_then(|r| r);
        let commands = self.commands.lock().expect("the commands");
        for t in &txns {
            lines.push(format!("{t}:"));
            for c in commands.values().flatten().filter(|c| c.sent.txn_id == *t) {
                lines.push(format!(
                    "  sent on {} account {:?} reply {:?} expected {}",
                    c.sent.day, c.sent.account, c.sent.reply, c.sent.expected
                ));
                for a in &c.attempts {
                    lines.push(format!(
                        "  attempt at {} to {}: status {:?} discarded {} body {}",
                        a.at_ms,
                        a.url,
                        a.status,
                        a.discarded,
                        a.body.as_ref().map_or("none".into(), Value::to_string)
                    ));
                }
            }
            lines.push(format!(
                "  observer: outcomes read on {:?}",
                self.observer.record().outcome_days(*t)
            ));
            for l in ledger.get(t).into_iter().flatten() {
                lines.push(format!("  {l}"));
            }
            match &topic {
                Ok(found) => {
                    let found = found.get(t).map(Vec::as_slice).unwrap_or_default();
                    if found.is_empty() {
                        lines.push("  topic: no message names it".into());
                    }
                    for m in found {
                        lines.push(format!("  topic: {m}"));
                    }
                }
                Err(e) => lines.push(format!("  topic: {e}")),
            }
        }
        lines.join("\n")
    }

    /// After the barrier: a copy of one of account X's posting events, with the same key and
    /// version and another amount, produced onto `events` (spec, the rewritten event).
    async fn rewrite(&self, day: Date) -> Result<(), DriveError> {
        let (_, x) = self.schedule.rewrite().expect("a rewrite");
        let Some(id) = self.id(x.opening_txn) else {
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
            // closed loop at history_c outside the stair (the stair's own schedule: plan 13,
            // Task 5)
            Load::Staircase(p) => p.history_c.max(1) as usize,
        }
    }

    /// One opening: sent, and on `201` its id taken from the body and the model fed. An opening
    /// whose last attempt got `unknown` or no answer is settled by its `account_opened`, if one
    /// comes ([`Driver::settle`]).
    async fn open(&self, p: &AccountPlan, day: Date) {
        let txn = p.opening_txn;
        let body = json!({ "txn_id": txn, "transit_id": p.transit });
        let (reply, attempts) = self.send("/accounts", &body, txn).await;
        let id = match &reply {
            Some(r) if r.is_final() => attempts
                .last()
                .filter(|_| r.status == 201)
                .and_then(|a| a.body.as_ref())
                .and_then(|b| b.get("account_id"))
                .and_then(Value::as_i64),
            _ => match self.settle(day, txn).await {
                Some(kinds) if decision_of(&kinds) == Some(201) => self.observer.account_id(txn),
                _ => None,
            },
        };
        if let Some(id) = id {
            self.ids.lock().expect("the ids").insert(txn, id);
            self.feed(ModelOp::Open {
                key: txn,
                transit: p.transit,
                day,
            });
        }
        self.record(
            verify::Sent {
                txn_id: txn,
                body_key: verify::json_key(&body),
                day,
                account: None,
                reply,
                expected: ExpectedAnswer::Opened,
                unpredictable: false,
            },
            attempts,
        );
    }

    /// Waits for the outcome event of `txn`, booked on `day`, whose last attempt got `unknown`
    /// or no answer, for at most the barrier's [`STALL_LIMIT`] (sync-posting spec, "Unresolved
    /// commands feed the model"); its kinds, or `None` if none came.
    async fn settle(&self, day: Date, txn: Uuid) -> Option<Vec<OutcomeKind>> {
        let start = Instant::now();
        loop {
            if let Some(o) = self.observer.record().outcome(day, txn) {
                return Some(o.kinds.clone());
            }
            if self.observer.failure().is_some() || start.elapsed() > self.settle_limit {
                return None;
            }
            tokio::time::sleep(POLL).await;
        }
    }

    /// Feeds the model a posting decided (or settled) on `day`; the answer it predicts.
    fn feed_post(&self, key: Uuid, cmd: Cmd, day: Date) -> ExpectedAnswer {
        let txn = cmd.txn_id;
        let events = self.feed(ModelOp::Post {
            key,
            cmd,
            accepted: day,
            business: day,
        });
        events
            .iter()
            .find_map(|e| match e {
                Expected::Rejected { txn_id, reason } if *txn_id == txn => {
                    Some(ExpectedAnswer::Rejected(reason.as_str().to_string()))
                }
                _ => None,
            })
            .unwrap_or(ExpectedAnswer::Accepted)
    }

    /// One planned command for account `id`. `answered` holds the decision of the account's
    /// earlier commands today, by `txn_id`. Returns this command's decision: its final answer's
    /// status, or for one whose last attempt got `unknown` or no answer the decision its outcome
    /// event shows (`None` if none came).
    ///
    /// A deposit or withdrawal feeds the model when it is decided, and its expected answer is the
    /// model's: `200`, or `422` with the model's reason. An account the model holds flagged
    /// (its day-end failed) expects `503 account_under_repair`, and nothing is fed.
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
        let key = p.opening_txn;
        let path = format!("/accounts/{id}/{side}");
        let body = json!({
            "txn_id": c.txn_id,
            "amount": c.amount.to_string(),
            "value_date": c.value_date.to_string(),
        });
        let sent = |body: &Value, account, reply, expected, unpredictable| verify::Sent {
            txn_id: c.txn_id,
            body_key: verify::json_key(body),
            day,
            account,
            reply,
            expected,
            unpredictable,
        };
        let final_status =
            |r: &Option<Reply>| r.as_ref().filter(|r| r.is_final()).map(|r| r.status);
        // only a posting's answer depends on funds the model may have lost track of; a 400, a
        // 404 and a 409 do not
        let unpredictable = self.is_unpredictable(key);
        let status = match c.kind {
            Kind::Malformed => {
                let body = json!({
                    "txn_id": c.txn_id,
                    "amount": "not an amount",
                    "value_date": c.value_date.to_string(),
                });
                let (reply, attempts) = self.send(&path, &body, c.txn_id).await;
                let status = final_status(&reply);
                self.record(
                    sent(&body, Some(id), reply, ExpectedAnswer::Invalid, false),
                    attempts,
                );
                status
            }
            Kind::UnknownAccount => {
                let other = unknown_account(p.number);
                let (reply, attempts) = self
                    .send(&format!("/accounts/{other}/{side}"), &body, c.txn_id)
                    .await;
                let status = final_status(&reply);
                self.record(
                    sent(&body, None, reply, ExpectedAnswer::NotFound, false),
                    attempts,
                );
                status
            }
            Kind::ConflictAfterOutcome => {
                if !matches!(answered.get(&c.txn_id).copied().flatten(), Some(200 | 422)) {
                    // the first copy was not decided, so the txn_id may still be free
                    self.skip(
                        Finding::new(
                            Check::V3,
                            format!(
                                "the conflicting copy of {} not sent: its first copy was not \
                                 decided",
                                c.txn_id
                            ),
                        )
                        .day(day)
                        .account(id),
                    );
                    return Ok(None);
                }
                // the first copy's final answer recorded its outcome: this copy, another body
                // under the same txn_id, is answered 409 (sync-posting spec, "The 409 case")
                let (reply, attempts) = self.send(&path, &body, c.txn_id).await;
                let status = final_status(&reply);
                self.record(
                    sent(&body, Some(id), reply, ExpectedAnswer::Conflict, false),
                    attempts,
                );
                status
            }
            Kind::Duplicate
            | Kind::Ordinary
            | Kind::BackValued
            | Kind::OutOfWindow
            | Kind::CertainOverdraft => {
                let (reply, attempts) = self.send(&path, &body, c.txn_id).await;
                let cmd = Cmd {
                    txn_id: c.txn_id,
                    kind: match c.side {
                        Side::Deposit => ModelKind::Deposit,
                        Side::Withdrawal => ModelKind::Withdrawal,
                    },
                    amount: c.amount,
                    value_date: c.value_date,
                };
                let flagged = self.model().state(key).failed_day.is_some();
                let mut unsettled = false;
                let (expected, status) = match &reply {
                    _ if flagged => (ExpectedAnswer::UnderRepair, final_status(&reply)),
                    Some(r) if r.is_final() && r.decided() => {
                        (self.feed_post(key, cmd.clone(), day), Some(r.status))
                    }
                    // a refusal the model never predicts for a posting: V3 names it
                    Some(r) if r.is_final() => (ExpectedAnswer::Accepted, Some(r.status)),
                    _ => match self.settle(day, c.txn_id).await {
                        Some(kinds) => (self.feed_post(key, cmd.clone(), day), decision_of(&kinds)),
                        None => {
                            self.unpredictable
                                .lock()
                                .expect("the unpredictable")
                                .insert(key);
                            unsettled = true;
                            (ExpectedAnswer::Accepted, None)
                        }
                    },
                };
                self.record(
                    sent(&body, Some(id), reply, expected.clone(), unpredictable),
                    attempts,
                );
                if c.kind == Kind::Duplicate {
                    // the same txn_id and body again: the same final answer, one outcome
                    let (again, attempts) = self.send(&path, &body, c.txn_id).await;
                    let (expected, status) = match &again {
                        // the first copy's answer was lost and no event came: this copy's
                        // decided answer settles the command, so the model is fed from it
                        Some(r) if unsettled && r.is_final() && r.decided() => {
                            self.unpredictable
                                .lock()
                                .expect("the unpredictable")
                                .remove(&key);
                            (self.feed_post(key, cmd.clone(), day), Some(r.status))
                        }
                        _ => (expected, status),
                    };
                    self.record(
                        sent(&body, Some(id), again, expected, unpredictable),
                        attempts,
                    );
                    return Ok(status);
                }
                status
            }
        };
        Ok(status)
    }
}

/// `ledger_entry`'s live rows as the statistics count them (`pg_stat_user_tables`): instant, no
/// scan; `None` when it cannot be read.
async fn ledger_rows_estimate(admin: &tokio_postgres::Client) -> Option<i64> {
    admin
        .query_one(
            "SELECT sum(n_live_tup)::bigint FROM pg_stat_user_tables WHERE relname = 'ledger_entry'",
            &[],
        )
        .await
        .ok()
        .and_then(|r| r.get::<_, Option<i64>>(0))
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
            Load::Closed { .. } | Load::Staircase(_) => None,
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
        // a command answered 200 at once; one answered 503, then not at all, then 200; a 409
        a.add(Some(200), 1);
        a.add(Some(503), 1);
        a.add(None, 2);
        a.add(Some(200), 3);
        a.add(Some(409), 1);
        let (by_status, resends) = a.counts();
        let expected: BTreeMap<String, u64> = [("200", 2), ("409", 1), ("503", 1), ("none", 1)]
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

    #[test]
    fn a_stair_error_is_a_send_left_without_a_final_answer() {
        // a final 400, 404 or 409 is what the generator meant: no error
        assert!(!stair_error_of(Some(400), true));
        assert!(!stair_error_of(Some(409), true));
        assert!(!stair_error_of(Some(200), true));
        // no answer, or a 503 at the resend limit
        assert!(stair_error_of(None, false));
        assert!(stair_error_of(Some(503), false));
    }

    #[test]
    fn a_slot_is_due_at_its_offset_from_the_stairs_start() {
        let plan = StairPlan {
            start: 100.0,
            step: 100.0,
            steps: 2,
            step_secs: 20,
            warmup_secs: 0,
            history_c: 4,
        };
        let start = Instant::now();
        let run = Run::new();
        let slots = StairSlots {
            plan: &plan,
            start,
            start_ms: 1_000_000,
            seqs: &[0, 2_001],
            control: &run,
        };
        let a = slots.slot(0, None);
        assert_eq!((a.due, a.due_ms), (start, 1_000_000));
        // seq 2,001: step 1's second slot, 20 s + 5 ms in
        let b = slots.slot(1, Some(1_000_100));
        assert_eq!(b.due, start + Duration::from_micros(20_005_000));
        assert_eq!(b.due_ms, 1_020_005);
        assert_eq!(b.prev_answered_ms, Some(1_000_100));
    }

    /// The driver against a fake command API (sync-posting spec, "Sending"): an in-process axum
    /// server behind a test stack that supplies only the intake URL, and a detached observer
    /// the fake feeds with the outcome events a ledger would publish.
    mod contract {
        use axum::extract::State;
        use axum::http::{StatusCode, Uri};
        use axum::response::IntoResponse;
        use futures::future::BoxFuture;
        use object_store::ObjectStore;
        use rust_decimal::Decimal;
        use sha2::{Digest, Sha256};

        use super::*;
        use crate::generate::{Kind, Planned, Side};
        use crate::stack::{Faults, MongoUris};
        use crate::verify::{ExpectedAnswer, UNRESOLVED};

        const PROFILE: &str = r#"
name = "drive-test"
stack = "local"
seed = 20270129
accounts = 2
commands_per_day = 1
first_day = "2027-02-01"
last_day = "2027-02-02"
faults = "none"
drain_timeout_secs = 60

[[transits]]
id = 1
zone = "America/Toronto"

[load]
kind = "closed"
c = 1
"#;

        /// The account id the fake ledger gives every opening.
        const ID: i64 = 7;

        struct TestStack {
            url: String,
        }

        impl Stack for TestStack {
            fn kind(&self) -> StackKind {
                StackKind::Local
            }
            fn intake_url(&self) -> String {
                self.url.clone()
            }
            fn operator_url(&self) -> String {
                unimplemented!()
            }
            fn operator_token(&self) -> String {
                unimplemented!()
            }
            fn admin_db_url(&self) -> String {
                unimplemented!()
            }
            fn repair_db_url(&self) -> String {
                unimplemented!()
            }
            fn gl_db_url(&self) -> String {
                unimplemented!()
            }
            fn brokers(&self) -> String {
                unimplemented!()
            }
            fn objects(&self, _: &str) -> Arc<dyn ObjectStore> {
                unimplemented!()
            }
            fn products_dir(&self) -> std::path::PathBuf {
                unimplemented!()
            }
            fn mongo(&self) -> MongoUris {
                unimplemented!()
            }
            fn consumer_failures(&self) -> BoxFuture<'_, Vec<String>> {
                unimplemented!()
            }
            fn faults(&self) -> &dyn Faults {
                unimplemented!()
            }
        }

        /// What the fake answers one attempt: a status, a body, and the outcome event it
        /// publishes (its type and reason), if any.
        struct Fake {
            status: u16,
            body: Value,
            event: Option<(&'static str, Option<&'static str>)>,
        }

        /// The fake's answer to attempt `n` (1 for the first) of a request to `path`.
        type Script = Arc<dyn Fn(&str, &Value, u32) -> Fake + Send + Sync>;

        struct Ledger {
            script: Script,
            observer: Arc<Observer>,
            day: Date,
            /// Every request, as received.
            requests: Mutex<Vec<(String, Value)>>,
            attempts: Mutex<HashMap<String, u32>>,
            /// The account's chain: its last version and that version's hash.
            chain: Mutex<(i64, Option<String>)>,
        }

        impl Ledger {
            fn publish(&self, txn: &Value, (event_type, reason): (&str, Option<&str>)) {
                let mut chain = self.chain.lock().unwrap();
                let version = chain.0 + 1;
                let bytes = json!({
                    "event_type": event_type, "account_id": ID, "transit_id": 1,
                    "version": version, "booking_date": self.day.to_string(),
                    "prev_hash": chain.1, "txn_id": txn, "reason": reason,
                })
                .to_string()
                .into_bytes();
                *chain = (version, Some(crate::observe::hex(&Sha256::digest(&bytes))));
                self.observer.record().ingest(&bytes, Some(now_ms()));
            }
        }

        async fn answer(
            State(l): State<Arc<Ledger>>,
            uri: Uri,
            axum::Json(body): axum::Json<Value>,
        ) -> impl IntoResponse {
            let path = uri.path().to_string();
            l.requests
                .lock()
                .unwrap()
                .push((path.clone(), body.clone()));
            let n = {
                let mut a = l.attempts.lock().unwrap();
                let n = a.entry(body["txn_id"].to_string()).or_default();
                *n += 1;
                *n
            };
            let f = (l.script)(&path, &body, n);
            if let Some(e) = f.event {
                l.publish(&body["txn_id"], e);
            }
            (StatusCode::from_u16(f.status).unwrap(), axum::Json(f.body))
        }

        struct Harness {
            driver: Driver,
            ledger: Arc<Ledger>,
            day: Date,
        }

        async fn start(script: Script) -> Harness {
            let profile = Profile::parse(PROFILE).unwrap();
            let day = profile.first_day;
            let observer = Arc::new(Observer::detached());
            let ledger = Arc::new(Ledger {
                script,
                observer: observer.clone(),
                day,
                requests: Mutex::new(Vec::new()),
                attempts: Mutex::new(HashMap::new()),
                chain: Mutex::new((0, None)),
            });
            let app = axum::Router::new()
                .fallback(answer)
                .with_state(ledger.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(async move { axum::serve(listener, app).await });
            let stack = Arc::new(TestStack { url });
            let mut driver = Driver::new(profile, stack, observer, Model::new())
                .with_resend_limit(Duration::from_secs(2));
            driver.settle_limit = Duration::from_millis(300);
            Harness {
                driver,
                ledger,
                day,
            }
        }

        fn opened() -> Fake {
            Fake {
                status: 201,
                body: json!({ "status": "opened", "account_id": ID, "opened_on": "2027-02-01" }),
                event: Some(("account_opened", None)),
            }
        }

        fn accepted(event_type: &'static str) -> Fake {
            Fake {
                status: 200,
                body: json!({ "status": "accepted", "booking_date": "2027-02-01",
                              "value_date": "2027-02-01", "version": 2 }),
                event: Some((event_type, None)),
            }
        }

        fn unknown() -> Fake {
            Fake {
                status: 503,
                body: json!({ "status": "unknown", "problems": ["the deadline passed"] }),
                event: None,
            }
        }

        fn planned(side: Side, amount: i64, day: Date) -> Planned {
            Planned {
                kind: Kind::Ordinary,
                txn_id: Uuid::now_v7(),
                side,
                amount: Decimal::new(amount, 0),
                value_date: day,
            }
        }

        fn body(txn: Uuid) -> Value {
            json!({ "txn_id": txn, "amount": "1.00", "value_date": "2027-02-01" })
        }

        #[tokio::test]
        async fn a_422_is_final() {
            let h = start(Arc::new(|_, _, _| Fake {
                status: 422,
                body: json!({ "status": "rejected", "reason": "insufficient_funds",
                              "rule": "non_negative_balance", "version": 3 }),
                event: None,
            }))
            .await;
            let txn = Uuid::now_v7();
            let (reply, attempts) = h
                .driver
                .send("/accounts/7/withdrawals", &body(txn), txn)
                .await;
            assert_eq!(attempts.len(), 1, "{attempts:?}");
            let reply = reply.unwrap();
            assert_eq!(reply.status, 422);
            assert_eq!(reply.reason.as_deref(), Some("insufficient_funds"));
            assert_eq!(
                attempts[0].body.as_ref().unwrap()["rule"],
                "non_negative_balance"
            );
        }

        #[tokio::test]
        async fn a_503_account_under_repair_is_final() {
            let h = start(Arc::new(|_, _, _| Fake {
                status: 503,
                body: json!({ "status": "account_under_repair", "day": "2027-01-31" }),
                event: None,
            }))
            .await;
            let txn = Uuid::now_v7();
            let (reply, attempts) = h.driver.send("/accounts/7/deposits", &body(txn), txn).await;
            assert_eq!(attempts.len(), 1, "{attempts:?}");
            assert_eq!(
                reply.unwrap().label.as_deref(),
                Some("account_under_repair")
            );
        }

        #[tokio::test]
        async fn a_503_unknown_is_resent_with_the_same_body() {
            let h = start(Arc::new(|_, _, n| {
                if n < 3 {
                    unknown()
                } else {
                    accepted("deposited")
                }
            }))
            .await;
            let txn = Uuid::now_v7();
            let sent = body(txn);
            let (reply, attempts) = h.driver.send("/accounts/7/deposits", &sent, txn).await;
            assert_eq!(attempts.len(), 3, "{attempts:?}");
            assert_eq!(reply.unwrap().status, 200);
            let requests = h.ledger.requests.lock().unwrap();
            assert_eq!(requests.len(), 3);
            assert!(requests.iter().all(|(_, b)| *b == sent), "{requests:?}");
        }

        #[tokio::test]
        async fn ids_come_from_the_201_bodies() {
            // the fake publishes nothing: the id is the answer's alone
            let h = start(Arc::new(|_, _, _| Fake {
                event: None,
                ..opened()
            }))
            .await;
            let p = h.driver.plans[0].clone();
            h.driver.open(&p, h.day).await;
            assert_eq!(h.driver.id(p.opening_txn), Some(ID));
            assert!(h.driver.holds(p.opening_txn));
            assert_eq!(h.driver.observer.account_id(p.opening_txn), None);
            assert_eq!(h.driver.decided.load(Ordering::SeqCst), 1);
        }

        /// The script of the two tests below: the opening and the withdrawal decided at once,
        /// the deposit `unknown` at every attempt, booked or not.
        fn deposit_unknown(booked: bool) -> Script {
            Arc::new(move |path, _, n| {
                if path == "/accounts" {
                    opened()
                } else if path.ends_with("/deposits") {
                    Fake {
                        event: (booked && n == 1).then_some(("deposited", None)),
                        ..unknown()
                    }
                } else {
                    accepted("withdrawn")
                }
            })
        }

        /// The V3 rule's driver half: a deposit unresolved at its last attempt but booked (its
        /// event appears) is fed to the model, so the withdrawal after it is predicted accepted;
        /// one `unresolved`, no other finding.
        #[tokio::test]
        async fn a_deposit_unresolved_but_booked_is_fed_and_the_next_withdrawal_predicted_with_it()
        {
            let h = start(deposit_unknown(true)).await;
            let p = h.driver.plans[0].clone();
            h.driver.open(&p, h.day).await;
            let none = HashMap::new();
            let deposit = planned(Side::Deposit, 100, h.day);
            let withdrawal = planned(Side::Withdrawal, 60, h.day);
            assert_eq!(
                h.driver
                    .command(&p, ID, h.day, &deposit, &none)
                    .await
                    .unwrap(),
                Some(200),
                "settled from its event"
            );
            assert_eq!(
                h.driver
                    .command(&p, ID, h.day, &withdrawal, &none)
                    .await
                    .unwrap(),
                Some(200)
            );
            assert_eq!(h.driver.model().balance(p.opening_txn), Decimal::new(40, 0));
            let commands = h.driver.commands.lock().unwrap()[&h.day].clone();
            let w = commands
                .iter()
                .find(|c| c.sent.txn_id == withdrawal.txn_id)
                .unwrap();
            assert_eq!(w.sent.expected, ExpectedAnswer::Accepted);
            assert!(!w.sent.unpredictable);
            let found = h.driver.verify_outcomes(h.day);
            assert_eq!(found.len(), 1, "{found:#?}");
            assert!(found[0].detail.starts_with(UNRESOLVED), "{found:#?}");
            assert!(found[0].detail.contains(&deposit.txn_id.to_string()));
        }

        /// No event within the bound: the model is fed nothing, the account's later commands
        /// are unpredictable, and the lost answer is one `unresolved`, nothing else.
        #[tokio::test]
        async fn an_unresolved_command_without_an_event_makes_the_later_ones_unpredictable() {
            let h = start(deposit_unknown(false)).await;
            let p = h.driver.plans[0].clone();
            h.driver.open(&p, h.day).await;
            let none = HashMap::new();
            let deposit = planned(Side::Deposit, 100, h.day);
            let withdrawal = planned(Side::Withdrawal, 60, h.day);
            assert_eq!(
                h.driver
                    .command(&p, ID, h.day, &deposit, &none)
                    .await
                    .unwrap(),
                None
            );
            h.driver
                .command(&p, ID, h.day, &withdrawal, &none)
                .await
                .unwrap();
            let commands = h.driver.commands.lock().unwrap()[&h.day].clone();
            let w = commands
                .iter()
                .find(|c| c.sent.txn_id == withdrawal.txn_id)
                .unwrap();
            assert!(w.sent.unpredictable);
            let found = h.driver.verify_outcomes(h.day);
            assert_eq!(found.len(), 1, "{found:#?}");
            assert!(found[0].detail.starts_with(UNRESOLVED), "{found:#?}");
        }

        /// A `Duplicate` whose first copy's answer is lost with no event: the second copy's
        /// decided answer settles the command. The model is fed from it, its expected answer
        /// is the model's (here a `422`, not the placeholder `Accepted`), and the one lost
        /// answer is one `unresolved`, nothing else.
        #[tokio::test]
        async fn a_duplicate_after_a_lost_answer_is_settled_by_its_second_copy() {
            let mut h = start(Arc::new(|path, _, n| {
                if path == "/accounts" {
                    opened()
                } else if n == 1 {
                    unknown()
                } else {
                    Fake {
                        status: 422,
                        body: json!({ "status": "rejected", "reason": "insufficient_funds",
                                      "rule": "non_negative_balance", "version": 3 }),
                        event: Some(("transaction_rejected", Some("insufficient_funds"))),
                    }
                }
            }))
            .await;
            // one attempt per copy: the first copy is the fake's attempt 1, the second its 2
            h.driver = h.driver.with_resend_limit(Duration::ZERO);
            let p = h.driver.plans[0].clone();
            h.driver.open(&p, h.day).await;
            let none = HashMap::new();
            let mut dup = planned(Side::Withdrawal, 1_000_000_000, h.day);
            dup.kind = Kind::Duplicate;
            h.driver.command(&p, ID, h.day, &dup, &none).await.unwrap();
            let commands = h.driver.commands.lock().unwrap()[&h.day].clone();
            let copies: Vec<_> = commands
                .iter()
                .filter(|c| c.sent.txn_id == dup.txn_id)
                .collect();
            assert_eq!(copies.len(), 2);
            assert_eq!(
                copies[1].sent.expected,
                ExpectedAnswer::Rejected("insufficient_funds".to_string())
            );
            assert!(!h.driver.is_unpredictable(p.opening_txn));
            let found = h.driver.verify_outcomes(h.day);
            assert_eq!(found.len(), 1, "{found:#?}");
            assert!(found[0].detail.starts_with(UNRESOLVED), "{found:#?}");
        }

        /// After a lost answer the account's postings are unpredictable, but a `400`, a `404` and
        /// a `409` do not depend on the model: their commands are not flagged.
        #[tokio::test]
        async fn only_postings_are_unpredictable_after_a_lost_answer() {
            let h = start(deposit_unknown(false)).await;
            let p = h.driver.plans[0].clone();
            h.driver.open(&p, h.day).await;
            let none = HashMap::new();
            let deposit = planned(Side::Deposit, 100, h.day);
            h.driver
                .command(&p, ID, h.day, &deposit, &none)
                .await
                .unwrap();
            assert!(h.driver.is_unpredictable(p.opening_txn));
            let mut malformed = planned(Side::Deposit, 1, h.day);
            malformed.kind = Kind::Malformed;
            let mut unknown_account = planned(Side::Deposit, 1, h.day);
            unknown_account.kind = Kind::UnknownAccount;
            for c in [&malformed, &unknown_account] {
                h.driver.command(&p, ID, h.day, c, &none).await.unwrap();
            }
            let commands = h.driver.commands.lock().unwrap()[&h.day].clone();
            for c in [&malformed, &unknown_account] {
                let r = commands.iter().find(|r| r.sent.txn_id == c.txn_id).unwrap();
                assert!(!r.sent.unpredictable, "{:?}", c.kind);
            }
        }

        fn one_step() -> StairPlan {
            StairPlan {
                start: 100.0,
                step: 100.0,
                steps: 1,
                step_secs: 20,
                warmup_secs: 0,
                history_c: 1,
            }
        }

        /// A stair on `h`'s driver from `start_ms`.
        fn stair(h: &Harness, start_ms: i64) -> Arc<Measure> {
            let m = Arc::new(Measure::default());
            m.stair(one_step(), start_ms);
            *h.driver.measure.lock().unwrap() = Some(m.clone());
            m
        }

        fn slot(due: Instant, due_ms: i64, prev: Option<i64>) -> Slot {
            Slot {
                due,
                due_ms,
                prev_answered_ms: prev,
                sent: Cell::new(false),
                decided: Cell::new(false),
                errored: Cell::new(false),
            }
        }

        #[tokio::test]
        async fn a_stair_command_waits_for_its_slot_and_counts_once_in_its_step() {
            let h = start(Arc::new(|_, _, _| accepted("deposited"))).await;
            let start_ms = now_ms();
            let m = stair(&h, start_ms);
            let txn = Uuid::now_v7();
            let due = Instant::now() + Duration::from_millis(300);
            let path = "/accounts/7/deposits";
            let attempts = SLOT
                .scope(slot(due, start_ms + 300, None), async {
                    let (_, attempts) = h.driver.send(path, &body(txn), txn).await;
                    // a duplicate's second copy: the same slot, not counted again
                    h.driver.send(path, &body(txn), txn).await;
                    attempts
                })
                .await;
            assert!(attempts[0].at_ms >= start_ms + 300, "{attempts:?}");
            let s = m.staircase(now_ms()).unwrap();
            let step = &s.steps[0];
            assert_eq!(step.latency_ms.count, 1, "{step:?}");
            assert_eq!(step.errors, 0);
            assert_eq!(step.order_late_share, Some(0.0));
            assert_eq!(step.driver_late_share, Some(0.0));
            // outside a slot, a send feeds no step
            h.driver.send(path, &body(Uuid::now_v7()), txn).await;
            assert_eq!(m.staircase(now_ms()).unwrap().steps[0].latency_ms.count, 1);
        }

        #[tokio::test]
        async fn a_late_slot_is_late_by_its_cause() {
            let h = start(Arc::new(|_, _, _| accepted("deposited"))).await;
            let start_ms = now_ms() - 2_000;
            let m = stair(&h, start_ms);
            let path = "/accounts/7/deposits";
            let now = Instant::now();
            // a second late: the account's previous command answered after this one's slot
            let (due_ms, txn) = (start_ms + 1_000, Uuid::now_v7());
            SLOT.scope(slot(now, due_ms, Some(due_ms + 10)), async {
                h.driver.send(path, &body(txn), txn).await
            })
            .await;
            // late with the previous command answered in time: the driver's
            let txn = Uuid::now_v7();
            SLOT.scope(slot(now, due_ms, Some(due_ms - 10)), async {
                h.driver.send(path, &body(txn), txn).await
            })
            .await;
            let step = &m.staircase(now_ms()).unwrap().steps[0];
            assert_eq!(step.order_late_share, Some(0.5));
            assert_eq!(step.driver_late_share, Some(0.5));
        }

        #[tokio::test]
        async fn a_stop_ends_a_wait_for_a_stair_slot_at_once() {
            let (run, plan, seqs) = (Run::new(), one_step(), [0u64]);
            let slots = StairSlots {
                plan: &plan,
                start: Instant::now(),
                start_ms: now_ms(),
                seqs: &seqs,
                control: &run,
            };
            // a slot that has come is reached
            assert!(
                slots
                    .reach(Instant::now() + Duration::from_millis(20))
                    .await
            );
            // a far slot gives way to a stop, well before it comes
            let t = Instant::now();
            let stop = async {
                tokio::time::sleep(Duration::from_millis(150)).await;
                run.stop();
            };
            let (reached, ()) = tokio::join!(slots.reach(t + Duration::from_secs(60)), stop);
            assert!(!reached);
            assert!(t.elapsed() < Duration::from_secs(1), "{:?}", t.elapsed());
            // once stopped, even a slot that has come is not sent
            assert!(!slots.reach(Instant::now()).await);
        }

        #[tokio::test]
        async fn a_wait_for_the_in_flight_cap_is_latency_not_the_drivers_lateness() {
            let h = start(Arc::new(|_, _, _| accepted("deposited"))).await;
            let start_ms = now_ms();
            let m = stair(&h, start_ms);
            // the cap is full: every permit is held for 300 ms
            let held = h
                .driver
                .stair_permits
                .acquire_many(STAIR_MAX_IN_FLIGHT as u32)
                .await
                .unwrap();
            let release = async move {
                tokio::time::sleep(Duration::from_millis(300)).await;
                drop(held);
            };
            let txn = Uuid::now_v7();
            let send = SLOT.scope(slot(Instant::now(), now_ms(), Some(start_ms - 10)), async {
                h.driver.send("/accounts/7/deposits", &body(txn), txn).await
            });
            tokio::join!(send, release);
            let step = &m.staircase(now_ms()).unwrap().steps[0];
            assert_eq!(step.driver_late_share, Some(0.0));
            assert_eq!(step.order_late_share, Some(0.0));
            assert!(!step.driver_lag);
            assert!(step.latency_ms.p50 >= 290.0, "{:?}", step.latency_ms);
        }

        #[tokio::test]
        async fn a_stair_command_never_answered_finally_is_an_error() {
            let h = start(Arc::new(|_, _, _| unknown())).await;
            let start_ms = now_ms();
            let m = stair(&h, start_ms);
            let txn = Uuid::now_v7();
            let path = "/accounts/7/deposits";
            SLOT.scope(slot(Instant::now(), start_ms, None), async {
                h.driver.send(path, &body(txn), txn).await
            })
            .await;
            let step = &m.staircase(now_ms()).unwrap().steps[0];
            assert_eq!((step.errors, step.latency_ms.count), (1, 0));
        }
    }
}
