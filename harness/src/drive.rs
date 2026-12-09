//! Runs a profile (spec, "Driving a run"): the clock, the HTTP commands with resend, the day
//! barrier and the last day, feeding the reference model in the order the queue receives each
//! account's commands, and V1 to V3 at the barriers.
//!
//! After the last day the driver drains (every consumer's output for every (transit, day), or
//! a liveness finding after the profile's `drain_timeout`), reads the outputs and runs V4 to V9.
//!
//! Task 7 adds the fault schedule's steps and Task 8 the measurements and the control API; here
//! [`RunControl`] has a state and a stop only, and the schedule has no fault.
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

use crate::faults::Schedule;
use crate::generate::{AccountPlan, Generator, Kind, Planned, Side};
use crate::observe::{Observer, Seen};
use crate::outputs::{self, Outputs};
use crate::profile::{Load, Profile};
use crate::stack::{ARCHIVE_BUCKET, Stack};
use crate::verify::{self, Check, Finding};

/// How long a command is sent again before it counts as unanswered (spec, M4's rule: longer
/// than a service restart).
pub const RESEND_LIMIT: Duration = Duration::from_secs(120);
/// One attempt's timeout.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const FIRST_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(2);
/// How long a wait (the barrier, an opening, an outcome) may go without progress.
pub const STALL_LIMIT: Duration = Duration::from_secs(120);
const POLL: Duration = Duration::from_millis(50);
/// The workers of an open-loop run.
const OPEN_LOOP_WORKERS: usize = 256;

/// Where a run is (the control API's `Status.state`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunState {
    Preparing,
    Running,
    Draining,
    Verifying,
    Passed,
    Failed,
    Stopped,
}

impl RunState {
    pub fn ended(self) -> bool {
        matches!(
            self,
            RunState::Passed | RunState::Failed | RunState::Stopped
        )
    }
}

/// The run's state and its stop. Task 8 adds the snapshots and the phase.
pub struct RunControl {
    state: Mutex<RunState>,
    day: Mutex<Option<Date>>,
    stop: AtomicBool,
}

impl Default for RunControl {
    fn default() -> Self {
        RunControl::new()
    }
}

impl RunControl {
    pub fn new() -> RunControl {
        RunControl {
            state: Mutex::new(RunState::Preparing),
            day: Mutex::new(None),
            stop: AtomicBool::new(false),
        }
    }

    pub fn state(&self) -> RunState {
        *self.state.lock().expect("the run state")
    }

    pub fn day(&self) -> Option<Date> {
        *self.day.lock().expect("the run day")
    }

    /// Ends the run after its current step, as `stopped`.
    pub fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
    }

    pub fn stopped(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }

    fn set(&self, state: RunState) {
        *self.state.lock().expect("the run state") = state;
    }

    fn set_day(&self, day: Date) {
        *self.day.lock().expect("the run day") = Some(day);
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
    /// The server answered, and the hook discarded the answer.
    pub discarded: bool,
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
    /// What V4 to V9 read, when the driver keeps the events ([`Driver::keep_events`]).
    pub outputs: Option<Outputs>,
}

impl RunOutcome {
    pub fn unexpected(&self) -> Vec<&Finding> {
        self.findings.iter().filter(|f| !f.expected).collect()
    }
}

/// Why a stack is not fresh (Global Constraints): the clock is set, a transit exists, or the
/// archive bucket is not empty. Empty when it is fresh. The CLI and the control API share it.
pub async fn freshness(stack: &dyn Stack) -> Result<Vec<String>, String> {
    let c = ledger::db::connect(&stack.admin_db_url())
        .await
        .map_err(|e| format!("the ledger's database: {e}"))?;
    let mut reasons = Vec::new();
    match ledger::clock::now(&c, ledger::clock::Clock::Simulated).await {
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

pub struct Driver {
    profile: Profile,
    generator: Generator,
    plans: Vec<AccountPlan>,
    stack: Arc<dyn Stack>,
    observer: Arc<Observer>,
    schedule: Schedule,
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
    http: reqwest::Client,
    hook: Option<Arc<dyn AnswerHook>>,
    keep_events: bool,
    keep_log: bool,
    /// Open loop: when the next command may start.
    next_slot: tokio::sync::Mutex<Instant>,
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
        let schedule = Schedule::new(&profile);
        let opened = model.accounts().collect();
        Driver {
            profile,
            generator,
            plans,
            stack,
            observer,
            schedule,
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
            http: reqwest::Client::new(),
            hook: None,
            keep_events: false,
            keep_log: false,
            next_slot: tokio::sync::Mutex::new(Instant::now()),
        }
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

    fn record(&self, sent: verify::Sent, attempts: Vec<Answer>) {
        self.sent.fetch_add(1, Ordering::SeqCst);
        if sent.status == Some(202) {
            self.accepted.fetch_add(1, Ordering::SeqCst);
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

    fn skip(&self, f: Finding) {
        self.skipped.lock().expect("the skipped").push(f);
    }

    /// POSTs `body` to `path` on the command API until it is answered `202`, `400`, `404` or
    /// `409`, resending the same body after a transport error, a timeout, a `5xx` or a `429`,
    /// for at most [`RESEND_LIMIT`]. Another `4xx` is final too (V3 then names it). The last
    /// answer counts; `None` if none came. The service's address is read on each attempt, so a
    /// restarted service is found.
    pub async fn send(&self, path: &str, body: &Value, txn_id: Uuid) -> (Option<u16>, Vec<Answer>) {
        if let Load::Open { rate } = self.profile.load {
            let wait = {
                let mut slot = self.next_slot.lock().await;
                let now = Instant::now();
                let at = (*slot).max(now);
                *slot = at + Duration::from_secs_f64(1.0 / rate);
                at - now
            };
            tokio::time::sleep(wait).await;
        }
        let start = Instant::now();
        let mut backoff = FIRST_BACKOFF;
        let mut answers = Vec::new();
        loop {
            let url = format!("{}{path}", self.stack.intake_url());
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
            answers.push(Answer { status, discarded });
            let again = |s: u16| s == 429 || (500..600).contains(&s);
            if let Some(s) = status.filter(|s| !discarded && !again(*s)) {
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
        ledger::db::connect(&self.stack.admin_db_url())
            .await
            .map_err(|e| DriveError::Setup(format!("the admin connection: {e}")))
    }

    async fn set_clock(&self, c: &tokio_postgres::Client, day: Date) -> Result<(), DriveError> {
        ledger::clock::set(c, noon(day))
            .await
            .map_err(|e| DriveError::Setup(format!("the clock to {day}: {e}")))
    }

    /// Waits until `check` returns nothing missing; fails once the number missing has not fallen
    /// for [`STALL_LIMIT`], or at once if the observer has stopped.
    async fn wait<F>(&self, day: Date, what: &str, mut check: F) -> Result<(), DriveError>
    where
        F: FnMut() -> Vec<String>,
    {
        let mut best = usize::MAX;
        let mut since = Instant::now();
        loop {
            if let Some(e) = self.observer.failure() {
                return Err(DriveError::Observer(e));
            }
            let missing = check();
            if missing.is_empty() {
                return Ok(());
            }
            if missing.len() < best {
                best = missing.len();
                since = Instant::now();
            } else if since.elapsed() > STALL_LIMIT {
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
            if let Ok(r) = self.http.get(url).timeout(REQUEST_TIMEOUT).send().await {
                if r.status() == 200 {
                    return Ok(());
                }
            }
            if start.elapsed() > STALL_LIMIT {
                return Err(DriveError::Setup("the service is not healthy".into()));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Runs the profile on a fresh stack. On an error the run ends `failed`.
    pub async fn run(&self, control: &RunControl) -> Result<RunOutcome, DriveError> {
        let r = self.run_steps(control).await;
        if r.is_err() {
            control.set(RunState::Failed);
        }
        r
    }

    async fn run_steps(&self, control: &RunControl) -> Result<RunOutcome, DriveError> {
        control.set(RunState::Preparing);
        let reasons = freshness(self.stack.as_ref())
            .await
            .map_err(DriveError::Setup)?;
        if !reasons.is_empty() {
            return Err(DriveError::StackNotFresh(reasons));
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
                break;
            }
            control.set_day(day);
            self.day(&admin, day).await?;
            barriers.push(day);
            if day > first {
                // V1 to V3 at the barrier: booking day D − 1 is complete once D's barrier passed
                let booking = day.yesterday().expect("a day after the first");
                findings.extend(self.verify_day(booking, &mut recorded));
            }
            day += 1.day();
        }

        let mut last_closed = false;
        if !stopped {
            // the last day: the clock moves once more, and every account closes the last day
            control.set(RunState::Draining);
            let after = last + 1.day();
            control.set_day(after);
            self.set_clock(&admin, after).await?;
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
            findings.extend(self.verify_day(last, &mut recorded));
            findings.extend(self.verify_day(after, &mut recorded));
            findings.extend(
                outputs::drain(
                    self.stack.as_ref(),
                    &self.observer,
                    &self.transits(),
                    first,
                    last,
                    self.profile.drain_timeout,
                )
                .await,
            );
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
            findings.extend(self.verify_outcomes(d));
        }
        findings.extend(std::mem::take(
            &mut *self.skipped.lock().expect("the skipped"),
        ));
        findings.extend(self.queue_empty(&admin).await);
        findings.extend(self.observer.take_findings());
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
                };
                findings.extend(verify::outputs(&scope, &read));
            }
            if self.keep_events {
                kept = Some(read);
            }
        }
        let queued: i64 = admin
            .query_one(
                "SELECT total_messages FROM pgmq.metrics($1)",
                &[&intake::db::QUEUE],
            )
            .await
            .map_err(|e| DriveError::Setup(format!("pgmq.metrics: {e}")))?
            .get(0);
        self.schedule.allowed().mark(&mut findings);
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
            outputs: kept,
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

    /// V3 for the commands sent on `day`, with the outcome events booked on it.
    // Task 7: a parked command is booked on its retry day; its V3 moves there.
    fn verify_outcomes(&self, day: Date) -> Vec<Finding> {
        let commands = self
            .commands
            .lock()
            .expect("the commands")
            .remove(&day)
            .unwrap_or_default();
        let outcomes = self.observer.record().take_outcomes(day);
        let counts: HashMap<Uuid, u32> = outcomes.iter().map(|(t, o)| (*t, o.count)).collect();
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
    /// command after midnight roll the ledger (index item 5).
    fn roll_model(&self, day: Date) {
        let due: Vec<Uuid> = {
            let m = self.model.lock().expect("the model");
            m.accounts()
                .filter(|k| m.state(*k).open_day < day)
                .collect()
        };
        for key in due {
            self.feed(ModelOp::Roll {
                key,
                to: day,
                booking: Booking::OwnDay,
            });
        }
    }

    /// One simulated day: the clock, the openings, the commands, the barrier.
    async fn day(&self, admin: &tokio_postgres::Client, day: Date) -> Result<(), DriveError> {
        self.set_clock(admin, day).await?;
        self.roll_model(day);

        // openings, then the ids of those accepted, from `account_opened`
        let opening: Vec<&AccountPlan> = self.plans.iter().filter(|p| p.open_day == day).collect();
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

        // each account's commands in order, many accounts at once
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
                (p, cmds)
            })
            .filter(|(_, cmds)| !cmds.is_empty())
            .collect();
        let failed = Mutex::new(None);
        futures::stream::iter(accounts)
            .for_each_concurrent(workers, |(p, cmds)| {
                let failed = &failed;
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
                                    "{} commands for account number {} not sent: its opening \
                                     {} was not accepted",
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
                }
            })
            .await;
        if let Some(e) = failed.into_inner().expect("the failure") {
            return Err(e);
        }

        // the barrier: every accepted command's outcome, and every account's previous day closed
        let parked = self.schedule.parked(day);
        let want_outcomes: BTreeSet<Uuid> = self
            .commands
            .lock()
            .expect("the commands")
            .get(&day)
            .into_iter()
            .flatten()
            .filter(|c| c.sent.outcome && c.sent.status == Some(202))
            .map(|c| c.sent.txn_id)
            .filter(|t| !parked.contains(t))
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
                if status == Some(202) {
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
