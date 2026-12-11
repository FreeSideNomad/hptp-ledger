//! One pass of recon by query (spec "The pass", plan 9b "The pass"), in steps the tests can call
//! one at a time: `due_days`, `day_end_step`, `gl_step`, `readstore_step` and `confirm`. Also
//! the `check` command's one-day run, which reads and compares the same way and writes nothing.
//!
//! A pass works on at most one day per transit: its oldest due day. A backlog (a first start
//! with `GL_FIRST_DAY` far back, a restart after an outage) is caught up one day per transit per
//! pass, so the memory a pass holds is bounded by one day of each transit.
//!
//! What a pass holds in memory, all lost on restart: the settle and overdue timers (in process
//! time, from an [`Elapsed`] clock), each transit's first opening, the objects already written,
//! and per transit the ledger's chunks and the read store's documents of the day it works on,
//! while that day lacks an object.
//!
//! An error is confined to its transit: an unknown product or shape, a read-store document
//! recon cannot read, or a failed read stops that transit's work for the pass. It is logged and
//! held under the cause `error`, so the overdue log names it; the holds found before it are
//! kept, and the other transits go on. A GL error holds only `checks-gl`: the day's `day-end`
//! and `checks-readstore` go on. A reader whose connection is gone is connected again on the
//! next pass. Only the lock's loss ends the pass with an error. No error writes an object or
//! leaves state the next pass cannot start from.
use crate::compare::{
    self, ReadstoreInputs, ReadstoreOutcome, gl_check, position_candidates, readstore_check,
};
use crate::error::ReconError;
use crate::gl::GlReader;
use crate::ledger::{LedgerChunk, LedgerReader, Products};
use crate::lock::Lock;
use crate::objects::{DayEnd, GlCheck, Object, ReadstoreCheck};
use crate::readstore::StoreReader;
use crate::rules::PositionRules;
use crate::shapes::{LedgerAccount, ProductRules, StoreAccount, SummaryRow};
use crate::store::Store;
use jiff::civil::Date;
use object_store::ObjectStore;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Process time: how long recon has been running. Settle and overdue are measured on it, never
/// on the wall calendar or the ledger's clock (the harness runs simulated dates on a frozen
/// clock).
pub trait Elapsed: Send + Sync {
    fn elapsed(&self) -> Duration;
}

/// The process's own monotonic clock.
#[derive(Debug, Clone, Copy)]
pub struct Monotonic(Instant);

impl Monotonic {
    pub fn new() -> Monotonic {
        Monotonic(Instant::now())
    }
}

impl Default for Monotonic {
    fn default() -> Self {
        Monotonic::new()
    }
}

impl Elapsed for Monotonic {
    fn elapsed(&self) -> Duration {
        self.0.elapsed()
    }
}

/// A clock moved by hand, for tests.
#[derive(Debug, Clone, Default)]
pub struct ManualClock(Arc<Mutex<Duration>>);

impl ManualClock {
    pub fn advance(&self, by: Duration) {
        *self.0.lock().expect("the clock's lock") += by;
    }
}

impl Elapsed for ManualClock {
    fn elapsed(&self) -> Duration {
        *self.0.lock().expect("the clock's lock")
    }
}

/// What holds a transit day.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub enum Cause {
    /// Accounts counted on the day after closed-through have not finished its day-end, while
    /// others have.
    LedgerDayEnd,
    /// Counted accounts whose read-store document is missing or not ready, or whose
    /// confirmation did not hold.
    ReadstorePending,
    /// The GL has not written the day's manifest.
    GlManifest,
    /// An error stopped the transit's work: see the held day's `detail`.
    Error,
}

impl Cause {
    pub const ALL: [Cause; 4] = [
        Cause::LedgerDayEnd,
        Cause::ReadstorePending,
        Cause::GlManifest,
        Cause::Error,
    ];

    pub fn label(self) -> &'static str {
        match self {
            Cause::LedgerDayEnd => "ledger_day_end",
            Cause::ReadstorePending => "readstore_pending",
            Cause::GlManifest => "gl_manifest",
            Cause::Error => "error",
        }
    }
}

/// A transit day held, by what, and the accounts holding it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Held {
    pub transit: i32,
    pub day: Date,
    pub cause: Cause,
    pub accounts: Vec<i64>,
    /// The error, for [`Cause::Error`].
    pub detail: Option<String>,
}

impl Held {
    fn of(transit: i32, day: Date, cause: Cause, accounts: Vec<i64>) -> Held {
        Held {
            transit,
            day,
            cause,
            accounts,
            detail: None,
        }
    }
}

/// What a pass did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PassOutcome {
    /// The paths written, in order.
    pub written: Vec<String>,
    pub held: Vec<Held>,
    /// The held (transit, day, cause) seen held for at least `RECON_OVERDUE_SECS`.
    pub overdue: Vec<(i32, Date, Cause)>,
}

/// The settle and overdue timers, in process time.
#[derive(Debug, Default)]
pub struct Timers {
    /// When each (transit, day) was first seen closed.
    settle: HashMap<(i32, Date), Duration>,
    /// When each (transit, day, cause) was first seen held, and last logged overdue.
    held: HashMap<(i32, Date, Cause), (Duration, Option<Duration>)>,
}

impl Timers {
    /// The settled days among `days` (ascending, each at most `through`) of `transit` at
    /// `now`: the first ones seen closed at least `settle` ago, up to the first that is not.
    /// Timers of the transit above `through` are dropped first: an opening lowered it, so those
    /// days start again when they are closed again.
    pub fn settled(
        &mut self,
        transit: i32,
        through: Option<Date>,
        days: &[Date],
        now: Duration,
        settle: Duration,
    ) -> Vec<Date> {
        self.settle
            .retain(|(t, d), _| *t != transit || through.is_some_and(|th| *d <= th));
        for d in days {
            self.settle.entry((transit, *d)).or_insert(now);
        }
        days.iter()
            .copied()
            .take_while(|d| now.saturating_sub(self.settle[&(transit, *d)]) >= settle)
            .collect()
    }

    /// Forget the settle timers of `transit`'s days before `before`: they are written.
    pub fn forget_before(&mut self, transit: i32, before: Date) {
        self.settle
            .retain(|(t, d), _| *t != transit || *d >= before);
    }

    /// The overdue days among `held` at `now` (held for at least `after`), and the indices in
    /// `held` to log now: each overdue one at most once per `after`. A (transit, day, cause)
    /// not held this pass starts again.
    pub fn overdue(
        &mut self,
        held: &[Held],
        now: Duration,
        after: Duration,
    ) -> (Vec<(i32, Date, Cause)>, Vec<usize>) {
        let keys: BTreeSet<(i32, Date, Cause)> =
            held.iter().map(|h| (h.transit, h.day, h.cause)).collect();
        self.held.retain(|k, _| keys.contains(k));
        let (mut overdue, mut log) = (Vec::new(), Vec::new());
        for (i, h) in held.iter().enumerate() {
            let key = (h.transit, h.day, h.cause);
            let e = self.held.entry(key).or_insert((now, None));
            if now.saturating_sub(e.0) < after {
                continue;
            }
            if !overdue.contains(&key) {
                overdue.push(key);
            }
            if e.1.is_none_or(|last| now.saturating_sub(last) >= after) {
                e.1 = Some(now);
                log.push(i);
            }
        }
        (overdue, log)
    }
}

/// The pass's settings.
#[derive(Debug, Clone)]
pub struct Settings {
    /// `GL_FIRST_DAY`: no day before it is due.
    pub first_day: Date,
    /// `RECON_SETTLE_SECS`.
    pub settle: Duration,
    /// `RECON_OVERDUE_SECS`.
    pub overdue: Duration,
    /// `RECON_CHUNK`: accounts per ledger transaction and per read-store query.
    pub chunk: i64,
}

/// Where a pass reads from.
pub struct Sources {
    /// `LEDGER_READ_URL`, as `ledger_repair`.
    pub ledger_url: String,
    /// `PRODUCT_PATHS`.
    pub products: Products,
    pub mongodb_uri: String,
    pub mongodb_database: String,
    /// `GL_BUCKET`.
    pub gl: Arc<dyn ObjectStore>,
    /// `GL_RULES_PATH`, loaded.
    pub gl_rules: ::gl::rules::Rules,
}

/// The start checks (plan 9b "Start checks"): every product's position rules as recon runs
/// them (no schedule but `EndOfDay`, every reportable position checked), and a GL rule for every
/// kept posting type of every product.
pub fn start_checks(
    products: &Products,
    gl_rules: &::gl::rules::Rules,
) -> Result<ProductRules, ReconError> {
    let mut rules = ProductRules::new();
    for p in products.all() {
        let kept = ::gl::consumer::posting_types(p);
        gl_rules
            .check(&p.name, &kept, None)
            .map_err(|e| ReconError::Config(format!("GL_RULES_PATH: {e}")))?;
        rules.insert(
            (p.name.clone(), p.version as i32),
            PositionRules::for_recon(p)?,
        );
    }
    Ok(rules)
}

/// The readers, each connected when first needed and again after its connection is gone.
struct Readers {
    ledger_url: String,
    products: Products,
    mongodb_uri: String,
    mongodb_database: String,
    ledger: Option<LedgerReader>,
    store: Option<StoreReader>,
    gl: GlReader,
}

impl Readers {
    async fn ledger(&mut self) -> Result<&mut LedgerReader, ReconError> {
        if self.ledger.is_none() {
            let r = LedgerReader::connect(&self.ledger_url, self.products.clone()).await?;
            self.ledger = Some(r);
        }
        Ok(self.ledger.as_mut().expect("connected"))
    }

    async fn store(&mut self) -> Result<&StoreReader, ReconError> {
        if self.store.is_none() {
            let r = StoreReader::connect(&self.mongodb_uri, &self.mongodb_database).await?;
            self.store = Some(r);
        }
        Ok(self.store.as_ref().expect("connected"))
    }

    /// After a failed read: a ledger connection that is closed is dropped, so the next pass
    /// connects again. (MongoDB's client reconnects by itself.)
    fn after_error(&mut self) {
        if self.ledger.as_mut().is_some_and(|l| l.client().is_closed()) {
            self.ledger = None;
        }
    }
}

/// Time a read into `hptp_recon_query_seconds{store}`.
async fn timed<T>(
    store: &'static str,
    read: impl Future<Output = Result<T, ReconError>>,
) -> Result<T, ReconError> {
    let started = Instant::now();
    let r = read.await;
    metrics::histogram!("hptp_recon_query_seconds", "store" => store)
        .record(started.elapsed().as_secs_f64());
    r
}

/// What the pass keeps of one (transit, day).
#[derive(Debug, Default)]
struct DayCache {
    /// Every chunk of the transit's accounts and the day's summary, read once.
    ledger: Option<LedgerChunk>,
    /// The read store's documents of the transit.
    store: Option<BTreeMap<i64, StoreAccount>>,
    /// The accounts the read-store check waits for: read again by id on the next pass.
    pending: BTreeSet<i64>,
}

/// The accounts counted on `day`: opened on or before it.
fn counted(ledger: &LedgerChunk, day: Date) -> BTreeSet<i64> {
    ledger
        .accounts
        .iter()
        .filter(|a| a.3 <= day)
        .map(|a| a.0)
        .collect()
}

/// `ledger` restricted to `account`.
fn only(ledger: &LedgerChunk, account: i64) -> LedgerChunk {
    LedgerChunk {
        accounts: ledger
            .accounts
            .iter()
            .filter(|a| a.0 == account)
            .cloned()
            .collect(),
        summary: ledger
            .summary
            .iter()
            .filter(|r| r.account_id == account)
            .cloned()
            .collect(),
    }
}

/// `RECON_CHUNK` as a slice length.
fn chunk_len(chunk: i64) -> usize {
    usize::try_from(chunk).unwrap_or(usize::MAX).max(1)
}

/// The unknown accounts among `candidates` (documents opened by `day` that are not among the
/// transit's ledger accounts read): those the ledger does not have (`have`: id → its opening),
/// or opened after `day`.
fn unknown_accounts(day: Date, candidates: Vec<i64>, have: &BTreeMap<i64, Date>) -> Vec<i64> {
    candidates
        .into_iter()
        .filter(|id| have.get(id).is_none_or(|opened| *opened > day))
        .collect()
}

/// How many of a hold's account ids a log line names; the rest are counted only.
const LOGGED_IDS: usize = 20;

/// A transit's due days, and what holds its next one.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DueDays {
    /// The ledger's closed-through; `None` for a transit with no accounts.
    pub through: Option<Date>,
    /// The days from the transit's first due day through `through` with an object missing,
    /// and which, ascending.
    pub missing: Vec<(Date, Vec<Object>)>,
    /// The settled prefix of `missing`: the days this pass works on.
    pub due: Vec<Date>,
    /// The day after `through`, held by the accounts that have not finished its day-end.
    pub held: Option<Held>,
}

/// The read store compared for a day, before its findings are confirmed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Compared {
    pub transit: i32,
    pub day: Date,
    /// The check, with candidate findings.
    pub check: ReadstoreCheck,
    /// The accounts with a candidate finding.
    pub flagged: BTreeSet<i64>,
    /// The flagged accounts' documents as compared.
    docs: BTreeMap<i64, StoreAccount>,
    /// The flagged accounts' ledger positions as compared.
    ledger: BTreeMap<i64, LedgerAccount>,
    /// The flagged accounts' summary rows.
    summary: Vec<SummaryRow>,
}

/// What `readstore_step` found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadstoreStep {
    /// `checks-readstore.json` is written already, or the day is not the oldest missing it.
    Skipped,
    /// Counted accounts not ready: the day waits for them.
    Pending(Vec<i64>),
    /// Compared: confirm, then write.
    Compared(Box<Compared>),
}

/// What a writing step did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    Skipped,
    Written(String),
    Held(Held),
}

/// The `check` command's result for one day, or one account of it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DayCheck {
    pub transit_id: i32,
    pub day: Date,
    pub account: Option<i64>,
    pub day_end: DayEnd,
    /// `None` while counted accounts are pending (listed in `readstore_pending`).
    pub readstore: Option<ReadstoreCheck>,
    pub readstore_pending: Vec<i64>,
    /// `None` while the GL has not written the day.
    pub gl: Option<GlCheck>,
}

impl DayCheck {
    /// Something the day waits for: a counted account whose read-store document is not ready
    /// (or did not confirm), or the GL not having written the day yet.
    pub fn pending(&self) -> bool {
        !self.readstore_pending.is_empty() || self.gl.is_none()
    }

    /// Both stores compared, with no finding, and nothing pending.
    pub fn clean(&self) -> bool {
        let rs = self.readstore.as_ref().is_some_and(|c| {
            c.positions.is_empty() && c.postings.is_empty() && c.unknown_accounts.is_empty()
        });
        let gl = self.gl.as_ref().is_some_and(|c| {
            c.differences.is_empty()
                && c.missing_accounts.is_empty()
                && c.unknown_accounts.is_empty()
                && c.damaged.is_empty()
                && !c.rules_mismatch
        });
        rs && gl && !self.pending()
    }
}

/// The `check` subcommand's usage.
pub const CHECK_USAGE: &str =
    "usage: hptp-recon check --transit <id> --day <YYYY-MM-DD> [--account <id>]";

/// The `check` subcommand's arguments after `check`, in any order: (transit, day, account).
pub fn parse_check_args(args: &[String]) -> Result<(i32, Date, Option<i64>), String> {
    let (mut transit, mut day, mut account) = (None, None, None);
    let mut it = args.iter();
    while let Some(flag) = it.next() {
        let value = it.next().ok_or_else(|| format!("{flag} needs a value"))?;
        let bad = |e: &dyn std::fmt::Display| format!("{flag} {value}: {e}");
        match flag.as_str() {
            "--transit" if transit.is_none() => {
                transit = Some(value.parse::<i32>().map_err(|e| bad(&e))?)
            }
            "--day" if day.is_none() => day = Some(value.parse::<Date>().map_err(|e| bad(&e))?),
            "--account" if account.is_none() => {
                account = Some(value.parse::<i64>().map_err(|e| bad(&e))?)
            }
            _ => return Err(format!("unexpected {flag}")),
        }
    }
    match (transit, day) {
        (Some(t), Some(d)) => Ok((t, d, account)),
        _ => Err("--transit and --day are required".into()),
    }
}

/// One recon by query: its readers, its bucket, its lock and what it holds in memory.
pub struct Pass {
    settings: Settings,
    readers: Readers,
    gl_rules: ::gl::rules::Rules,
    rules: ProductRules,
    store: Store,
    lock: Option<Lock>,
    clock: Arc<dyn Elapsed>,
    timers: Timers,
    first_opened: HashMap<i32, Date>,
    cache: HashMap<(i32, Date), DayCache>,
    /// The objects written, from `listed_from` on.
    known: BTreeSet<(i32, Date, Object)>,
    /// Where the last listing started: `None` before the first, `Some(None)` for a full one.
    listed_from: Option<Option<Date>>,
    /// Where the next listing starts: the oldest day of any transit with an object missing.
    start_after: Option<Date>,
    /// Per transit, the oldest day with an object missing, as of its last pass.
    next: HashMap<i32, Date>,
}

impl Pass {
    /// A pass over `sources`, writing to `store`, after the start checks. It holds no lock
    /// until [`Pass::with_lock`]: without one it writes unfenced (tests, and the read-only
    /// `check` command).
    pub fn new(
        sources: Sources,
        settings: Settings,
        store: Store,
        clock: Arc<dyn Elapsed>,
    ) -> Result<Pass, ReconError> {
        let rules = start_checks(&sources.products, &sources.gl_rules)?;
        Ok(Pass {
            settings,
            readers: Readers {
                ledger_url: sources.ledger_url,
                products: sources.products,
                mongodb_uri: sources.mongodb_uri,
                mongodb_database: sources.mongodb_database,
                ledger: None,
                store: None,
                gl: GlReader::new(sources.gl),
            },
            gl_rules: sources.gl_rules,
            rules,
            store,
            lock: None,
            clock,
            timers: Timers::default(),
            first_opened: HashMap::new(),
            cache: HashMap::new(),
            known: BTreeSet::new(),
            listed_from: None,
            start_after: None,
            next: HashMap::new(),
        })
    }

    /// Fence every write on `lock`.
    pub fn with_lock(mut self, lock: Lock) -> Pass {
        self.lock = Some(lock);
        self
    }

    /// The lock's check, if the pass holds one.
    pub async fn check_lock(&self) -> Result<(), ReconError> {
        match &self.lock {
            Some(l) => l.check().await,
            None => Ok(()),
        }
    }

    /// The objects written, as known to the pass.
    pub fn known(&self) -> &BTreeSet<(i32, Date, Object)> {
        &self.known
    }

    /// List `reports/`: all of it the first time, then from the oldest day with an object
    /// missing.
    pub async fn list(&mut self) -> Result<(), ReconError> {
        let from = if self.listed_from.is_none() {
            None
        } else {
            self.start_after
        };
        let found = self.store.listing(from).await?;
        self.known.extend(found);
        self.listed_from = Some(from);
        Ok(())
    }

    /// List again from `day` if the last listing started after it.
    async fn listed_from(&mut self, day: Date) -> Result<(), ReconError> {
        match self.listed_from {
            None => self.list().await?,
            Some(Some(f)) if day < f => {
                self.known.extend(self.store.listing(Some(day)).await?);
                self.listed_from = Some(Some(day));
            }
            _ => {}
        }
        Ok(())
    }

    /// The due days of `transit`: closed in the ledger, from `GL_FIRST_DAY` and the transit's
    /// first opening, with an object missing, settled. Also what holds the next day in the
    /// ledger.
    pub async fn due_days(&mut self, transit: i32) -> Result<DueDays, ReconError> {
        let ledger = self.readers.ledger().await?;
        let through = timed("ledger", ledger.closed_through(transit)).await?;
        let now = self.clock.elapsed();
        let Some(through) = through else {
            self.timers
                .settled(transit, None, &[], now, self.settings.settle);
            self.cache.retain(|(t, _), _| *t != transit);
            return Ok(DueDays::default());
        };
        self.cache
            .retain(|(t, d), _| *t != transit || *d <= through);
        let mut out = DueDays {
            through: Some(through),
            ..DueDays::default()
        };
        let next = through.tomorrow().ok();
        let ended = match next {
            Some(n) => timed("ledger", ledger.ended(transit, n)).await?,
            None => false,
        };
        if let (true, Some(n)) = (ended, next) {
            let ids = timed("ledger", ledger.held(transit, n)).await?;
            if !ids.is_empty() {
                out.held = Some(Held::of(transit, n, Cause::LedgerDayEnd, ids));
            }
        }
        let first = match self.first_opened.get(&transit) {
            Some(f) => Some(*f),
            None => timed("ledger", ledger.first_opened(transit)).await?,
        };
        let Some(first) = first else {
            return Ok(out);
        };
        self.first_opened.insert(transit, first);
        let start = self.settings.first_day.max(first);
        let mut d = self.next.get(&transit).map_or(start, |n| (*n).max(start));
        // a transit first seen after the listing moved on is listed from its own start
        self.listed_from(d).await?;
        while d <= through {
            let lacking: Vec<Object> = Object::ALL
                .into_iter()
                .filter(|o| !self.known.contains(&(transit, d, *o)))
                .collect();
            if !lacking.is_empty() {
                out.missing.push((d, lacking));
            }
            match d.tomorrow() {
                Ok(n) => d = n,
                Err(_) => break,
            }
        }
        let next = out
            .missing
            .first()
            .map(|(d, _)| *d)
            .unwrap_or_else(|| through.tomorrow().unwrap_or(through));
        self.next.insert(transit, next);
        self.timers.forget_before(transit, next);
        let days: Vec<Date> = out.missing.iter().map(|(d, _)| *d).collect();
        out.due = self
            .timers
            .settled(transit, Some(through), &days, now, self.settings.settle);
        Ok(out)
    }

    /// Every chunk of the transit's accounts and their summary of `day`; nothing is kept if a
    /// chunk fails.
    async fn read_ledger(&mut self, transit: i32, day: Date) -> Result<LedgerChunk, ReconError> {
        let limit = self.settings.chunk;
        let ledger = self.readers.ledger().await?;
        let mut all = LedgerChunk::default();
        let mut after = 0;
        loop {
            let c = timed("ledger", ledger.chunk(transit, after, limit, day)).await?;
            let n = c.accounts.len() as i64;
            if let Some(last) = c.accounts.last() {
                after = last.0;
            }
            all.accounts.extend(c.accounts);
            all.summary.extend(c.summary);
            if n < limit {
                return Ok(all);
            }
        }
    }

    /// The ledger of (transit, day), from the cache or read into it.
    async fn cached_ledger(&mut self, transit: i32, day: Date) -> Result<(), ReconError> {
        if self
            .cache
            .get(&(transit, day))
            .is_none_or(|c| c.ledger.is_none())
        {
            let read = self.read_ledger(transit, day).await?;
            self.cache.entry((transit, day)).or_default().ledger = Some(read);
        }
        Ok(())
    }

    /// The ledger positions of `ids_with_x`, in chunks.
    async fn read_positions(
        &mut self,
        ids_with_x: &[(i64, Date)],
    ) -> Result<BTreeMap<i64, LedgerAccount>, ReconError> {
        let limit = chunk_len(self.settings.chunk);
        let ledger = self.readers.ledger().await?;
        let mut out = BTreeMap::new();
        for part in ids_with_x.chunks(limit) {
            for a in timed("ledger", ledger.positions(part)).await? {
                out.insert(a.id, a);
            }
        }
        Ok(out)
    }

    /// Check the lock, write `bytes` to `path` once, and know it written.
    async fn write(
        &mut self,
        key: (i32, Date, Object),
        path: String,
        bytes: Vec<u8>,
    ) -> Result<String, ReconError> {
        self.check_lock().await?;
        let text = String::from_utf8(bytes).expect("an object is JSON text");
        for p in self.store.write_once(&[(path.clone(), text)]).await? {
            // not a verdict recon can repair: the object stays as written, and is known
            tracing::error!(transit_id = key.0, day = %key.1, path = %p,
                "an object recon would write is already there with other bytes");
        }
        self.known.insert(key);
        Ok(path)
    }

    /// Write `day-end.json` of (transit, day) if it is missing.
    pub async fn day_end_step(&mut self, transit: i32, day: Date) -> Result<Step, ReconError> {
        let key = (transit, day, Object::DayEnd);
        if self.known.contains(&key) {
            return Ok(Step::Skipped);
        }
        self.cached_ledger(transit, day).await?;
        let ledger = self.cache[&(transit, day)].ledger.as_ref().expect("read");
        let n = counted(ledger, day).len() as u64;
        let object = compare::day_end(transit, day, n, &ledger.summary);
        let path = self.write(key, object.path(), object.to_bytes()).await?;
        Ok(Step::Written(path))
    }

    /// Write `checks-gl.json` of (transit, day) if it is missing and the GL has written the
    /// day; else hold the day on `gl_manifest`.
    pub async fn gl_step(&mut self, transit: i32, day: Date) -> Result<Step, ReconError> {
        let key = (transit, day, Object::ChecksGl);
        if self.known.contains(&key) {
            return Ok(Step::Skipped);
        }
        self.cached_ledger(transit, day).await?;
        let gl_day = timed("gl", self.readers.gl.day(transit, day)).await?;
        let ledger = self.cache[&(transit, day)].ledger.as_ref().expect("read");
        let n = counted(ledger, day);
        let Some(gl_day) = gl_day else {
            let held = Held::of(transit, day, Cause::GlManifest, n.into_iter().collect());
            return Ok(Step::Held(held));
        };
        let check = gl_check(transit, day, &n, &ledger.summary, &gl_day, &self.gl_rules)?;
        let path = self.write(key, check.path(), check.to_bytes()).await?;
        report_gl(&check);
        Ok(Step::Written(path))
    }

    /// Compare the read store with the ledger for (transit, day), if `checks-readstore.json`
    /// is missing: the ledger (cached), readiness, the unknown documents, the positions of the
    /// candidates and the day's postings.
    pub async fn readstore_step(
        &mut self,
        transit: i32,
        day: Date,
    ) -> Result<ReadstoreStep, ReconError> {
        if self
            .known
            .contains(&(transit, day, Object::ChecksReadstore))
        {
            return Ok(ReadstoreStep::Skipped);
        }
        let mut c = self.cache.remove(&(transit, day)).unwrap_or_default();
        let r = self.compare_readstore(transit, day, None, &mut c).await;
        self.cache.insert((transit, day), c);
        r
    }

    /// The read-store comparison of (transit, day), for every counted account or `account`
    /// only, with `c` as the cache.
    async fn compare_readstore(
        &mut self,
        transit: i32,
        day: Date,
        account: Option<i64>,
        c: &mut DayCache,
    ) -> Result<ReadstoreStep, ReconError> {
        let limit = self.settings.chunk;
        // the documents: all of the transit's once, then the pending ones again by id
        let store = self.readers.store().await?;
        match (account, &mut c.store) {
            (Some(id), _) => {
                let docs = timed("readstore", store.accounts(&[id])).await?;
                c.store = Some(docs.into_iter().map(|d| (d.id, d)).collect());
            }
            (None, None) => {
                let mut docs = BTreeMap::new();
                let mut after = 0;
                loop {
                    let part =
                        timed("readstore", store.accounts_chunk(transit, after, limit)).await?;
                    let n = part.len() as i64;
                    if let Some(last) = part.last() {
                        after = last.id;
                    }
                    docs.extend(part.into_iter().map(|d| (d.id, d)));
                    if n < limit {
                        break;
                    }
                }
                c.store = Some(docs);
            }
            (None, Some(docs)) if !c.pending.is_empty() => {
                // read in full before the cache changes: a failed read leaves it as it was
                let ids: Vec<i64> = c.pending.iter().copied().collect();
                let mut fresh = Vec::new();
                for part in ids.chunks(chunk_len(limit)) {
                    fresh.extend(timed("readstore", store.accounts(part)).await?);
                }
                for id in &ids {
                    docs.remove(id);
                }
                docs.extend(fresh.into_iter().map(|d| (d.id, d)));
            }
            (None, Some(_)) => {}
        }
        let docs = c.store.as_ref().expect("read");

        // the ledger (cached) before readiness: only a document of an account the ledger has
        // opened by the day holds the day; any other is reported in `unknown_accounts`
        if c.ledger.is_none() {
            c.ledger = Some(self.read_ledger(transit, day).await?);
        }
        let opened: BTreeSet<i64> = c
            .ledger
            .as_ref()
            .expect("read")
            .accounts
            .iter()
            .filter(|a| a.3 <= day)
            .map(|a| a.0)
            .collect();
        let in_ledger = |id: &i64| opened.contains(id);
        let not_ready: Vec<i64> = docs
            .values()
            .filter(|s| s.opened_on.is_some_and(|o| o <= day) && !s.ready(day))
            .map(|s| s.id)
            .filter(in_ledger)
            .collect();
        if !not_ready.is_empty() {
            c.pending = not_ready.iter().copied().collect();
            return Ok(ReadstoreStep::Pending(not_ready));
        }

        let whole = c.ledger.as_ref().expect("read");
        let restricted;
        let ledger = match account {
            Some(id) => {
                restricted = only(whole, id);
                &restricted
            }
            None => whole,
        };
        let ids: BTreeSet<i64> = whole.accounts.iter().map(|a| a.0).collect();
        let counted = counted(ledger, day);

        // documents of the transit opened by the day that the ledger does not have
        let candidates: Vec<i64> = docs
            .values()
            .filter(|s| s.opened_on.is_some_and(|o| o <= day) && !ids.contains(&s.id))
            .map(|s| s.id)
            .collect();
        let unknown: Vec<i64> = if candidates.is_empty() {
            Vec::new()
        } else {
            let l = self.readers.ledger().await?;
            let mut have = BTreeMap::new();
            for part in candidates.chunks(chunk_len(limit)) {
                have.extend(timed("ledger", l.exists(part)).await?);
            }
            unknown_accounts(day, candidates, &have)
        };

        let wanted = position_candidates(day, &counted, docs);
        let mut positions = self.read_positions(&wanted).await?;
        let store = self.readers.store().await?;
        let store_postings = match account {
            Some(id) => timed("readstore", store.account_postings(transit, id, day)).await?,
            None => timed("readstore", store.day_postings(transit, day)).await?,
        };
        let mut rereads = 0;
        loop {
            let outcome = readstore_check(ReadstoreInputs {
                transit,
                day,
                counted: &counted,
                summary: &ledger.summary,
                store: docs,
                store_postings: &store_postings,
                ledger: &positions,
                rules: &self.rules,
                unknown: &unknown,
            })?;
            let (check, reread) = match outcome {
                ReadstoreOutcome::Pending(ids) => {
                    c.pending = ids.iter().copied().collect();
                    return Ok(ReadstoreStep::Pending(ids));
                }
                ReadstoreOutcome::Done { check, reread, .. } => (check, reread),
            };
            if !reread.is_empty() {
                if rereads > 0 {
                    // the document moved on again: it waits for the next pass
                    c.pending = reread.iter().copied().collect();
                    return Ok(ReadstoreStep::Pending(reread));
                }
                rereads += 1;
                let again: Vec<(i64, Date)> = wanted
                    .iter()
                    .filter(|(id, _)| reread.contains(id))
                    .copied()
                    .collect();
                positions.extend(self.read_positions(&again).await?);
                continue;
            }
            let flagged = check.flagged();
            let pick = |id: &i64| flagged.contains(id);
            return Ok(ReadstoreStep::Compared(Box::new(Compared {
                transit,
                day,
                docs: docs
                    .iter()
                    .filter(|(id, _)| pick(id))
                    .map(|(id, d)| (*id, d.clone()))
                    .collect(),
                ledger: positions
                    .iter()
                    .filter(|(id, _)| pick(id))
                    .map(|(id, l)| (*id, l.clone()))
                    .collect(),
                summary: ledger
                    .summary
                    .iter()
                    .filter(|r| pick(&r.account_id))
                    .cloned()
                    .collect(),
                check,
                flagged,
            })));
        }
    }

    /// Confirm each candidate finding (spec "Confirmation, per account, fenced on `rev`"): the
    /// document at `rev` a, its postings of the day, the document again at `rev` b. A finding
    /// stands if a = b, the document is ready and not diverged in either read, its X is the
    /// one compared, and the difference is still there, recomputed from these reads. The `rev`
    /// compared need not equal a: a write since the comparison that leaves X alone changes
    /// nothing the recomputation uses. The check with the confirmed findings, or the accounts
    /// that did not hold.
    async fn confirmed(
        &mut self,
        c: &Compared,
    ) -> Result<Result<ReadstoreCheck, Vec<i64>>, ReconError> {
        let mut check = c.check.clone();
        let mut failed = Vec::new();
        let store = self.readers.store().await?;
        for id in &c.flagged {
            let a = timed("readstore", store.accounts(&[*id])).await?.pop();
            let postings =
                timed("readstore", store.account_postings(c.transit, *id, c.day)).await?;
            let b = timed("readstore", store.accounts(&[*id])).await?.pop();
            let held = match (a, b, c.docs.get(id)) {
                (Some(a), Some(b), Some(compared))
                    if a.rev == b.rev
                        && !a.diverged
                        && !b.diverged
                        && a.ready(c.day)
                        && a.as_of == compared.as_of =>
                {
                    Some(a)
                }
                _ => None,
            };
            let Some(doc) = held else {
                failed.push(*id);
                continue;
            };
            let one = BTreeSet::from([*id]);
            let docs = BTreeMap::from([(*id, doc)]);
            let summary: Vec<SummaryRow> = c
                .summary
                .iter()
                .filter(|r| r.account_id == *id)
                .cloned()
                .collect();
            let ledger: BTreeMap<i64, LedgerAccount> = c
                .ledger
                .get(id)
                .map(|l| (*id, l.clone()))
                .into_iter()
                .collect();
            let again = readstore_check(ReadstoreInputs {
                transit: c.transit,
                day: c.day,
                counted: &one,
                summary: &summary,
                store: &docs,
                store_postings: &postings,
                ledger: &ledger,
                rules: &self.rules,
                unknown: &[],
            })?;
            match again {
                ReadstoreOutcome::Done {
                    check: now, reread, ..
                } if reread.is_empty() => {
                    check.positions.retain(|p| p.account_id != *id);
                    check.postings.retain(|p| p.account_id != *id);
                    check.positions.extend(now.positions);
                    check.postings.extend(now.postings);
                }
                _ => failed.push(*id),
            }
        }
        if !failed.is_empty() {
            return Ok(Err(failed));
        }
        check.positions.sort();
        check.postings.sort();
        Ok(Ok(check))
    }

    /// Confirm `compared`'s findings, then write `checks-readstore.json`; if any account's
    /// confirmation does not hold, the object waits and those accounts are read again on the
    /// next pass.
    pub async fn confirm(&mut self, compared: &Compared) -> Result<Step, ReconError> {
        let (transit, day) = (compared.transit, compared.day);
        let key = (transit, day, Object::ChecksReadstore);
        if self.known.contains(&key) {
            return Ok(Step::Skipped);
        }
        match self.confirmed(compared).await? {
            Err(failed) => {
                self.cache.entry((transit, day)).or_default().pending =
                    failed.iter().copied().collect();
                Ok(Step::Held(Held::of(
                    transit,
                    day,
                    Cause::ReadstorePending,
                    failed,
                )))
            }
            Ok(check) => {
                let path = self.write(key, check.path(), check.to_bytes()).await?;
                if let Some(c) = self.cache.get_mut(&(transit, day)) {
                    c.pending.clear();
                }
                report_readstore(&check);
                Ok(Step::Written(path))
            }
        }
    }

    /// One transit's work for the pass, on its oldest due day only; on an error, the day it
    /// was working on (if any). The holds found before an error are kept.
    async fn transit(
        &mut self,
        transit: i32,
        out: &mut PassOutcome,
        pending: &mut [usize; 3],
    ) -> Result<(), (Option<Date>, ReconError)> {
        let due = self.due_days(transit).await.map_err(|e| (None, e))?;
        for (o, n) in pending.iter_mut().zip(days_pending(&due)) {
            *o += n;
        }
        let mut held: Vec<Held> = due.held.iter().cloned().collect();
        let day = due.due.first().copied();
        let r = match day {
            Some(d) => self
                .day(transit, d, out, &mut held)
                .await
                .map_err(|e| (Some(d), e)),
            None => Ok(()),
        };
        // the cache keeps only the day worked on, while it lacks an object
        let keep = day.filter(|d| {
            Object::ALL
                .iter()
                .any(|o| !self.known.contains(&(transit, *d, *o)))
        });
        keep_only(&mut self.cache, transit, keep);
        out.held.extend(held);
        r
    }

    /// The steps of (transit, day): `day-end.json`, `checks-gl.json` and
    /// `checks-readstore.json`, each if missing. A GL error holds only `checks-gl`.
    async fn day(
        &mut self,
        transit: i32,
        d: Date,
        out: &mut PassOutcome,
        held: &mut Vec<Held>,
    ) -> Result<(), ReconError> {
        if let Step::Written(p) = self.day_end_step(transit, d).await? {
            out.written.push(p);
        }
        match self.gl_step(transit, d).await {
            Ok(Step::Written(p)) => out.written.push(p),
            Ok(Step::Held(h)) => held.push(h),
            Ok(Step::Skipped) => {}
            Err(e @ ReconError::LockLost(_)) => return Err(e),
            Err(e) => {
                tracing::error!(transit_id = transit, day = %d, "checks-gl held by an error: {e}");
                held.push(Held {
                    detail: Some(e.to_string()),
                    ..Held::of(transit, d, Cause::Error, Vec::new())
                });
            }
        }
        match self.readstore_step(transit, d).await? {
            ReadstoreStep::Pending(ids) => {
                held.push(Held::of(transit, d, Cause::ReadstorePending, ids))
            }
            ReadstoreStep::Compared(c) => match self.confirm(&c).await? {
                Step::Written(p) => out.written.push(p),
                Step::Held(h) => held.push(h),
                Step::Skipped => {}
            },
            ReadstoreStep::Skipped => {}
        }
        Ok(())
    }

    /// One pass over every transit (plan 9b "The pass").
    pub async fn pass(&mut self) -> Result<PassOutcome, ReconError> {
        let started = Instant::now();
        let mut out = PassOutcome::default();
        let r = self.transits(&mut out).await;
        metrics::histogram!("hptp_recon_pass_seconds").record(started.elapsed().as_secs_f64());
        r?;
        Ok(out)
    }

    async fn transits(&mut self, out: &mut PassOutcome) -> Result<(), ReconError> {
        if let Err(e) = self.list().await {
            tracing::error!("listing reports/: {e}");
            return Ok(());
        }
        let transits = match self.readers.ledger().await {
            Ok(l) => timed("ledger", l.transits()).await,
            Err(e) => Err(e),
        };
        let transits = match transits {
            Ok(t) => t,
            Err(e) => {
                tracing::error!("reading the ledger's transits: {e}");
                self.readers.after_error();
                return Ok(());
            }
        };
        let mut pending = [0usize; 3];
        for t in transits {
            match self.transit(t, out, &mut pending).await {
                Ok(()) => {}
                Err((_, e @ ReconError::LockLost(_))) => return Err(e),
                Err((day, e)) => {
                    tracing::error!(transit_id = t, day = ?day, "transit held by an error: {e}");
                    let day = day
                        .or_else(|| self.next.get(&t).copied())
                        .unwrap_or(self.settings.first_day);
                    out.held.push(Held {
                        transit: t,
                        day,
                        cause: Cause::Error,
                        accounts: Vec::new(),
                        detail: Some(e.to_string()),
                    });
                    self.readers.after_error();
                    if self.readers.ledger.is_none() {
                        // the ledger's connection is gone: every transit would fail the same
                        break;
                    }
                }
            }
        }
        gauges(pending, &out.held);
        // the next listing starts at the oldest day with an object missing
        self.start_after = self.next.values().min().copied();
        if let Some(s) = self.start_after {
            self.known.retain(|(_, d, _)| *d >= s);
        }
        let now = self.clock.elapsed();
        let (overdue, log) = self.timers.overdue(&out.held, now, self.settings.overdue);
        for i in log {
            let h = &out.held[i];
            tracing::error!(
                transit_id = h.transit,
                day = %h.day,
                cause = h.cause.label(),
                accounts = h.accounts.len(),
                first = ?&h.accounts[..h.accounts.len().min(LOGGED_IDS)],
                detail = h.detail.as_deref().unwrap_or(""),
                "a transit day is overdue: held longer than RECON_OVERDUE_SECS"
            );
        }
        out.overdue = overdue;
        Ok(())
    }

    /// The `check` command: the same comparisons for one due day, or one account of it,
    /// confirmed, written nowhere.
    pub async fn check_day(
        &mut self,
        transit: i32,
        day: Date,
        account: Option<i64>,
    ) -> Result<DayCheck, ReconError> {
        let ledger = self.readers.ledger().await?;
        let through = ledger.closed_through(transit).await?;
        if through.is_none_or(|th| day > th) {
            return Err(ReconError::Config(format!(
                "transit {transit} day {day} is not due: the ledger is closed through {through:?}"
            )));
        }
        let mut c = DayCache {
            ledger: Some(self.read_ledger(transit, day).await?),
            ..DayCache::default()
        };
        let whole = c.ledger.as_ref().expect("read");
        let ledger = match account {
            Some(id) => only(whole, id),
            None => whole.clone(),
        };
        if account.is_some() && ledger.accounts.is_empty() {
            return Err(ReconError::Config(format!(
                "account {} is not in transit {transit}",
                account.unwrap_or_default()
            )));
        }
        let n = counted(&ledger, day);
        let day_end = compare::day_end(transit, day, n.len() as u64, &ledger.summary);
        let gl = match self.readers.gl.day(transit, day).await? {
            None => None,
            Some(mut g) => {
                if let Some(id) = account {
                    g.accounts.retain(|a| *a == id);
                    g.rows.retain(|(a, _), _| *a == id);
                }
                Some(gl_check(
                    transit,
                    day,
                    &n,
                    &ledger.summary,
                    &g,
                    &self.gl_rules,
                )?)
            }
        };
        let (readstore, pending) = match self
            .compare_readstore(transit, day, account, &mut c)
            .await?
        {
            ReadstoreStep::Pending(ids) => (None, ids),
            ReadstoreStep::Skipped => (None, Vec::new()),
            ReadstoreStep::Compared(compared) => match self.confirmed(&compared).await? {
                Ok(check) => (Some(check), Vec::new()),
                Err(failed) => (None, failed),
            },
        };
        Ok(DayCheck {
            transit_id: transit,
            day,
            account,
            day_end,
            readstore,
            readstore_pending: pending,
            gl,
        })
    }
}

/// Per object, in [`Object::ALL`]'s order, the due days that lack it: settled days only, not
/// those still inside the settle time.
fn days_pending(due: &DueDays) -> [usize; 3] {
    let mut n = [0; 3];
    for (_, lacking) in due.missing.iter().filter(|(d, _)| due.due.contains(d)) {
        for o in lacking {
            n[object_index(*o)] += 1;
        }
    }
    n
}

/// Keep in `cache` only `keep` of `transit`'s days (none if `None`); other transits' days stay.
fn keep_only(cache: &mut HashMap<(i32, Date), DayCache>, transit: i32, keep: Option<Date>) {
    cache.retain(|(t, d), _| *t != transit || Some(*d) == keep);
}

fn object_index(o: Object) -> usize {
    match o {
        Object::DayEnd => 0,
        Object::ChecksReadstore => 1,
        Object::ChecksGl => 2,
    }
}

fn object_label(o: Object) -> &'static str {
    match o {
        Object::DayEnd => "day-end",
        Object::ChecksReadstore => "checks-readstore",
        Object::ChecksGl => "checks-gl",
    }
}

/// The pass's gauges: `hptp_recon_days_pending{object}` from `pending` (in [`Object::ALL`]'s
/// order), and `hptp_recon_held_accounts{cause}` summed over the transits of `held`. No id is
/// ever a label (`telemetry::LABELS`): the overdue log names the transit.
fn gauges(pending: [usize; 3], held: &[Held]) {
    for (o, n) in Object::ALL.into_iter().zip(pending) {
        metrics::gauge!("hptp_recon_days_pending", "object" => object_label(o)).set(n as f64);
    }
    for cause in [
        Cause::LedgerDayEnd,
        Cause::ReadstorePending,
        Cause::GlManifest,
    ] {
        let n: usize = held
            .iter()
            .filter(|h| h.cause == cause)
            .map(|h| h.accounts.len())
            .sum();
        metrics::gauge!("hptp_recon_held_accounts", "cause" => cause.label()).set(n as f64);
    }
}

fn discrepancy(source: &'static str, kind: &'static str) {
    metrics::counter!("hptp_recon_discrepancies_total", "source" => source, "kind" => kind)
        .increment(1);
}

/// One error line and one count per read-store finding.
fn report_readstore(c: &ReadstoreCheck) {
    let (t, d) = (c.transit_id, c.day);
    for p in &c.positions {
        tracing::error!(source = "readstore", transit_id = t, day = %d, account_id = p.account_id,
            as_of = %p.as_of, position = %p.position, ledger = ?p.ledger, store = ?p.store,
            "a read-store position differs from the ledger's");
        discrepancy("readstore", "position");
    }
    for p in &c.postings {
        tracing::error!(source = "readstore", transit_id = t, day = %d, account_id = p.account_id,
            posting_type = %p.posting_type, adjustment = p.adjustment, count = p.count,
            amount = %p.amount, store_count = p.store_count, store_amount = %p.store_amount,
            "the read store's postings differ from the ledger's");
        discrepancy("readstore", "posting");
    }
    for id in &c.unknown_accounts {
        tracing::error!(source = "readstore", transit_id = t, day = %d, account_id = id,
            "a read-store account the ledger does not have");
        discrepancy("readstore", "unknown_account");
    }
}

/// One error line and one count per GL finding.
fn report_gl(c: &GlCheck) {
    let (t, d) = (c.transit_id, c.day);
    for x in &c.differences {
        tracing::error!(source = "gl", transit_id = t, day = %d, account_id = x.account_id,
            gl_account = %x.gl_account, debit = %x.debit, credit = %x.credit, legs = x.legs,
            gl_debit = %x.gl_debit, gl_credit = %x.gl_credit, gl_legs = x.gl_legs,
            "the GL differs from the ledger mapped through its rules");
        discrepancy("gl", "gl");
    }
    for id in &c.missing_accounts {
        tracing::error!(source = "gl", transit_id = t, day = %d, account_id = id,
            "the GL closed the day without a counted account");
        discrepancy("gl", "missing_account");
    }
    for id in &c.unknown_accounts {
        tracing::error!(source = "gl", transit_id = t, day = %d, account_id = id,
            "the GL counted an account the ledger did not count");
        discrepancy("gl", "unknown_account");
    }
    for f in &c.damaged {
        tracing::error!(source = "gl", transit_id = t, day = %d, file = %f,
            "a GL file does not match its manifest");
        discrepancy("gl", "damaged");
    }
    if c.rules_mismatch {
        tracing::error!(source = "gl", transit_id = t, day = %d, rules = %c.rules,
            "the GL mapped the day with other rules");
        discrepancy("gl", "rules");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(s: &str) -> Date {
        s.parse().unwrap()
    }

    const SETTLE: Duration = Duration::from_secs(60);

    #[test]
    fn recons_metrics_carry_only_bounded_labels() {
        let (recorder, handle) = telemetry::recorder(&crate::buckets());
        metrics::with_local_recorder(&recorder, || {
            let held = [
                Held::of(1, d("2027-01-04"), Cause::ReadstorePending, vec![7, 8]),
                Held::of(2, d("2027-01-04"), Cause::ReadstorePending, vec![9]),
                Held::of(2, d("2027-01-05"), Cause::LedgerDayEnd, vec![10]),
            ];
            gauges([1, 2, 3], &held);
            for kind in [
                "position",
                "posting",
                "gl",
                "missing_account",
                "unknown_account",
                "damaged",
                "rules",
            ] {
                discrepancy("readstore", kind);
            }
            for store in ["ledger", "readstore", "gl"] {
                metrics::histogram!("hptp_recon_query_seconds", "store" => store).record(0.01);
            }
            metrics::histogram!("hptp_recon_pass_seconds").record(0.2);
            crate::store::count_put("reports/dt=2027-01-04/transit=1/day-end.json");
            crate::store::count_put("reports/dt=2027-01-04/transit=1/checks-gl.json");
        });
        let text = handle.render();
        assert!(
            telemetry::unexpected_label_names(&text).is_empty(),
            "{:?}\n{text}",
            telemetry::unexpected_label_names(&text)
        );
        assert!(
            telemetry::unexpected_label_values(&text).is_empty(),
            "{text}"
        );
        assert!(
            text.contains("hptp_recon_held_accounts{cause=\"readstore_pending\"} 3"),
            "summed over the transits: {text}"
        );
        assert!(
            text.contains("hptp_recon_days_pending{object=\"checks-gl\"} 3"),
            "{text}"
        );
        assert!(
            text.contains("hptp_recon_pass_seconds_bucket"),
            "a histogram: {text}"
        );
        assert!(
            text.contains("hptp_recon_query_seconds_bucket"),
            "a histogram: {text}"
        );
    }

    #[test]
    fn a_due_day_waits_for_the_settle_time_from_when_it_was_first_seen() {
        let mut t = Timers::default();
        let clock = ManualClock::default();
        let days = [d("2027-01-04"), d("2027-01-05")];
        let through = Some(d("2027-01-05"));
        assert!(
            t.settled(1, through, &days, clock.elapsed(), SETTLE)
                .is_empty()
        );
        clock.advance(Duration::from_secs(59));
        assert!(
            t.settled(1, through, &days, clock.elapsed(), SETTLE)
                .is_empty()
        );
        // a day first seen later waits its own time; the earlier ones are not held by it
        let later = [days[0], days[1], d("2027-01-06")];
        let through = Some(d("2027-01-06"));
        clock.advance(Duration::from_secs(1));
        assert_eq!(t.settled(1, through, &later, clock.elapsed(), SETTLE), days);
        // another transit has timers of its own
        assert!(
            t.settled(2, through, &days, clock.elapsed(), SETTLE)
                .is_empty()
        );
        clock.advance(SETTLE);
        assert_eq!(
            t.settled(1, through, &later, clock.elapsed(), SETTLE),
            later
        );
        // no settle time: due at once
        let mut none = Timers::default();
        assert_eq!(
            none.settled(1, through, &later, Duration::ZERO, Duration::ZERO),
            later
        );
    }

    #[test]
    fn a_timer_above_a_lowered_through_is_dropped() {
        let mut t = Timers::default();
        let clock = ManualClock::default();
        let days = [d("2027-01-04"), d("2027-01-05")];
        t.settled(1, Some(d("2027-01-05")), &days, clock.elapsed(), SETTLE);
        clock.advance(SETTLE);
        // an opening lowered closed-through to the 4th: the 5th's timer goes
        assert_eq!(
            t.settled(
                1,
                Some(d("2027-01-04")),
                &days[..1],
                clock.elapsed(),
                SETTLE
            ),
            days[..1]
        );
        // closed again: the 5th waits its settle time from now
        assert_eq!(
            t.settled(1, Some(d("2027-01-05")), &days, clock.elapsed(), SETTLE),
            days[..1]
        );
        clock.advance(SETTLE);
        assert_eq!(
            t.settled(1, Some(d("2027-01-05")), &days, clock.elapsed(), SETTLE),
            days
        );
        // a transit with no accounts drops all of its timers
        t.settled(1, None, &[], clock.elapsed(), SETTLE);
        assert!(
            t.settled(1, Some(d("2027-01-05")), &days, clock.elapsed(), SETTLE)
                .is_empty()
        );
        // written days are forgotten
        t.forget_before(1, d("2027-01-05"));
        assert!(!t.settle.contains_key(&(1, d("2027-01-04"))));
        assert!(t.settle.contains_key(&(1, d("2027-01-05"))));
    }

    #[test]
    fn a_held_day_is_overdue_after_its_time_and_logged_once_per_period() {
        let mut t = Timers::default();
        let clock = ManualClock::default();
        let after = Duration::from_secs(3600);
        let h = |cause| Held::of(1, d("2027-01-04"), cause, vec![7]);
        let held = [h(Cause::ReadstorePending), h(Cause::GlManifest)];
        assert_eq!(t.overdue(&held, clock.elapsed(), after), (vec![], vec![]));
        clock.advance(after - Duration::from_secs(1));
        assert_eq!(t.overdue(&held, clock.elapsed(), after), (vec![], vec![]));
        clock.advance(Duration::from_secs(1));
        let both = vec![
            (1, d("2027-01-04"), Cause::ReadstorePending),
            (1, d("2027-01-04"), Cause::GlManifest),
        ];
        assert_eq!(
            t.overdue(&held, clock.elapsed(), after),
            (both.clone(), vec![0, 1])
        );
        // still overdue, not logged again within the period
        clock.advance(Duration::from_secs(10));
        assert_eq!(
            t.overdue(&held, clock.elapsed(), after),
            (both.clone(), vec![])
        );
        clock.advance(after);
        assert_eq!(t.overdue(&held, clock.elapsed(), after), (both, vec![0, 1]));
        // released, then held again: the timer starts again
        assert_eq!(t.overdue(&held[1..], clock.elapsed(), after).0.len(), 1);
        assert_eq!(t.overdue(&held, clock.elapsed(), after).0.len(), 1);
    }

    #[test]
    fn the_cache_keeps_only_the_day_a_transit_works_on() {
        let days = ["2027-01-04", "2027-01-05", "2027-01-06"].map(d);
        let mut cache: HashMap<(i32, Date), DayCache> = HashMap::new();
        for day in days {
            cache.insert((1, day), DayCache::default());
            cache.insert((2, day), DayCache::default());
        }
        keep_only(&mut cache, 1, Some(days[1]));
        let mut left: Vec<(i32, Date)> = cache.keys().copied().collect();
        left.sort();
        assert_eq!(
            left,
            [(1, days[1]), (2, days[0]), (2, days[1]), (2, days[2])]
        );
        // the day's objects are written: nothing of the transit is kept
        keep_only(&mut cache, 2, None);
        assert_eq!(cache.keys().copied().collect::<Vec<_>>(), [(1, days[1])]);
    }

    #[test]
    fn days_pending_counts_due_days_not_those_still_settling() {
        let (d4, d5, d6) = (d("2027-01-04"), d("2027-01-05"), d("2027-01-06"));
        let due = DueDays {
            through: Some(d6),
            missing: vec![
                (d4, vec![Object::ChecksGl]),
                (d5, Object::ALL.to_vec()),
                (d6, Object::ALL.to_vec()),
            ],
            due: vec![d4, d5],
            held: None,
        };
        // in Object::ALL's order: day-end, checks-readstore, checks-gl
        assert_eq!(days_pending(&due), [1, 1, 2]);
        assert_eq!(days_pending(&DueDays::default()), [0, 0, 0]);
    }

    #[test]
    fn a_document_the_ledger_has_not_opened_by_the_day_is_unknown() {
        let day = d("2027-01-04");
        let have = BTreeMap::from([(2, d("2027-01-04")), (3, d("2027-01-05"))]);
        // 1 the ledger does not have, 3 it opened after the day: both unknown; 2 is known
        assert_eq!(unknown_accounts(day, vec![1, 2, 3], &have), [1, 3]);
        assert!(unknown_accounts(day, vec![], &have).is_empty());
    }

    #[test]
    fn a_day_the_gl_has_not_written_is_pending_not_clean() {
        let day = d("2027-01-04");
        let readstore = ReadstoreCheck {
            source: "readstore".into(),
            transit_id: 1,
            day,
            compared: 1,
            not_comparable: vec![],
            positions: vec![],
            postings: vec![],
            unknown_accounts: vec![],
        };
        let gl = GlCheck {
            source: "gl".into(),
            transit_id: 1,
            day,
            rules: "r".into(),
            differences: vec![],
            missing_accounts: vec![],
            unknown_accounts: vec![],
            rules_mismatch: false,
            damaged: vec![],
        };
        let mut c = DayCheck {
            transit_id: 1,
            day,
            account: None,
            day_end: compare::day_end(1, day, 1, &[]),
            readstore: Some(readstore),
            readstore_pending: vec![],
            gl: Some(gl),
        };
        assert!(c.clean() && !c.pending());
        c.gl = None;
        assert!(c.pending() && !c.clean());
        c.readstore = None;
        c.readstore_pending = vec![7];
        assert!(c.pending() && !c.clean());
    }

    #[test]
    fn the_check_arguments_are_read_in_any_order() {
        let args = |s: &str| s.split(' ').map(String::from).collect::<Vec<_>>();
        assert_eq!(
            parse_check_args(&args("--day 2027-01-04 --transit 3")),
            Ok((3, d("2027-01-04"), None))
        );
        assert_eq!(
            parse_check_args(&args("--transit 3 --account 42 --day 2027-01-04")),
            Ok((3, d("2027-01-04"), Some(42)))
        );
        for bad in [
            "--transit 3",
            "--day 2027-01-04",
            "--transit x --day 2027-01-04",
            "--transit 3 --day 4",
            "--transit 3 --day 2027-01-04 --account",
            "--transit 3 --transit 4 --day 2027-01-04",
            "--transit 3 --day 2027-01-04 --other 1",
        ] {
            assert!(parse_check_args(&args(bad)).is_err(), "{bad}");
        }
    }

    fn savings() -> transaction_rules::AccountType {
        serde_json::from_str(include_str!("../../../products/everyday_savings.v2.json")).unwrap()
    }

    fn gl_rules(json: &str) -> ::gl::rules::Rules {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rules.json");
        std::fs::write(&path, json).unwrap();
        ::gl::rules::Rules::load(&path).unwrap()
    }

    #[test]
    fn the_start_checks_refuse_a_kept_type_with_no_gl_rule() {
        let products = Products::new([savings()]);
        let all = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../products/gl-rules.json"),
        )
        .unwrap();
        let rules = start_checks(&products, &gl_rules(&all)).unwrap();
        assert_eq!(rules.len(), 1);
        let mut file: serde_json::Value = serde_json::from_str(&all).unwrap();
        file["rules"]
            .as_array_mut()
            .unwrap()
            .retain(|r| r["posting_type"] != "fee");
        let e = start_checks(&products, &gl_rules(&file.to_string())).unwrap_err();
        assert!(
            matches!(&e, ReconError::Config(m) if m.contains("GL_RULES_PATH") && m.contains("fee")),
            "{e}"
        );
    }
}
