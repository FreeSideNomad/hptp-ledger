//! A run profile: a TOML file under `harness/profiles/` (spec, "Profiles").
//!
//! ```toml
//! name = "ci"
//! stack = "local"                     # or "deployed"
//! seed = 20270128
//! accounts = 200
//! later_share = 0.05                  # optional, default 0.05
//! commands_per_day = 10
//! first_day = "2027-01-28"
//! last_day = "2027-03-03"
//! faults = "all"                      # "all" | "consumer_restarts" | "none" | a table of flags
//! drain_timeout_secs = 300
//! postings_sample = 0.01              # optional, default 1: V4's and V6's per-account postings
//! full_volume_days = [{ from = "2027-01-01", to = "2027-01-02" }]   # optional, inclusive
//! api_replicas = 1                    # optional (profiling plan): 1–8, the api's replicas
//! api_db_connections = 8              # optional: 1–64, each api's database connections
//!                                     #   (default: deployed 8, local 1)
//! prepared_statements = true          # optional: the statement cache (deployed on, local off)
//! intake = "online"  # optional: "online" (default), "batch" (the postings go in as files) or "mixed"
//! online_share = 0.5  # mixed only: 0 < share < 1, the accounts that post online
//! batch_lines = 1000000               # optional: 1–1,000,000, the most lines per file
//! [[transits]]
//! id = 1
//! zone = "America/Toronto"
//! [load]                              # optional
//! kind = "closed"                     # c = 32   |   kind = "open", rate = 500.0
//!                                     #   |   kind = "staircase", start, step, steps (or max),
//!                                     #       step_secs, warmup_secs, history_c (plan 13)
//! [thresholds]                        # optional; none set in any profile yet
//! [profiling]                         # optional; every field has a default (Profiling)
//! enabled = false                     # the extras: auto_explain, track_planning, the waits
//! window = "full_volume"              # or "run"
//! ```
//!
//! (The top-level keys go before the first table, as TOML reads them.)

use std::fmt;
use std::ops::Range;
use std::path::Path;
use std::time::Duration;

use jiff::civil::Date;
use jiff::tz::TimeZone;
use jiff::{Timestamp, ToSpan};
use serde::{Deserialize, Serialize};

use crate::stair::{DEFAULT_HISTORY_C, StairPlan};

/// The offset limit, in seconds: every transit's offset stays within UTC-11 and UTC+11 at every
/// instant of the run, so 12:00 UTC is the same date in every transit (spec, "Transits").
const MAX_OFFSET_SECS: i32 = 11 * 3600;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StackKind {
    Local,
    Deployed,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", try_from = "RawLoad")]
pub enum Load {
    /// `c` accounts in flight at once.
    Closed { c: u32 },
    /// A target rate in commands per second.
    Open { rate: f64 },
    /// A staircase of offered rates on the stair day (plan 13); closed loop at `history_c`
    /// outside it.
    Staircase(StairPlan),
}

/// `[load]` as written: a staircase may give `max` instead of `steps`.
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
enum RawLoad {
    Closed { c: u32 },
    Open { rate: f64 },
    Staircase(RawStair),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawStair {
    start: f64,
    step: f64,
    steps: Option<u32>,
    /// The top rate: `steps = floor((max − start) / step) + 1`.
    max: Option<f64>,
    step_secs: u32,
    #[serde(default)]
    warmup_secs: u32,
    #[serde(default = "default_history_c")]
    history_c: u32,
}

fn default_history_c() -> u32 {
    DEFAULT_HISTORY_C
}

impl TryFrom<RawLoad> for Load {
    type Error = String;

    fn try_from(raw: RawLoad) -> Result<Load, String> {
        Ok(match raw {
            RawLoad::Closed { c } => Load::Closed { c },
            RawLoad::Open { rate } => Load::Open { rate },
            RawLoad::Staircase(r) => {
                let steps = match (r.steps, r.max) {
                    (Some(n), None) => n,
                    (None, Some(max)) => {
                        let n = (max - r.start) / r.step;
                        if !(n.is_finite() && n >= 0.0 && r.step > 0.0) {
                            return Err(format!(
                                "staircase max {max} must be at least start {} (step {} above 0)",
                                r.start, r.step
                            ));
                        }
                        // a hair over, so 4000 from 500 by 500 is 8 steps whatever the rounding
                        (n + 1e-9).floor() as u32 + 1
                    }
                    _ => return Err("staircase: give steps or max, one of them".into()),
                };
                Load::Staircase(StairPlan {
                    start: r.start,
                    step: r.step,
                    steps,
                    step_secs: r.step_secs,
                    warmup_secs: r.warmup_secs,
                    history_c: r.history_c,
                })
            }
        })
    }
}

impl Default for Load {
    fn default() -> Self {
        Load::Closed { c: 32 }
    }
}

/// Which failures a run injects (spec, "Failures and repairs injected"); Task 7 implements them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FaultSet {
    /// The poisoned product: cohorts A and B, the TSQ retry and cancel.
    pub day_end_failure: bool,
    pub service_kill: bool,
    pub connect_kill: bool,
    pub consumer_kills: bool,
    pub rewritten_event: bool,
}

impl Default for FaultSet {
    fn default() -> Self {
        FaultSet::none()
    }
}

impl FaultSet {
    pub const fn all() -> Self {
        FaultSet {
            day_end_failure: true,
            service_kill: true,
            connect_kill: true,
            consumer_kills: true,
            rewritten_event: true,
        }
    }

    pub const fn none() -> Self {
        FaultSet {
            day_end_failure: false,
            service_kill: false,
            connect_kill: false,
            consumer_kills: false,
            rewritten_event: false,
        }
    }

    pub const fn consumer_restarts_only() -> Self {
        FaultSet {
            consumer_kills: true,
            ..FaultSet::none()
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RawFaults {
    Preset(String),
    Table(FaultSet),
}

/// Pass thresholds (spec, "Pass criteria" 3). Every field is unset in every profile until the
/// first `throughput` baseline.
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Thresholds {
    pub min_median_throughput: Option<f64>,
    pub max_p99_accept_ms: Option<f64>,
    pub max_p99_publish_ms: Option<f64>,
    pub max_roll_s: Option<f64>,
    pub max_output_lag_s: Option<f64>,
}

/// The roles whose CPU a run may flame-graph (`[profiling].cpu_roles`).
pub const CPU_ROLES: [&str; 7] = [
    "api",
    "batch-worker",
    "sweep",
    "gl",
    "readstore",
    "archiver",
    "recon",
];

/// When the profiled window is open (`[profiling].window`; profiling spec, "The per-run
/// profile report").
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Window {
    /// The full-volume days' intake (every day's, if the profile has no `full_volume_days`):
    /// the phases `intake` and `barrier` on a day that carries commands (a `fault` step is
    /// outside it, as in plan 11's window).
    #[default]
    FullVolume,
    /// The whole run, from its setup to its end.
    Run,
}

/// The run profile's `[profiling]` table (profiling spec, "The per-run profile report"),
/// which `POST /runs`' `profiling` override changes field by field.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Profiling {
    /// The extras on or off: `auto_explain`, `pg_stat_statements.track_planning` and the
    /// `pg_stat_activity` sampler. Off, the run still sets them (off) at its start.
    pub enabled: bool,
    pub window: Window,
    /// `auto_explain.log_min_duration`, in milliseconds.
    pub auto_explain_ms: u32,
    /// `auto_explain.sample_rate`, 0 to 1.
    pub auto_explain_sample: f64,
    /// The `pg_stat_activity` samples a second, 1 to 100.
    pub wait_sample_hz: u32,
    /// The roles to flame-graph, from [`CPU_ROLES`].
    pub cpu_roles: Vec<String>,
    /// The length of each flame graph's profile, 1 to 600 s.
    pub cpu_seconds: u32,
}

impl Default for Profiling {
    fn default() -> Self {
        Profiling {
            enabled: false,
            window: Window::FullVolume,
            auto_explain_ms: 5,
            auto_explain_sample: 0.01,
            wait_sample_hz: 10,
            cpu_roles: vec![],
            cpu_seconds: 30,
        }
    }
}

impl Profiling {
    /// Each field within its range, or why not.
    pub fn validate(&self) -> Result<(), String> {
        if !(1..=100).contains(&self.wait_sample_hz) {
            return Err(format!(
                "profiling.wait_sample_hz {} is out of range 1–100",
                self.wait_sample_hz
            ));
        }
        if self.auto_explain_ms > 3_600_000 {
            return Err(format!(
                "profiling.auto_explain_ms {} is above 3,600,000 (an hour)",
                self.auto_explain_ms
            ));
        }
        if !(0.0..=1.0).contains(&self.auto_explain_sample) {
            return Err(format!(
                "profiling.auto_explain_sample {} is out of range 0–1",
                self.auto_explain_sample
            ));
        }
        if !(1..=600).contains(&self.cpu_seconds) {
            return Err(format!(
                "profiling.cpu_seconds {} is out of range 1–600",
                self.cpu_seconds
            ));
        }
        if let Some(r) = self
            .cpu_roles
            .iter()
            .find(|r| !CPU_ROLES.contains(&r.as_str()))
        {
            return Err(format!(
                "profiling.cpu_roles: no role {r} (one of {})",
                CPU_ROLES.join(", ")
            ));
        }
        Ok(())
    }
}

/// How a run's postings go in (`intake`): one request each, or as batch files.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Intake {
    /// `POST /accounts/{id}/deposits` and `/withdrawals`, one command each.
    #[default]
    Online,
    /// `PUT /batches/{batch_id}`: the day's postings in files of at most `batch_lines` lines
    /// (docs/design/batch-intake.md, "Testing and measurement"); the openings stay online.
    Batch,
    /// A seeded `online_share` of the accounts posts online at the load's shape; the rest post as
    /// batch files, concurrently (docs/design/batch-intake.md, "Mixed measurement").
    Mixed,
}

/// A batch file's most lines (`BATCH_MAX_LINES`), and `batch_lines`' default.
pub const MAX_BATCH_LINES: u32 = 1_000_000;

/// Mixed intake: `online_share`'s default.
pub const DEFAULT_ONLINE_SHARE: f64 = 0.5;

/// The api's replicas, 1 to this (`api_replicas`).
pub const MAX_API_REPLICAS: u32 = 8;
/// Each api's database connections, 1 to this (`api_db_connections`; the service's own limit).
pub const MAX_API_DB_CONNECTIONS: u32 = 64;

/// `api_replicas` and `api_db_connections` within their ranges, or why not.
pub fn check_api(api_replicas: u32, api_db_connections: u32) -> Result<(), String> {
    if !(1..=MAX_API_REPLICAS).contains(&api_replicas) {
        return Err(format!(
            "api_replicas {api_replicas} is out of range 1–{MAX_API_REPLICAS}"
        ));
    }
    if !(1..=MAX_API_DB_CONNECTIONS).contains(&api_db_connections) {
        return Err(format!(
            "api_db_connections {api_db_connections} is out of range 1–{MAX_API_DB_CONNECTIONS}"
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq)]
pub struct Profile {
    pub name: String,
    pub stack: StackKind,
    pub seed: u64,
    /// (transit number, IANA time zone)
    pub transits: Vec<(i32, String)>,
    pub accounts: u32,
    pub later_share: f64,
    pub commands_per_day: u32,
    /// Half-open ranges of days that carry commands; `None` means every day does.
    pub full_volume_days: Option<Vec<Range<Date>>>,
    pub first_day: Date,
    pub last_day: Date,
    pub load: Load,
    pub faults: FaultSet,
    pub drain_timeout: Duration,
    pub thresholds: Thresholds,
    /// The share of accounts whose postings V4 and V6 compare one by one, a seeded sample
    /// ([`crate::verify::Sample`]); 1 is every account. Positions and versions are checked for
    /// every account whatever it is (spec, V4: a 1% sample in `throughput`).
    pub postings_sample: f64,
    /// The api's replicas (profiling spec, "Capacity: `API_REPLICAS`"), 1 to 8.
    pub api_replicas: u32,
    /// Each api's database connections (`API_DB_CONNECTIONS`), 1 to 64; left out, the stack's
    /// default ([`api_defaults`]: deployed 8, local 1).
    pub api_db_connections: u32,
    /// The service's statement cache (`PREPARED_STATEMENTS` on or off); left out, the stack's
    /// default ([`api_defaults`]: deployed on, local off).
    pub prepared_statements: bool,
    pub profiling: Profiling,
    /// How the postings go in.
    pub intake: Intake,
    /// The most lines per batch file, 1 to [`MAX_BATCH_LINES`] (`intake = "batch"`).
    pub batch_lines: u32,
    /// Mixed intake: the share of the accounts that post online, above 0 and below 1. Unused on
    /// another intake.
    pub online_share: f64,
}

#[derive(Debug)]
pub enum ProfileError {
    Io(std::io::Error),
    Parse(String),
    Invalid(String),
    UnknownZone {
        transit: i32,
        zone: String,
    },
    ZoneOffset {
        transit: i32,
        zone: String,
        offset_secs: i32,
        at: Timestamp,
    },
}

impl fmt::Display for ProfileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ProfileError::Io(e) => write!(f, "cannot read the profile: {e}"),
            ProfileError::Parse(e) => write!(f, "cannot parse the profile: {e}"),
            ProfileError::Invalid(e) => write!(f, "invalid profile: {e}"),
            ProfileError::UnknownZone { transit, zone } => {
                write!(f, "transit {transit}: unknown time zone {zone}")
            }
            ProfileError::ZoneOffset {
                transit,
                zone,
                offset_secs,
                at,
            } => write!(
                f,
                "transit {transit}: zone {zone} has offset {offset_secs} s at {at}, \
                 outside UTC-11..UTC+11"
            ),
        }
    }
}

impl std::error::Error for ProfileError {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTransit {
    id: i32,
    zone: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRange {
    from: Date,
    to: Date,
}

fn default_later_share() -> f64 {
    0.05
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Raw {
    name: String,
    stack: StackKind,
    seed: u64,
    transits: Vec<RawTransit>,
    accounts: u32,
    #[serde(default = "default_later_share")]
    later_share: f64,
    commands_per_day: u32,
    full_volume_days: Option<Vec<RawRange>>,
    first_day: Date,
    last_day: Date,
    #[serde(default)]
    load: Load,
    faults: RawFaults,
    drain_timeout_secs: u64,
    #[serde(default)]
    thresholds: Thresholds,
    #[serde(default = "default_postings_sample")]
    postings_sample: f64,
    #[serde(default = "one")]
    api_replicas: u32,
    /// Left out: the stack's default ([`api_defaults`]).
    api_db_connections: Option<u32>,
    prepared_statements: Option<bool>,
    #[serde(default)]
    profiling: Profiling,
    #[serde(default)]
    intake: Intake,
    #[serde(default = "max_batch_lines")]
    batch_lines: u32,
    #[serde(default)]
    online_share: Option<f64>,
}

fn max_batch_lines() -> u32 {
    MAX_BATCH_LINES
}

fn one() -> u32 {
    1
}

/// The api's settings a profile gets when it leaves them out: `(api_db_connections,
/// prepared_statements)`. The deployed stack's are the service's defaults, the profiling runs'
/// winners (8 connections, the statement cache on); the local stack runs the ledger in-process
/// with one connection and no cache, and refuses anything else.
pub fn api_defaults(stack: StackKind) -> (u32, bool) {
    match stack {
        StackKind::Deployed => (8, true),
        StackKind::Local => (1, false),
    }
}

fn default_postings_sample() -> f64 {
    1.0
}

impl Profile {
    pub fn load(path: impl AsRef<Path>) -> Result<Profile, ProfileError> {
        let text = std::fs::read_to_string(path).map_err(ProfileError::Io)?;
        Profile::parse(&text)
    }

    pub fn parse(text: &str) -> Result<Profile, ProfileError> {
        let raw: Raw = toml::from_str(text).map_err(|e| ProfileError::Parse(e.to_string()))?;
        let faults = match raw.faults {
            RawFaults::Table(t) => t,
            RawFaults::Preset(p) => match p.as_str() {
                "all" => FaultSet::all(),
                "none" => FaultSet::none(),
                "consumer_restarts" => FaultSet::consumer_restarts_only(),
                other => {
                    return Err(ProfileError::Invalid(format!("unknown fault set {other}")));
                }
            },
        };
        let mut full_volume_days = None;
        if let Some(ranges) = raw.full_volume_days {
            let mut out = Vec::new();
            for r in ranges {
                if r.to < r.from {
                    return Err(ProfileError::Invalid(format!(
                        "full_volume_days {}..{} is backwards",
                        r.from, r.to
                    )));
                }
                // the file's `to` is inclusive
                let end = r.to.checked_add(1.day()).map_err(invalid)?;
                out.push(r.from..end);
            }
            full_volume_days = Some(out);
        }
        if raw.online_share.is_some() && raw.intake != Intake::Mixed {
            return Err(ProfileError::Invalid(
                "online_share: only with intake = \"mixed\"".into(),
            ));
        }
        let profile = Profile {
            name: raw.name,
            stack: raw.stack,
            seed: raw.seed,
            transits: raw.transits.into_iter().map(|t| (t.id, t.zone)).collect(),
            accounts: raw.accounts,
            later_share: raw.later_share,
            commands_per_day: raw.commands_per_day,
            full_volume_days,
            first_day: raw.first_day,
            last_day: raw.last_day,
            load: raw.load,
            faults,
            drain_timeout: Duration::from_secs(raw.drain_timeout_secs),
            thresholds: raw.thresholds,
            postings_sample: raw.postings_sample,
            api_replicas: raw.api_replicas,
            api_db_connections: raw.api_db_connections.unwrap_or(api_defaults(raw.stack).0),
            prepared_statements: raw.prepared_statements.unwrap_or(api_defaults(raw.stack).1),
            profiling: raw.profiling,
            intake: raw.intake,
            batch_lines: raw.batch_lines,
            online_share: raw.online_share.unwrap_or(DEFAULT_ONLINE_SHARE),
        };
        profile.validate()?;
        Ok(profile)
    }

    fn validate(&self) -> Result<(), ProfileError> {
        if self.last_day < self.first_day {
            return Err(ProfileError::Invalid("last_day is before first_day".into()));
        }
        if self.transits.is_empty() {
            return Err(ProfileError::Invalid("no transits".into()));
        }
        let mut ids: Vec<i32> = self.transits.iter().map(|t| t.0).collect();
        ids.sort_unstable();
        ids.dedup();
        if ids.len() != self.transits.len() {
            return Err(ProfileError::Invalid("duplicate transit id".into()));
        }
        if self.accounts == 0 {
            return Err(ProfileError::Invalid("no accounts".into()));
        }
        if !(self.postings_sample > 0.0 && self.postings_sample <= 1.0) {
            return Err(ProfileError::Invalid(
                "postings_sample must be in (0, 1]".into(),
            ));
        }
        if !(0.0..1.0).contains(&self.later_share) {
            return Err(ProfileError::Invalid(
                "later_share must be in [0, 1)".into(),
            ));
        }
        check_api(self.api_replicas, self.api_db_connections).map_err(ProfileError::Invalid)?;
        self.profiling.validate().map_err(ProfileError::Invalid)?;
        self.check_staircase().map_err(ProfileError::Invalid)?;
        self.check_batch().map_err(ProfileError::Invalid)?;
        self.check_zones()
    }

    /// Every zone's offset must stay within UTC-11..UTC+11 from `first_day` 00:00 UTC to the
    /// final clock move (`last_day + 1`, 12:00 UTC), sampled hourly (offsets change on
    /// transitions that last far longer than an hour).
    fn check_zones(&self) -> Result<(), ProfileError> {
        let start = utc_instant(self.first_day, 0)?;
        let end = utc_instant(self.last_day.checked_add(1.day()).map_err(invalid)?, 12)?;
        for (transit, zone) in &self.transits {
            let tz = TimeZone::get(zone).map_err(|_| ProfileError::UnknownZone {
                transit: *transit,
                zone: zone.clone(),
            })?;
            let mut t = start.as_second();
            while t <= end.as_second() {
                let at = Timestamp::from_second(t).map_err(invalid)?;
                let offset_secs = tz.to_offset(at).seconds();
                if offset_secs.abs() > MAX_OFFSET_SECS {
                    return Err(ProfileError::ZoneOffset {
                        transit: *transit,
                        zone: zone.clone(),
                        offset_secs,
                        at,
                    });
                }
                t += 3600;
            }
        }
        Ok(())
    }

    /// A staircase's own rules (plan 13 spec, "Shape and validation"): its plan's ranges and
    /// limits, and no faults (a kill on the stair day would be measured as capacity). The rules
    /// that need the accounts are the run's start checks
    /// ([`crate::control::staircase_checks`]).
    pub fn check_staircase(&self) -> Result<(), String> {
        let Load::Staircase(plan) = &self.load else {
            return Ok(());
        };
        plan.validate()?;
        if self.faults != FaultSet::none() {
            return Err("a staircase runs with faults \"none\" only".into());
        }
        Ok(())
    }

    /// `batch_lines` within its range; a batch or mixed run has no faults (its batch postings are
    /// not sent one by one, so a kill or a failure cohort has nothing to act on); a batch run has
    /// no staircase; a mixed run's `online_share` is above 0 and below 1.
    pub fn check_batch(&self) -> Result<(), String> {
        if !(1..=MAX_BATCH_LINES).contains(&self.batch_lines) {
            return Err(format!(
                "batch_lines {} is out of range 1–{MAX_BATCH_LINES}",
                self.batch_lines
            ));
        }
        match self.intake {
            Intake::Online => Ok(()),
            _ if self.faults != FaultSet::none() => Err(format!(
                "a {} run runs with faults \"none\" only",
                if self.intake == Intake::Batch {
                    "batch"
                } else {
                    "mixed"
                }
            )),
            Intake::Batch if matches!(self.load, Load::Staircase(_)) => {
                Err("a batch run has no staircase".into())
            }
            Intake::Mixed if !(self.online_share > 0.0 && self.online_share < 1.0) => Err(format!(
                "online_share {} must be above 0 and below 1",
                self.online_share
            )),
            _ => Ok(()),
        }
    }

    /// The days that carry generated commands, in order.
    pub fn command_days(&self) -> impl Iterator<Item = Date> + '_ {
        let mut d = Some(self.first_day);
        std::iter::from_fn(move || {
            let cur = d.filter(|c| *c <= self.last_day)?;
            d = cur.checked_add(1.day()).ok();
            Some(cur)
        })
        .filter(|d| self.has_commands(*d))
    }

    /// A staircase's stair day: the last day that carries commands. `None` for any other load
    /// (or a staircase with no command day).
    pub fn stair_day(&self) -> Option<Date> {
        match self.load {
            Load::Staircase(_) => self.command_days().last(),
            _ => None,
        }
    }

    /// The command days before the stair day (its history days); 0 when the load is not a
    /// staircase.
    pub fn history_days(&self) -> u32 {
        if self.stair_day().is_some() {
            self.history_days_if_staircase()
        } else {
            0
        }
    }

    /// The history days the profile would have under a staircase: its command days but the
    /// last (`GET /profiles`).
    pub fn history_days_if_staircase(&self) -> u32 {
        (self.command_days().count() as u32).saturating_sub(1)
    }

    /// Is `day` measured (the headline, the WAL window, the profiling window)? A staircase's
    /// stair day only; otherwise every day that carries commands.
    pub fn is_measured_day(&self, day: Date) -> bool {
        match self.load {
            Load::Staircase(_) => self.stair_day() == Some(day),
            _ => self.has_commands(day),
        }
    }

    /// Does `day` carry generated commands (every day, or only the full-volume days)?
    pub fn has_commands(&self, day: Date) -> bool {
        match &self.full_volume_days {
            None => true,
            Some(ranges) => ranges.iter().any(|r| r.contains(&day)),
        }
    }
}

fn invalid(e: impl fmt::Display) -> ProfileError {
    ProfileError::Invalid(e.to_string())
}

fn utc_instant(day: Date, hour: i8) -> Result<Timestamp, ProfileError> {
    Ok(day
        .at(hour, 0, 0, 0)
        .in_tz("UTC")
        .map_err(invalid)?
        .timestamp())
}
