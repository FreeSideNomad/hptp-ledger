//! The run's control (design, "The control API"): one run at a time on a stack, its live
//! state, its stop, and its results files. [`RunControl`] is shared by `hptp-load run`, which
//! prints the snapshots, and `hptp-load serve` ([`crate::api`]).
//!
//! A [`Run`] is one run's live state, fed by the driver and the sampler. A [`Backend`] is what
//! runs a profile on a stack: [`LocalBackend`] starts a new `Local` stack per run;
//! [`DeployedBackend`] runs on the deployed stack, which [`RunControl::reset`] recreates.
//!
//! Each run writes `runs/<UTC start>-<profile>/` (the run's id): `config.json` at its start,
//! then `results.json`, `findings.json` and `latency.hlog` once it ends.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;
use harness_model::Model;
use jiff::Timestamp;
use jiff::civil::Date;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::drive::Driver;
use crate::measure::{self, Criterion, FindingCounts, Measure, Snapshot};
use crate::observe::Observer;
use crate::profile::{
    FaultSet, Intake, Load, Profile, Profiling, StackKind, Thresholds, Window, check_api,
};
use crate::profiling::{self, Profiler};
use crate::stack::Stack;
use crate::stack::deployed::Deployed;
use crate::stack::local::{self, Local};
use crate::stair::{MAX_DAY_COMMANDS, StairPlan};
use crate::verify::{Check, Finding};

/// Where a run is (`Status.state`). The last three are ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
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

/// What a running run is doing (`Status.phase`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Setup,
    Opening,
    Intake,
    Barrier,
    Fault,
    LastDay,
    Drain,
    Verify,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Criteria {
    pub correctness: Criterion,
    pub liveness: Criterion,
    pub performance: Criterion,
}

/// The control API's `Status`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Status {
    pub run_id: String,
    pub profile: String,
    pub seed: u64,
    pub stack: StackKind,
    pub state: RunState,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub day: Option<Date>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub phase: Option<Phase>,
    pub started_at: Timestamp,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub ended_at: Option<Timestamp>,
    pub criteria: Criteria,
}

/// The load shape (`params.shape`, and the `shape` override): `{"closed": {"c": 32}}`,
/// `{"open": {"rate": 500.0}}` or `{"staircase": {"start", "step", "steps", "step_secs",
/// "warmup_secs", "history_c"}}` (plan 13; `max` is TOML only).
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase", deny_unknown_fields)]
pub enum Shape {
    Closed { c: u32 },
    Open { rate: f64 },
    Staircase(StairPlan),
}

impl From<Load> for Shape {
    fn from(l: Load) -> Shape {
        match l {
            Load::Closed { c } => Shape::Closed { c },
            Load::Open { rate } => Shape::Open { rate },
            Load::Staircase(p) => Shape::Staircase(p),
        }
    }
}

impl From<Shape> for Load {
    fn from(s: Shape) -> Load {
        match s {
            Shape::Closed { c } => Load::Closed { c },
            Shape::Open { rate } => Load::Open { rate },
            Shape::Staircase(p) => Load::Staircase(p),
        }
    }
}

/// `POST /runs`' `overrides`. A new override is a field here, a rule in
/// [`Overrides::validate`] (which sees the whole set, for rules across fields) and a line in
/// [`Overrides::apply`].
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Overrides {
    /// The batch workers per batch-worker container (`BATCH_WORKERS`).
    pub workers: Option<u32>,
    /// The batch-worker containers (the deployed stack only).
    pub worker_containers: Option<u32>,
    /// Each batch worker's group, 1–50 (`BATCH_GROUP`; the deployed stack only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_group: Option<u32>,
    /// The batch rate cap, lines a second for each container, 0 (off) to 1,000,000
    /// (`BATCH_MAX_LINES_PER_S`; the deployed stack only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_max_lines_per_s: Option<u32>,
    pub accounts: Option<u32>,
    pub commands_per_day: Option<u32>,
    pub shape: Option<Shape>,
    /// The history days' commands per account, 0–10,000 (plan 13): a staircase only, spread
    /// over its history days (`commands_per_day = ceil(H / history_days)`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_per_account: Option<u32>,
    /// Mixed intake: the share of the accounts that post online, above 0 and below 1; a mixed
    /// profile only ([`check_online_share`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub online_share: Option<f64>,
    /// The api's replicas, 1–8 (profiling spec; the deployed stack only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_replicas: Option<u32>,
    /// Each api's database connections, 1–64 (`API_DB_CONNECTIONS`; the deployed stack only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_db_connections: Option<u32>,
    /// The service's statement cache (`PREPARED_STATEMENTS`; the deployed stack only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prepared_statements: Option<bool>,
    /// The `[profiling]` fields given, each over the profile's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profiling: Option<ProfilingOverrides>,
}

/// The `profiling` override: any of the `[profiling]` table's fields.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProfilingOverrides {
    pub enabled: Option<bool>,
    pub window: Option<Window>,
    pub auto_explain_ms: Option<u32>,
    pub auto_explain_sample: Option<f64>,
    pub wait_sample_hz: Option<u32>,
    pub cpu_roles: Option<Vec<String>>,
    pub cpu_seconds: Option<u32>,
}

impl ProfilingOverrides {
    /// `base` with the fields given replaced.
    pub fn over(&self, mut base: Profiling) -> Profiling {
        if let Some(v) = self.enabled {
            base.enabled = v;
        }
        if let Some(v) = self.window {
            base.window = v;
        }
        if let Some(v) = self.auto_explain_ms {
            base.auto_explain_ms = v;
        }
        if let Some(v) = self.auto_explain_sample {
            base.auto_explain_sample = v;
        }
        if let Some(v) = self.wait_sample_hz {
            base.wait_sample_hz = v;
        }
        if let Some(v) = &self.cpu_roles {
            base.cpu_roles = v.clone();
        }
        if let Some(v) = self.cpu_seconds {
            base.cpu_seconds = v;
        }
        base
    }
}

impl Overrides {
    /// Each override within its range (design, "The control API"): workers 1–64,
    /// worker_containers 1–8 and their product at most [`MAX_WORKERS_TOTAL`], batch_group
    /// 1–50, the database
    /// connections within [`MAX_CONNECTIONS`] ([`check_total`]), accounts 1–1,000,000,
    /// commands_per_day 1–1,000, c ≥ 1, rate > 0.
    pub fn validate(&self) -> Result<(), String> {
        let range = |name: &str, v: Option<u32>, lo: u32, hi: u32| match v {
            Some(v) if !(lo..=hi).contains(&v) => {
                Err(format!("{name} {v} is out of range {lo}–{hi}"))
            }
            _ => Ok(()),
        };
        range("workers", self.workers, 1, 64)?;
        range("worker_containers", self.worker_containers, 1, 8)?;
        range("batch_group", self.batch_group, 1, MAX_BATCH_GROUP)?;
        range(
            "batch_max_lines_per_s",
            self.batch_max_lines_per_s,
            0,
            MAX_BATCH_LINES_PER_S,
        )?;
        range("accounts", self.accounts, 1, 1_000_000)?;
        range("commands_per_day", self.commands_per_day, 1, 1_000)?;
        // the shape it needs, and its history days: the start checks ([`staircase_checks`])
        range(
            "history_per_account",
            self.history_per_account,
            0,
            MAX_HISTORY_PER_ACCOUNT,
        )?;
        if let (Some(c), Some(h)) = (self.commands_per_day, self.history_per_account) {
            return Err(format!(
                "commands_per_day {c} and history_per_account {h}: give one of them"
            ));
        }
        let (replicas, connections) = (
            self.api_replicas.unwrap_or(1),
            self.api_db_connections.unwrap_or(1),
        );
        check_api(replicas, connections)?;
        // a lower bound here (a missing value counts as 1); the run's start checks the
        // effective shape
        check_total(
            WorkerShape {
                workers: self.workers.unwrap_or(1),
                containers: self.worker_containers.unwrap_or(1),
                group: self.batch_group.unwrap_or(BATCH_GROUP),
                max_lines_per_s: 0,
            },
            replicas,
            connections,
        )?;
        if let Some(p) = &self.profiling {
            // each field's range does not depend on the others: checked over the defaults
            p.over(Profiling::default()).validate()?;
        }
        if let Some(s) = self.online_share
            && !(s > 0.0 && s < 1.0)
        {
            return Err(format!("online_share {s} must be above 0 and below 1"));
        }
        match self.shape {
            Some(Shape::Closed { c: 0 }) => Err("shape closed: c must be 1 at least".into()),
            Some(Shape::Open { rate }) if !(rate.is_finite() && rate > 0.0) => {
                Err(format!("shape open: rate {rate} must be above 0"))
            }
            Some(Shape::Staircase(p)) => p.validate(),
            _ => Ok(()),
        }
    }

    /// The run's worker shape: the overrides over the stack's default (`default`: its workers
    /// per container, [`Backend::default_worker_containers`] and [`BATCH_GROUP`]).
    pub fn worker_shape(&self, default: WorkerShape) -> WorkerShape {
        WorkerShape {
            workers: self.workers.unwrap_or(default.workers),
            containers: self.worker_containers.unwrap_or(default.containers),
            group: self.batch_group.unwrap_or(default.group),
            max_lines_per_s: self
                .batch_max_lines_per_s
                .unwrap_or(default.max_lines_per_s),
        }
    }

    /// The effective parameters: the overrides over the profile (and the stack's default worker
    /// shape, `default`), and the profile to run.
    pub fn apply(
        &self,
        mut profile: Profile,
        seed: Option<u64>,
        default: WorkerShape,
    ) -> (Profile, Params) {
        if let Some(s) = seed {
            profile.seed = s;
        }
        if let Some(a) = self.accounts {
            profile.accounts = a;
        }
        if let Some(c) = self.commands_per_day {
            profile.commands_per_day = c;
        }
        if let Some(s) = self.shape {
            profile.load = s.into();
        }
        if let Some(h) = self.history_per_account {
            // with no history day the start checks refuse H > 0 ([`staircase_checks`])
            let days = profile.history_days();
            profile.commands_per_day = match (h, days) {
                (0, _) => 0,
                (_, 0) => profile.commands_per_day,
                (h, d) => h.div_ceil(d),
            };
        }
        if let Some(s) = self.online_share {
            profile.online_share = s;
        }
        if let Some(n) = self.api_replicas {
            profile.api_replicas = n;
        }
        if let Some(n) = self.api_db_connections {
            profile.api_db_connections = n;
        }
        if let Some(on) = self.prepared_statements {
            profile.prepared_statements = on;
        }
        if let Some(p) = &self.profiling {
            profile.profiling = p.over(profile.profiling);
        }
        let WorkerShape {
            workers,
            containers: worker_containers,
            group: batch_group,
            max_lines_per_s: batch_max_lines_per_s,
        } = self.worker_shape(default);
        let params = Params {
            profile: profile.name.clone(),
            seed: profile.seed,
            workers,
            worker_containers,
            workers_total: workers * worker_containers,
            batch_group,
            batch_max_lines_per_s,
            accounts: profile.accounts,
            commands_per_day: profile.commands_per_day,
            shape: profile.load.into(),
            history_days: profile.history_days(),
            history_commands_per_account: profile.commands_per_day as u64
                * profile.history_days() as u64,
            stair_draws: match profile.load {
                Load::Staircase(p) => Some(p.total()),
                _ => None,
            },
            api_replicas: profile.api_replicas,
            api_db_connections: profile.api_db_connections,
            prepared_statements: profile.prepared_statements,
            profiling: profile.profiling.clone(),
            intake: profile.intake,
            online_share: (profile.intake == Intake::Mixed).then_some(profile.online_share),
        };
        (profile, params)
    }
}

/// The content type of a report file the API serves from a run's folder, or `None` for any
/// other name: `flame-<role>-<host>.svg` (role `[a-z]+`, host `[A-Za-z0-9_.-]+`),
/// `auto_explain.log` and `profile.md`. No path separator and no `..` can pass.
pub fn report_file_type(name: &str) -> Option<&'static str> {
    match name {
        "auto_explain.log" => return Some("text/plain; charset=utf-8"),
        "profile.md" => return Some("text/markdown; charset=utf-8"),
        _ => {}
    }
    let (role, host) = name
        .strip_prefix("flame-")?
        .strip_suffix(".svg")?
        .split_once('-')?;
    let ok = !role.is_empty()
        && role.chars().all(|c| c.is_ascii_lowercase())
        && !host.is_empty()
        && host
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-'))
        && !name.contains("..");
    ok.then_some("image/svg+xml")
}

/// A deployed run's batch-worker containers unless it overrides `worker_containers`: one
/// container of 8 batch workers (docs/design/batch-intake.md). Not `.env`'s
/// `WORKER_CONTAINERS`, which is only what `make up` starts.
pub const RUN_WORKER_CONTAINERS: u32 = 1;

/// Each batch worker's group unless a run overrides `batch_group` (`BATCH_GROUP`'s default in
/// the service and in compose.yaml), and its most.
pub const BATCH_GROUP: u32 = 10;
pub const MAX_BATCH_GROUP: u32 = 50;
/// The batch rate cap's most (`batch_max_lines_per_s`); 0 is off.
pub const MAX_BATCH_LINES_PER_S: u32 = 1_000_000;
/// A capped worker's longest sleep after a group (`service::config::MAX_PACE_SECS`).
pub const MAX_PACE_SECS: u32 = 10;

/// The rate cap the service accepts (`service::config::BatchConfig::from_env`): off, or a
/// group's sleep at most [`MAX_PACE_SECS`] (`group × workers ≤ 10 × cap`). Or why not.
pub fn check_cap(s: WorkerShape) -> Result<(), String> {
    if s.max_lines_per_s > 0 && s.group * s.workers > MAX_PACE_SECS * s.max_lines_per_s {
        return Err(format!(
            "batch_max_lines_per_s {} is too low for workers {} × batch_group {}: at least {} \
             (a worker would sleep more than {MAX_PACE_SECS} s after a group)",
            s.max_lines_per_s,
            s.workers,
            s.group,
            (s.group * s.workers).div_ceil(MAX_PACE_SECS)
        ));
    }
    Ok(())
}

/// The most pool connections (`api_db_connections`) a local run's in-process api may have
/// (mechanism A: the local stack's one api decides each command on its pool).
pub const LOCAL_MAX_API_DB_CONNECTIONS: u32 = 8;

/// The most batch workers a run may have in all (`workers` × `worker_containers`).
pub const MAX_WORKERS_TOTAL: u32 = 128;

/// The deployed PostgreSQL's `max_connections`: `deploy/stack/compose.yaml`, the `postgres`
/// service's `-c max_connections=300`. Change both together.
pub const MAX_CONNECTIONS: u32 = 300;

/// The connections a run's stack holds besides its workers and apis, counted from the code:
/// - sweep 1 (`service::sweep::run`);
/// - GL 2 (`gl::consumer::Io::connect`: its own database and the ledger's repair role);
/// - read store 1 (`readstore::handler`, the ledger's repair role);
/// - recon 2 (`recon::lock`'s single-writer lock and `recon::ledger`'s reads, both as the
///   ledger's repair role);
/// - Debezium 2 (its replication connection and its JDBC one);
/// - postgres-exporter 1 (the `metrics` profile);
/// - harness 4 at most at once (the driver's admin, the measure sampler's admin, the wait
///   sampler's, and one short-lived: profiling setup or finish, freshness, the outputs' repair);
/// - PostgreSQL's `superuser_reserved_connections`, 3 by default (the repair and metrics roles
///   are not superusers, so they cannot use those slots).
///
/// 13 connections + 3 reserved = 16. Each api's fixed connections are
/// [`API_FIXED_CONNECTIONS`] in [`check_total`]'s api term, not counted here.
pub const HEADROOM_CONNECTIONS: u32 = 16;

/// Each api's batch upload pool: `BATCH_UPLOAD_CONNECTIONS`, which compose.yaml sets to this
/// value on every api (the service's default too; it accepts up to 16, which this budget
/// would not count). Change both together.
pub const BATCH_UPLOAD_CONNECTIONS: u32 = 2;

/// Each api's connections besides its pool (`API_DB_CONNECTIONS`): the operator one, the query
/// one (`QUERY_ADDR`: the account UI's read-only connection, opened on first use), the batch
/// upload pool ([`BATCH_UPLOAD_CONNECTIONS`]) and the batch read pool
/// (`service::app::BATCH_READ_CONNECTIONS`, 2).
pub const API_FIXED_CONNECTIONS: u32 = 2 + BATCH_UPLOAD_CONNECTIONS + 2;

/// Each batch-worker container's connections besides its workers' (one each): the batch
/// monitor's, and at most one transient one that counts a failed pass
/// (`intake::batch::worker`).
pub const BATCH_WORKER_CONTAINER_EXTRA: u32 = 2;

/// The run's shape within [`MAX_WORKERS_TOTAL`] and within PostgreSQL's [`MAX_CONNECTIONS`]:
/// `worker_containers × (workers +` [`BATCH_WORKER_CONTAINER_EXTRA`]`) + api_replicas ×
/// (api_db_connections +` [`API_FIXED_CONNECTIONS`]`) +` [`HEADROOM_CONNECTIONS`]. Or why not.
pub fn check_total(
    shape: WorkerShape,
    api_replicas: u32,
    api_db_connections: u32,
) -> Result<(), String> {
    let WorkerShape {
        workers: w,
        containers: n,
        ..
    } = shape;
    let total = w * n;
    if total > MAX_WORKERS_TOTAL {
        return Err(format!(
            "workers {w} × worker_containers {n} = {total} is above {MAX_WORKERS_TOTAL}"
        ));
    }
    let (r, c) = (api_replicas, api_db_connections);
    let extra = n * BATCH_WORKER_CONTAINER_EXTRA;
    let connections = total + extra + r * (c + API_FIXED_CONNECTIONS) + HEADROOM_CONNECTIONS;
    if connections > MAX_CONNECTIONS {
        return Err(format!(
            "workers {w} × worker_containers {n} + {n} × (1 monitor + 1 failed-pass count) + \
             api_replicas {r} × (api_db_connections {c} + 1 operator + 1 query + \
             {BATCH_UPLOAD_CONNECTIONS} batch upload + 2 batch read) + {HEADROOM_CONNECTIONS} \
             for the rest of the stack = {connections} database connections, above \
             PostgreSQL's max_connections {MAX_CONNECTIONS}"
        ));
    }
    Ok(())
}

/// The most history commands per account (`history_per_account`), and the most stair draws per
/// eligible account.
pub const MAX_HISTORY_PER_ACCOUNT: u32 = 10_000;
pub const MAX_STAIR_DRAWS_PER_ACCOUNT: u64 = 10_000;

/// A run's staircase rules that need the effective profile (`profile`: overrides applied) and
/// its accounts (plan 13 spec, "Shape and validation"; data-volume variables), or why not:
/// - `history_per_account` (`history`) only with a staircase, and above 0 only when there is a
///   history day;
/// - the plan valid and faults none ([`Profile::check_staircase`]);
/// - at most [`MAX_STAIR_DRAWS_PER_ACCOUNT`] stair draws per eligible account (open on or
///   before the stair day, not reserved);
/// - each history day at most [`MAX_DAY_COMMANDS`] commands (accounts × `commands_per_day`).
/// - on a mixed profile, commands_per_day at least 1, and the stair's draws plus the batch accounts × commands_per_day at most [MAX_DAY_COMMANDS].
///
/// Builds the generator for the eligible accounts: CPU work, run it off the runtime's threads.
pub fn staircase_checks(profile: &Profile, history: Option<u32>) -> Result<(), String> {
    let Load::Staircase(plan) = profile.load else {
        return match history {
            Some(h) => Err(format!(
                "history_per_account {h}: only with a staircase shape"
            )),
            None => Ok(()),
        };
    };
    if let Some(h) = history
        && h > 0
        && profile.history_days() == 0
    {
        return Err(format!(
            "history_per_account {h}: the profile has no history day before its stair day"
        ));
    }
    profile.check_staircase()?;
    let day = profile.accounts as u64 * profile.commands_per_day as u64;
    if profile.history_days() > 0 && day > MAX_DAY_COMMANDS {
        return Err(format!(
            "a history day of {} accounts × {} commands = {day} commands, more than \
             {MAX_DAY_COMMANDS} in a day",
            profile.accounts, profile.commands_per_day
        ));
    }
    let g = crate::generate::Generator::new(profile);
    let eligible = g.stair_eligible() as u64;
    let total = plan.total();
    if eligible == 0 {
        return Err("staircase: no account is open on the stair day".into());
    }
    let per = total.div_ceil(eligible);
    if per > MAX_STAIR_DRAWS_PER_ACCOUNT {
        return Err(format!(
            "staircase: {total} draws over {eligible} accounts is {per} an account, more than \
             {MAX_STAIR_DRAWS_PER_ACCOUNT} (more accounts, or a smaller stair)"
        ));
    }
    if profile.intake == Intake::Mixed {
        if profile.commands_per_day == 0 {
            return Err(
                "a mixed staircase needs commands_per_day of 1 at least: the batch \
                        accounts' postings on the stair day"
                    .into(),
            );
        }
        let batch = u64::from(g.stair_batch_accounts());
        let day = total + batch * profile.commands_per_day as u64;
        if day > MAX_DAY_COMMANDS {
            return Err(format!(
                "a mixed stair day of {total} stair draws + {batch} batch accounts × {} commands \
                 = {day} commands, more than {MAX_DAY_COMMANDS} in a day",
                profile.commands_per_day
            ));
        }
    }
    Ok(())
}

/// The `online_share` override only on a mixed profile (spec, "Mixed intake"). Or why not.
pub fn check_online_share(profile: &Profile, overrides: &Overrides) -> Result<(), String> {
    match overrides.online_share {
        Some(s) if profile.intake != Intake::Mixed => Err(format!(
            "online_share {s}: only on a mixed profile (intake = \"mixed\"), not {}",
            profile.name
        )),
        _ => Ok(()),
    }
}

/// A run's batch workers: `workers` per container, in `containers` batch-worker containers,
/// each deciding `group` lines a transaction (`BATCH_GROUP`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerShape {
    pub workers: u32,
    pub containers: u32,
    #[serde(default = "batch_group")]
    pub group: u32,
    /// The batch rate cap, lines a second for each container (`BATCH_MAX_LINES_PER_S`; 0 off).
    #[serde(default)]
    pub max_lines_per_s: u32,
}

fn batch_group() -> u32 {
    BATCH_GROUP
}

impl Params {
    pub fn worker_shape(&self) -> WorkerShape {
        WorkerShape {
            workers: self.workers,
            containers: self.worker_containers,
            group: self.batch_group,
            max_lines_per_s: self.batch_max_lines_per_s,
        }
    }
}

/// `results.json`'s `params`: the effective values, overrides applied.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Params {
    pub profile: String,
    pub seed: u64,
    /// Batch workers per batch-worker container (`BATCH_WORKERS`).
    pub workers: u32,
    pub worker_containers: u32,
    /// `workers` × `worker_containers`.
    pub workers_total: u32,
    /// Each batch worker's group (`BATCH_GROUP`); 10 in an older `results.json`.
    #[serde(default = "batch_group")]
    pub batch_group: u32,
    /// The batch rate cap (`BATCH_MAX_LINES_PER_S`); 0 (off) in an older `results.json`.
    #[serde(default)]
    pub batch_max_lines_per_s: u32,
    pub accounts: u32,
    pub commands_per_day: u32,
    pub shape: Shape,
    /// A staircase's history days (the command days before its stair day); 0 otherwise.
    #[serde(default)]
    pub history_days: u32,
    /// The history's commands per account actually driven: `commands_per_day` ×
    /// `history_days`.
    #[serde(default)]
    pub history_commands_per_account: u64,
    /// A staircase's draws on its stair day ([`StairPlan::total`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stair_draws: Option<u64>,
    /// The api's replicas (profiling spec).
    #[serde(default = "one")]
    pub api_replicas: u32,
    /// Each api's database connections (`API_DB_CONNECTIONS`).
    #[serde(default = "one")]
    pub api_db_connections: u32,
    /// The service's statement cache (`PREPARED_STATEMENTS`).
    #[serde(default)]
    pub prepared_statements: bool,
    /// The run's `[profiling]` settings.
    #[serde(default)]
    pub profiling: Profiling,
    /// How the postings went in; `online` in an older `results.json`.
    #[serde(default)]
    pub intake: Intake,
    /// Mixed intake: the share of the accounts that posted online.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub online_share: Option<f64>,
}

fn one() -> u32 {
    1
}

/// One run's live state: fed by the driver and the sampler, read by the control API.
pub struct Run {
    status: Mutex<Status>,
    /// Started by [`RunControl`]: an ended state the driver sets shows only once the results
    /// are written ([`Run::end`]), so an ended run always has them.
    managed: bool,
    stop: AtomicBool,
    /// The stop's moment (wall-clock ms), and a signal for waits that give way to it.
    stopped_at: tokio::sync::watch::Sender<Option<i64>>,
    measure: Arc<Measure>,
    snapshot: Mutex<Option<Snapshot>>,
    findings: Mutex<Vec<Finding>>,
    results: Mutex<Option<Value>>,
    /// What the run's profiling took (profiling spec): fed by the backend, read at the end.
    profiler: Arc<Profiler>,
}

impl Default for Run {
    fn default() -> Self {
        Run::new()
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

fn live_criteria(thresholds: &Thresholds) -> Criteria {
    let (performance, _) = measure::judge(thresholds, &measure::Judged::default());
    Criteria {
        correctness: Criterion::Pending,
        liveness: Criterion::Pending,
        performance: if performance == Criterion::NotSet {
            Criterion::NotSet
        } else {
            Criterion::Pending
        },
    }
}

impl Run {
    /// A run outside [`RunControl`] (the tests' driver runs).
    pub fn new() -> Run {
        Run::start(
            "test".into(),
            "test".into(),
            0,
            StackKind::Local,
            &Thresholds::default(),
            Arc::new(Measure::default()),
            false,
        )
    }

    /// A run [`RunControl`] manages, with its own measurements.
    pub fn managed(
        run_id: String,
        profile: &Profile,
        stack: StackKind,
        measure: Arc<Measure>,
    ) -> Run {
        Run::start(
            run_id,
            profile.name.clone(),
            profile.seed,
            stack,
            &profile.thresholds,
            measure,
            true,
        )
    }

    fn start(
        run_id: String,
        profile: String,
        seed: u64,
        stack: StackKind,
        thresholds: &Thresholds,
        measure: Arc<Measure>,
        managed: bool,
    ) -> Run {
        Run {
            status: Mutex::new(Status {
                run_id,
                profile,
                seed,
                stack,
                state: RunState::Preparing,
                day: None,
                phase: Some(Phase::Setup),
                started_at: Timestamp::now(),
                ended_at: None,
                criteria: live_criteria(thresholds),
            }),
            managed,
            stop: AtomicBool::new(false),
            stopped_at: tokio::sync::watch::Sender::new(None),
            measure,
            snapshot: Mutex::new(None),
            findings: Mutex::new(Vec::new()),
            results: Mutex::new(None),
            profiler: Arc::new(Profiler::default()),
        }
    }

    /// The run's profiling data.
    pub fn profiler(&self) -> Arc<Profiler> {
        self.profiler.clone()
    }

    pub fn id(&self) -> String {
        lock(&self.status).run_id.clone()
    }

    pub fn status(&self) -> Status {
        lock(&self.status).clone()
    }

    pub fn state(&self) -> RunState {
        lock(&self.status).state
    }

    pub fn day(&self) -> Option<Date> {
        lock(&self.status).day
    }

    pub fn phase(&self) -> Option<Phase> {
        lock(&self.status).phase
    }

    /// Ends the run after its current step, as `stopped`.
    pub fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
        let at = jiff::Timestamp::now().as_millisecond();
        self.stopped_at
            .send_if_modified(|s| s.is_none() && s.replace(at).is_none());
    }

    /// When the run was stopped (wall-clock ms), if it was.
    pub fn stopped_at_ms(&self) -> Option<i64> {
        *self.stopped_at.borrow()
    }

    /// Resolves once the run is stopped (at once if it already is).
    pub async fn until_stopped(&self) {
        let mut rx = self.stopped_at.subscribe();
        let _ = rx.wait_for(Option::is_some).await;
    }

    pub fn stopped(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }

    /// The state; for a managed run an ended one waits for [`Run::end`].
    pub fn set(&self, state: RunState) {
        let mut s = lock(&self.status);
        if self.managed && state.ended() {
            s.state = RunState::Verifying;
            s.phase = Some(Phase::Verify);
            return;
        }
        s.state = state;
        s.phase = match state {
            RunState::Preparing => Some(Phase::Setup),
            RunState::Draining => Some(Phase::LastDay),
            RunState::Verifying => Some(Phase::Verify),
            s if s.ended() => None,
            RunState::Running => s.phase.filter(|p| *p != Phase::Setup),
            _ => s.phase,
        };
    }

    pub fn set_day(&self, day: Date) {
        lock(&self.status).day = Some(day);
    }

    pub fn set_phase(&self, phase: Phase) {
        lock(&self.status).phase = Some(phase);
    }

    pub fn measure(&self) -> Arc<Measure> {
        self.measure.clone()
    }

    /// Findings found so far (marked with what is known to be allowed so far).
    pub fn add_findings(&self, found: &[Finding]) {
        lock(&self.findings).extend_from_slice(found);
    }

    /// The run's findings, as finally marked.
    pub fn set_findings(&self, found: Vec<Finding>) {
        *lock(&self.findings) = found;
    }

    pub fn findings(&self) -> Vec<Finding> {
        lock(&self.findings).clone()
    }

    pub fn finding_counts(&self) -> FindingCounts {
        let f = lock(&self.findings);
        let expected = f.iter().filter(|f| f.expected).count() as u64;
        FindingCounts {
            expected,
            unexpected: f.len() as u64 - expected,
        }
    }

    /// The snapshot now, from the measurements, kept as the latest.
    pub fn refresh_snapshot(&self) -> Snapshot {
        let mut s = self.measure.snapshot(
            Timestamp::now(),
            self.day(),
            self.phase(),
            self.finding_counts(),
        );
        s.db_waits = self.profiler.waits.last_30s(measure::now_ms());
        *lock(&self.snapshot) = Some(s.clone());
        s
    }

    /// The latest snapshot (taken now if none was).
    pub fn snapshot(&self) -> Snapshot {
        let kept = lock(&self.snapshot).clone();
        kept.unwrap_or_else(|| self.refresh_snapshot())
    }

    pub fn set_snapshot(&self, s: Snapshot) {
        *lock(&self.snapshot) = Some(s);
    }

    /// `results.json`, once ended.
    pub fn results(&self) -> Option<Value> {
        lock(&self.results).clone()
    }

    /// Ends the run: its results, then its state and criteria.
    pub fn end(&self, state: RunState, criteria: Criteria, results: Value) {
        *lock(&self.results) = Some(results);
        let mut s = lock(&self.status);
        s.state = state;
        s.phase = None;
        s.criteria = criteria;
        s.ended_at.get_or_insert_with(Timestamp::now);
    }

    fn ended_at_now(&self) -> Timestamp {
        *lock(&self.status)
            .ended_at
            .get_or_insert_with(Timestamp::now)
    }
}

/// What a backend's run returns.
#[derive(Clone, Debug, Default)]
pub struct Summary {
    /// `Passed`, `Failed` or `Stopped`, as the checks (correctness and liveness) decide.
    pub state: Option<RunState>,
    /// Every finding, marked.
    pub findings: Vec<Finding>,
    /// Whether the run reached its drain (liveness was judged).
    pub drained: bool,
    pub sent: u64,
    /// Commands decided (their last answer `200`, `201` or `422`).
    pub decided: u64,
    /// V3's `unresolved` findings: commands whose last attempt got `unknown` or no answer.
    pub unresolved: u64,
    /// Every attempt's answer by HTTP status (`"none"`: no answer), resends included.
    pub answers: BTreeMap<String, u64>,
    /// Attempts after a command's first.
    pub resends: u64,
    pub faults: Vec<String>,
    /// Rows of `ledger_entry` at the end.
    pub ledger_rows_end: Option<i64>,
    /// The drain's timeline and per-consumer completion (`results.json`'s `drain`).
    pub drain: Option<crate::outputs::DrainReport>,
    /// How fast the machine was (`results.json`'s `machine`).
    pub machine: crate::cpu_probe::MachineSpeed,
}

/// A stack reset's progress (`GET /stack`'s `reset`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResetState {
    pub state: ResetPhase,
    pub step: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub detail: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResetPhase {
    Running,
    Done,
    Failed,
}

/// Where a reset reports its steps.
#[derive(Clone, Default)]
pub struct ResetProgress(Arc<Mutex<Option<ResetState>>>);

impl ResetProgress {
    pub fn step(&self, step: impl Into<String>) {
        *lock(&self.0) = Some(ResetState {
            state: ResetPhase::Running,
            step: step.into(),
            detail: None,
        });
    }

    fn end(&self, r: Result<(), String>) {
        let mut s = lock(&self.0);
        let step = s.as_ref().map(|s| s.step.clone()).unwrap_or_default();
        *s = Some(match r {
            Ok(()) => ResetState {
                state: ResetPhase::Done,
                step,
                detail: None,
            },
            Err(e) => ResetState {
                state: ResetPhase::Failed,
                step,
                detail: Some(e),
            },
        });
    }

    pub fn get(&self) -> Option<ResetState> {
        lock(&self.0).clone()
    }

    fn running(&self) -> bool {
        self.get().is_some_and(|s| s.state == ResetPhase::Running)
    }
}

/// `GET /stack`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StackStatus {
    pub stack: StackKind,
    pub fresh: bool,
    pub reasons: Vec<String>,
    pub reset: Option<ResetState>,
    /// The run not ended, if any.
    pub current_run: Option<String>,
}

/// What runs a profile on a stack.
pub trait Backend: Send + Sync + 'static {
    fn kind(&self) -> StackKind;
    /// The service's batch workers when no override sets them.
    fn default_workers(&self) -> u32;
    /// The batch-worker containers when no override sets them: one on the local stack (the
    /// ledger runs in-process), [`RUN_WORKER_CONTAINERS`] on the deployed one.
    fn default_worker_containers(&self) -> u32 {
        match self.kind() {
            StackKind::Local => 1,
            StackKind::Deployed => RUN_WORKER_CONTAINERS,
        }
    }
    /// The run's worker shape when no override sets it.
    fn default_shape(&self) -> WorkerShape {
        WorkerShape {
            workers: self.default_workers(),
            containers: self.default_worker_containers(),
            group: BATCH_GROUP,
            max_lines_per_s: 0,
        }
    }
    /// The stack's container limits, as recorded with a run (`"none"` in `Local`).
    fn limits(&self) -> Value;
    /// Why the stack the next run would use is not fresh ([`crate::drive::freshness`]); empty
    /// when it is.
    fn freshness(&self) -> BoxFuture<'_, Result<Vec<String>, String>>;
    /// Runs `profile` with `shape`'s workers, feeding `run`; the driver checks freshness
    /// again.
    fn execute(
        self: Arc<Self>,
        profile: Profile,
        shape: WorkerShape,
        run: Arc<Run>,
    ) -> BoxFuture<'static, Result<Summary, String>>;
    /// Recreates the stack, reporting each step; `None` where the stack cannot be reset
    /// (`Local`: a new stack per run). The deployed reset is Task 9's.
    fn reset(
        self: Arc<Self>,
        progress: ResetProgress,
    ) -> Option<BoxFuture<'static, Result<(), String>>>;
    /// The image the ledger runs, as Docker names it (its image ID); `None` where there is no
    /// container (`Local`) or Docker does not say.
    fn ledger_image(&self) -> BoxFuture<'_, Option<String>> {
        Box::pin(async { None })
    }
}

/// Why the control refused (the control API's error codes).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ControlError {
    /// The id of the run not ended.
    RunActive(String),
    /// The profile is for another stack than the one served.
    StackMismatch {
        profile: StackKind,
        stack: StackKind,
    },
    StackNotFresh(Vec<String>),
    NoProfile(String),
    BadOverride(String),
    BadRequest(String),
    NoRun(String),
    Ended,
    NotEnded,
    /// No profile report: the run has not ended, or none was written.
    NoReport(String),
    /// A report file the run's folder does not have.
    NoFile(String),
    ResetActive,
    NotDeployed,
    Internal(String),
}

impl ControlError {
    /// The HTTP status and the error code.
    pub fn code(&self) -> (u16, &'static str) {
        match self {
            ControlError::RunActive(_) => (409, "run_active"),
            ControlError::StackMismatch { .. } => (409, "stack_mismatch"),
            ControlError::StackNotFresh(_) => (409, "stack_not_fresh"),
            ControlError::NoProfile(_) => (404, "no_profile"),
            ControlError::BadOverride(_) => (400, "bad_override"),
            ControlError::BadRequest(_) => (400, "bad_request"),
            ControlError::NoRun(_) => (404, "no_run"),
            ControlError::Ended => (409, "ended"),
            ControlError::NotEnded => (409, "not_ended"),
            ControlError::NoReport(_) => (404, "no_report"),
            ControlError::NoFile(_) => (404, "no_file"),
            ControlError::ResetActive => (409, "reset_active"),
            ControlError::NotDeployed => (409, "not_deployed"),
            ControlError::Internal(_) => (500, "internal"),
        }
    }

    pub fn message(&self) -> String {
        match self {
            ControlError::RunActive(id) => format!("run {id} is not ended"),
            ControlError::StackMismatch { profile, stack } => format!(
                "the profile is for the {} stack; this serves the {} stack",
                kind_name(*profile),
                kind_name(*stack)
            ),
            ControlError::StackNotFresh(r) => format!("the stack is not fresh: {}", r.join("; ")),
            ControlError::NoProfile(p) => format!("no profile {p}"),
            ControlError::BadOverride(e) => e.clone(),
            ControlError::BadRequest(e) => e.clone(),
            ControlError::NoRun(id) => format!("no run {id}"),
            ControlError::Ended => "the run has ended".into(),
            ControlError::NotEnded => "the run has not ended".into(),
            ControlError::NoReport(why) => why.clone(),
            ControlError::NoFile(why) => why.clone(),
            ControlError::ResetActive => "a stack reset is running".into(),
            ControlError::NotDeployed => "only the deployed stack can be reset".into(),
            ControlError::Internal(e) => e.clone(),
        }
    }
}

fn kind_name(k: StackKind) -> &'static str {
    match k {
        StackKind::Local => "local",
        StackKind::Deployed => "deployed",
    }
}

impl std::fmt::Display for ControlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code().1, self.message())
    }
}

/// `GET /profiles`' entries.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ProfileInfo {
    pub name: String,
    pub path: String,
    pub stack: StackKind,
    pub accounts: u32,
    pub first_day: Date,
    pub last_day: Date,
    /// The profile's load shape (plan 13).
    pub load: Shape,
    pub commands_per_day: u32,
    /// `"none"` when the profile injects no fault, otherwise `"some"` (a staircase needs none).
    pub faults: String,
    /// The history days the profile has under a staircase shape: its command days but the
    /// last.
    pub history_days: u32,
}

/// `GET /runs`' entries.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunSummary {
    pub run_id: String,
    pub profile: String,
    pub state: RunState,
    pub started_at: Timestamp,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub ended_at: Option<Timestamp>,
}

impl From<&Status> for RunSummary {
    fn from(s: &Status) -> RunSummary {
        RunSummary {
            run_id: s.run_id.clone(),
            profile: s.profile.clone(),
            state: s.state,
            started_at: s.started_at,
            ended_at: s.ended_at,
        }
    }
}

/// A run, live or past.
pub enum Found {
    Live(Arc<Run>),
    Past(Value),
}

/// The default Prometheus address (`PROMETHEUS_URL`).
pub const PROMETHEUS_URL: &str = "http://127.0.0.1:9090";

/// One run at a time, on one backend; the runs' files under `runs`.
#[derive(Clone)]
pub struct RunControl {
    inner: Arc<Inner>,
}

struct Inner {
    backend: Arc<dyn Backend>,
    profiles: PathBuf,
    runs: PathBuf,
    current: Mutex<Option<Arc<Run>>>,
    /// Held while a run starts, so two starts cannot both pass the checks.
    starting: tokio::sync::Mutex<()>,
    reset: ResetProgress,
    prometheus: String,
}

impl RunControl {
    pub fn new(backend: Arc<dyn Backend>, profiles: PathBuf, runs: PathBuf) -> RunControl {
        RunControl {
            inner: Arc::new(Inner {
                backend,
                profiles,
                runs,
                current: Mutex::new(None),
                starting: tokio::sync::Mutex::new(()),
                reset: ResetProgress::default(),
                prometheus: std::env::var("PROMETHEUS_URL")
                    .unwrap_or_else(|_| PROMETHEUS_URL.into()),
            }),
        }
    }

    /// Where Prometheus is asked whether it is ready (tests).
    pub fn with_prometheus(self, url: impl Into<String>) -> RunControl {
        let inner = Arc::try_unwrap(self.inner)
            .ok()
            .expect("with_prometheus before the control is shared");
        RunControl {
            inner: Arc::new(Inner {
                prometheus: url.into(),
                ..inner
            }),
        }
    }

    pub fn kind(&self) -> StackKind {
        self.inner.backend.kind()
    }

    pub fn runs_dir(&self) -> &Path {
        &self.inner.runs
    }

    /// The profiles under the profiles directory, by name.
    pub fn profiles(&self) -> Result<Vec<(ProfileInfo, Profile)>, String> {
        let dir = &self.inner.profiles;
        let mut paths: Vec<PathBuf> = std::fs::read_dir(dir)
            .map_err(|e| format!("{}: {e}", dir.display()))?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.extension().is_some_and(|x| x == "toml"))
            .collect();
        paths.sort();
        let mut out = Vec::new();
        for path in paths {
            match Profile::load(&path) {
                Ok(p) => out.push((
                    ProfileInfo {
                        name: p.name.clone(),
                        path: path.display().to_string(),
                        stack: p.stack,
                        accounts: p.accounts,
                        first_day: p.first_day,
                        last_day: p.last_day,
                        load: p.load.into(),
                        commands_per_day: p.commands_per_day,
                        faults: if p.faults == FaultSet::none() {
                            "none"
                        } else {
                            "some"
                        }
                        .into(),
                        history_days: p.history_days_if_staircase(),
                    },
                    p,
                )),
                Err(e) => tracing::warn!("{}: {e}", path.display()),
            }
        }
        Ok(out)
    }

    /// The current run, if any (ended or not).
    pub fn current(&self) -> Option<Arc<Run>> {
        lock(&self.inner.current).clone()
    }

    /// The id of the run not ended, if any.
    pub fn active(&self) -> Option<String> {
        self.current()
            .filter(|r| !r.state().ended())
            .map(|r| r.id())
    }

    /// Starts the profile named `name` (`POST /runs`).
    pub async fn start(
        &self,
        name: &str,
        seed: Option<u64>,
        overrides: Overrides,
    ) -> Result<Arc<Run>, ControlError> {
        if let Some(id) = self.active() {
            return Err(ControlError::RunActive(id));
        }
        let profile = self
            .profiles()
            .map_err(ControlError::Internal)?
            .into_iter()
            .find(|(i, _)| i.name == name)
            .map(|(_, p)| p)
            .ok_or_else(|| ControlError::NoProfile(name.to_string()))?;
        self.start_profile(profile, seed, overrides).await
    }

    /// Starts `profile` (`hptp-load run`, and [`RunControl::start`]): one run at a time, on a
    /// fresh stack.
    pub async fn start_profile(
        &self,
        profile: Profile,
        seed: Option<u64>,
        overrides: Overrides,
    ) -> Result<Arc<Run>, ControlError> {
        let _starting = self.inner.starting.lock().await;
        if let Some(id) = self.active() {
            return Err(ControlError::RunActive(id));
        }
        let backend = self.inner.backend.clone();
        if profile.stack != backend.kind() {
            return Err(ControlError::StackMismatch {
                profile: profile.stack,
                stack: backend.kind(),
            });
        }
        overrides.validate().map_err(ControlError::BadOverride)?;
        check_online_share(&profile, &overrides).map_err(ControlError::BadOverride)?;
        // the totals as the run would have them: a missing `workers` is the stack's default (on
        // the deployed stack, the last run's), and the api's settings may be the profile's, so
        // the overrides alone cannot tell
        {
            let (_, p) = overrides.apply(profile.clone(), seed, backend.default_shape());
            check_total(p.worker_shape(), p.api_replicas, p.api_db_connections)
                .map_err(ControlError::BadOverride)?;
        }
        {
            let (_, p) = overrides.apply(profile.clone(), seed, backend.default_shape());
            check_cap(p.worker_shape()).map_err(ControlError::BadOverride)?;
        }
        {
            // the staircase's rules on the effective profile (building the generator is CPU
            // work: off the runtime's threads)
            let (p, _) = overrides.apply(profile.clone(), seed, backend.default_shape());
            // the batch profile's rules too: an override must not give it a staircase
            p.check_batch().map_err(ControlError::BadOverride)?;
            let history = overrides.history_per_account;
            tokio::task::spawn_blocking(move || staircase_checks(&p, history))
                .await
                .map_err(|e| ControlError::Internal(e.to_string()))?
                .map_err(ControlError::BadOverride)?;
        }
        let containers = overrides.worker_containers.filter(|n| *n != 1);
        if let (StackKind::Local, Some(n)) = (backend.kind(), containers) {
            return Err(ControlError::BadOverride(format!(
                "worker_containers {n}: the local stack runs the ledger in-process, one worker \
                 container only"
            )));
        }
        if let (StackKind::Local, Some(g)) = (backend.kind(), overrides.batch_group) {
            return Err(ControlError::BadOverride(format!(
                "batch_group {g}: the deployed stack only"
            )));
        }
        if let (StackKind::Local, Some(n)) = (backend.kind(), overrides.batch_max_lines_per_s) {
            return Err(ControlError::BadOverride(format!(
                "batch_max_lines_per_s {n}: the deployed stack only"
            )));
        }
        if backend.kind() == StackKind::Local {
            // the local stack runs the ledger in-process: one api, at most
            // LOCAL_MAX_API_DB_CONNECTIONS pool connections, no cache
            let (p, _) = overrides.apply(profile.clone(), seed, backend.default_shape());
            let refused = [
                (
                    "api_replicas",
                    p.api_replicas != 1,
                    p.api_replicas.to_string(),
                ),
                (
                    "api_db_connections",
                    !(1..=LOCAL_MAX_API_DB_CONNECTIONS).contains(&p.api_db_connections),
                    p.api_db_connections.to_string(),
                ),
                (
                    "prepared_statements",
                    p.prepared_statements,
                    p.prepared_statements.to_string(),
                ),
            ];
            if let Some((name, _, v)) = refused.iter().find(|(_, refused, _)| *refused) {
                return Err(ControlError::BadOverride(format!(
                    "{name} {v}: the local stack runs the ledger in-process, with one api, 1 to \
                     {LOCAL_MAX_API_DB_CONNECTIONS} pool connections and no statement cache"
                )));
            }
        }
        if self.inner.reset.running() {
            return Err(ControlError::ResetActive);
        }
        let reasons = backend
            .freshness()
            .await
            .map_err(|e| ControlError::StackNotFresh(vec![e]))?;
        if !reasons.is_empty() {
            return Err(ControlError::StackNotFresh(reasons));
        }
        let (profile, params) = overrides.apply(profile, seed, backend.default_shape());
        if let Some(a) = overrides.accounts {
            // the fault schedule must still find its cohorts among the accounts
            // (generating the plans is CPU work: off the runtime's threads)
            let p = profile.clone();
            tokio::task::spawn_blocking(move || {
                crate::faults::Schedule::from(&p, &crate::generate::Generator::new(&p)).map(|_| ())
            })
            .await
            .map_err(|e| ControlError::Internal(e.to_string()))?
            .map_err(|e| ControlError::BadOverride(format!("accounts {a}: {e}")))?;
        }
        let started = Timestamp::now();
        let run_id = self.new_id(started, &profile.name);
        let dir = self.inner.runs.join(&run_id);
        std::fs::create_dir_all(&dir)
            .map_err(|e| ControlError::Internal(format!("{}: {e}", dir.display())))?;
        let transits = profile.transits.iter().map(|(t, _)| *t).collect();
        let measure = Arc::new(Measure::new(transits));
        let run = Arc::new(Run::managed(run_id, &profile, backend.kind(), measure));
        let metrics = metrics_status(&self.inner.prometheus).await;
        let mut commits = commits();
        commits["ledger_image_id"] = json!(backend.ledger_image().await);
        if let Some(w) = commit_mismatch(&commits) {
            tracing::warn!("{w}");
            eprintln!("hptp-load: WARNING: {w}");
        }
        let config = json!({
            "run_id": run.id(),
            "params": params,
            "profile": profile_json(&profile),
            "overrides": overrides,
            "stack": { "kind": backend.kind(), "limits": backend.limits() },
            "commits": commits,
            "metrics": metrics,
        });
        write_json(&dir.join("config.json"), &config).map_err(ControlError::Internal)?;
        *lock(&self.inner.current) = Some(run.clone());

        let control = self.clone();
        let r = run.clone();
        tokio::spawn(async move {
            let task =
                tokio::spawn(backend.execute(profile.clone(), params.worker_shape(), r.clone()));
            let outcome = match task.await {
                Ok(o) => o,
                Err(e) => Err(format!("the run's task: {e}")),
            };
            control.finish(&r, &profile, config, outcome).await;
        });
        Ok(run)
    }

    /// `<UTC start>-<profile>`, unique under the runs directory.
    fn new_id(&self, started: Timestamp, profile: &str) -> String {
        let base = format!("{}-{profile}", started.strftime("%Y%m%dT%H%M%SZ"));
        let mut id = base.clone();
        let mut n = 1;
        while self.inner.runs.join(&id).exists() {
            n += 1;
            id = format!("{base}-{n}");
        }
        id
    }

    /// The run's results: criteria, figures and files, and its profile report (written
    /// whatever its end); then it shows as ended.
    async fn finish(
        &self,
        run: &Arc<Run>,
        profile: &Profile,
        config: Value,
        outcome: Result<Summary, String>,
    ) {
        let (summary, error) = match outcome {
            Ok(s) => (s, None),
            Err(e) => {
                let s = Summary {
                    findings: run.findings(),
                    ..Summary::default()
                };
                (s, Some(e))
            }
        };
        let findings = summary.findings.clone();
        run.set_findings(findings.clone());
        let snapshot = run.refresh_snapshot();
        let figures = run.measure().figures();
        let (state, criteria, judgements) = verdict(
            &summary,
            error.is_some(),
            &profile.thresholds,
            &figures.judged,
        );
        let ended_at = run.ended_at_now();
        let mut status = run.status();
        status.state = state;
        status.phase = None;
        status.criteria = criteria;
        status.ended_at = Some(ended_at);

        let mut figures_json = serde_json::to_value(&figures).unwrap_or(Value::Null);
        let headline = figures_json
            .as_object_mut()
            .and_then(|m| m.remove("headline"))
            .unwrap_or(Value::Null);
        let wal = figures_json
            .as_object_mut()
            .and_then(|m| m.remove("wal"))
            .unwrap_or(Value::Null);
        let series = figures_json
            .as_object_mut()
            .and_then(|m| m.remove("published_per_s"))
            .unwrap_or(Value::Null);
        let counts = run.finding_counts();
        let mut notes = vec![
            "submit-to-published latency is the broker's LogAppendTime minus the driver's send \
             time: two clocks"
                .to_string(),
        ];
        notes.push(
            "the headline's decided_per_s pools every full-volume day's 1-second buckets of \
             decided answers (200, 201, 422), each day windowed by its first and last decision and \
             trimmed by 5% at each end; accepted, accepted_per_s and latency_ms.accept are the old \
             names of decided, decided_per_s and latency_ms.answered, kept for one release"
                .into(),
        );
        notes.push(
            "the headline pools every full-volume day's 1-second buckets, each day windowed by \
             its first and last publication (broker time) and trimmed by 5% at each end"
                .into(),
        );
        notes.extend(figures.notes.iter().cloned());
        notes.extend(commit_mismatch(&config["commits"]));
        let profiler = run.profiler();
        notes.extend(profiler.notes());
        if cfg!(target_os = "macos") {
            notes.push(
                "macOS: the brokers run in Docker Desktop's VM, whose clock can drift from the \
                 host's, so submit-to-published latency carries that error"
                    .into(),
            );
        }
        if profile.intake == Intake::Mixed {
            notes.push(
                "mixed intake: decided_per_s, the answer latency and the staircase's steps count \
                 the online answers only; the batch's lines are in batch, one record per drain; \
                 wal covers both halves, the batch's WAL included"
                    .into(),
            );
        }
        let results = json!({
            "run_id": status.run_id,
            "status": status,
            "params": config["params"],
            "profile": config["profile"],
            "stack": config["stack"],
            "commits": config["commits"],
            "metrics": config["metrics"],
            "criteria": criteria,
            "performance": judgements,
            "headline": headline,
            "wal": wal,
            "published_per_s": series,
            "figures": figures_json,
            "ledger_rows_end": summary.ledger_rows_end,
            "ledger_rows_start": run.measure().ledger_rows_start(),
            "staircase": run.measure().staircase(measure::now_ms()),
            "batch": run.measure().drains(),
            "sent": summary.sent,
            "decided": summary.decided,
            "accepted": summary.decided,
            "unresolved": summary.unresolved,
            "answers": summary.answers,
            "resends": summary.resends,
            "faults": summary.faults,
            "drain": summary.drain.as_ref().map(crate::outputs::DrainReport::to_json),
            "machine": summary.machine,
            "findings": { "expected": counts.expected, "unexpected": counts.unexpected },
            "error": error,
            "snapshot": snapshot,
            "profile": profiler.parts(),
            "notes": notes,
        });
        let dir = self.inner.runs.join(&status.run_id);
        // each file on its own: results.json first, and a failure of one leaves the others
        let written = [
            (
                "results.json",
                write_json(&dir.join("results.json"), &results),
            ),
            (
                "findings.json",
                write_json(&dir.join("findings.json"), &json!(findings)),
            ),
            (
                "latency.hlog",
                run.measure().hdr_log(status.started_at).and_then(|log| {
                    std::fs::write(dir.join("latency.hlog"), log).map_err(|e| e.to_string())
                }),
            ),
        ];
        for (file, r) in written {
            if let Err(e) = r {
                tracing::error!("run {}: writing {file}: {e}", status.run_id);
            }
        }
        // the profile report, whatever happens to its build: a panic or a hung Prometheus
        // still ends the run, with a report that says so
        let prom: Arc<dyn crate::profiling::prom::Prom> =
            Arc::new(crate::profiling::prom::Http::new(&self.inner.prometheus));
        let report = crate::profiling::report::build_with_fallback(
            prom,
            run.clone(),
            results.clone(),
            crate::profiling::report::BUILD_LIMIT,
        )
        .await;
        let errors = match report {
            Ok(r) => crate::profiling::report::write_guarded(&dir, &r, &profiler, &results),
            Err(why) => {
                tracing::error!("run {}: the profile report: {why}", status.run_id);
                crate::profiling::report::write_failed(&dir, &results, &why)
            }
        };
        for e in errors {
            tracing::error!("run {}: writing {e}", status.run_id);
        }
        run.end(state, criteria, results);
    }

    /// A run by id: the current one, or a past one from its `results.json`.
    pub fn find(&self, id: &str) -> Result<Found, ControlError> {
        if let Some(r) = self.current().filter(|r| r.id() == id) {
            return Ok(Found::Live(r));
        }
        let safe = !id.is_empty()
            && id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
            && !id.starts_with('.');
        let path = self.inner.runs.join(id).join("results.json");
        if !safe || !path.is_file() {
            return Err(ControlError::NoRun(id.to_string()));
        }
        read_json(&path)
            .map(Found::Past)
            .map_err(ControlError::Internal)
    }

    pub fn status(&self, id: &str) -> Result<Status, ControlError> {
        match self.find(id)? {
            Found::Live(r) => Ok(r.status()),
            Found::Past(v) => serde_json::from_value(v["status"].clone())
                .map_err(|e| ControlError::Internal(format!("{id}'s results.json: {e}"))),
        }
    }

    /// `POST /runs/{id}/stop`: the status at once; the run ends after its current step.
    pub fn stop(&self, id: &str) -> Result<Status, ControlError> {
        match self.find(id)? {
            Found::Live(r) if !r.state().ended() => {
                r.stop();
                Ok(r.status())
            }
            _ => Err(ControlError::Ended),
        }
    }

    pub fn snapshot(&self, id: &str) -> Result<Value, ControlError> {
        match self.find(id)? {
            Found::Live(r) => Ok(json!(r.snapshot())),
            Found::Past(v) => Ok(v["snapshot"].clone()),
        }
    }

    pub fn findings(&self, id: &str) -> Result<Vec<Finding>, ControlError> {
        match self.find(id)? {
            Found::Live(r) => Ok(r.findings()),
            Found::Past(_) => {
                let path = self.inner.runs.join(id).join("findings.json");
                let v = read_json(&path).map_err(ControlError::Internal)?;
                serde_json::from_value(v).map_err(|e| ControlError::Internal(e.to_string()))
            }
        }
    }

    pub fn results(&self, id: &str) -> Result<Value, ControlError> {
        match self.find(id)? {
            Found::Live(r) => r.results().ok_or(ControlError::NotEnded),
            Found::Past(v) => Ok(v),
        }
    }

    /// `GET /runs/{id}/profile`: the profile report, once the run has ended.
    pub fn profile(&self, id: &str) -> Result<Value, ControlError> {
        if let Found::Live(r) = self.find(id)?
            && !r.state().ended()
        {
            return Err(ControlError::NoReport(format!(
                "run {id} has not ended: its profile report is written at its end"
            )));
        }
        let path = self.inner.runs.join(id).join("profile.json");
        if !path.is_file() {
            return Err(ControlError::NoReport(format!(
                "run {id} has no profile report"
            )));
        }
        read_json(&path).map_err(ControlError::Internal)
    }

    /// One of the run's report files (`GET /runs/{id}/files/{name}`) and its content type:
    /// only a name [`report_file_type`] allows.
    pub fn file(&self, id: &str, name: &str) -> Result<(Vec<u8>, &'static str), ControlError> {
        let kind = report_file_type(name).ok_or_else(|| {
            ControlError::BadRequest(format!(
                "{name:?} is not a report file: flame-<role>-<host>.svg, auto_explain.log or \
                 profile.md"
            ))
        })?;
        self.find(id)?;
        std::fs::read(self.inner.runs.join(id).join(name))
            .map(|bytes| (bytes, kind))
            .map_err(|_| ControlError::NoFile(format!("run {id} has no {name}")))
    }

    /// The current run and the past runs under `runs/`, newest first.
    pub fn runs(&self) -> Vec<RunSummary> {
        let mut out: BTreeMap<String, RunSummary> = BTreeMap::new();
        if let Ok(entries) = std::fs::read_dir(&self.inner.runs) {
            for e in entries.flatten() {
                let path = e.path().join("results.json");
                let status = read_json(&path)
                    .ok()
                    .and_then(|v| serde_json::from_value::<Status>(v["status"].clone()).ok());
                if let Some(s) = status {
                    out.insert(s.run_id.clone(), RunSummary::from(&s));
                }
            }
        }
        if let Some(r) = self.current() {
            let s = r.status();
            out.insert(s.run_id.clone(), RunSummary::from(&s));
        }
        let mut list: Vec<RunSummary> = out.into_values().collect();
        list.sort_by_key(|r| std::cmp::Reverse(r.started_at));
        list
    }

    /// `GET /stack`.
    pub async fn stack(&self) -> StackStatus {
        let (fresh, reasons) = match self.inner.backend.freshness().await {
            Ok(r) => (r.is_empty(), r),
            Err(e) => (false, vec![e]),
        };
        StackStatus {
            stack: self.kind(),
            fresh,
            reasons,
            reset: self.inner.reset.get(),
            current_run: self.active(),
        }
    }

    /// `POST /stack/reset`: starts the reset and returns at once.
    pub fn reset(&self) -> Result<(), ControlError> {
        if self.kind() != StackKind::Deployed {
            return Err(ControlError::NotDeployed);
        }
        if let Some(id) = self.active() {
            return Err(ControlError::RunActive(id));
        }
        if self.inner.reset.running() {
            return Err(ControlError::ResetActive);
        }
        let progress = self.inner.reset.clone();
        progress.step("starting");
        let Some(work) = self.inner.backend.clone().reset(progress.clone()) else {
            *lock(&progress.0) = None;
            return Err(ControlError::NotDeployed);
        };
        tokio::spawn(async move {
            let r = work.await;
            progress.end(r);
        });
        Ok(())
    }
}

/// The run's state and criteria from what it found (spec, "Pass criteria").
fn verdict(
    s: &Summary,
    error: bool,
    thresholds: &Thresholds,
    judged: &measure::Judged,
) -> (RunState, Criteria, Vec<measure::Judgement>) {
    let unexpected = |liveness: bool| {
        s.findings
            .iter()
            .any(|f| !f.expected && (f.check == Check::Liveness) == liveness)
    };
    let stopped = s.state == Some(RunState::Stopped);
    let complete = !error && !stopped;
    let correctness = if unexpected(false) {
        Criterion::Failed
    } else if complete {
        Criterion::Passed
    } else {
        Criterion::Pending
    };
    let liveness = if unexpected(true) || error {
        Criterion::Failed
    } else if complete && s.drained {
        Criterion::Passed
    } else {
        Criterion::Pending
    };
    let (judged_c, judgements) = measure::judge(thresholds, judged);
    let performance = match judged_c {
        Criterion::NotSet => Criterion::NotSet,
        c if complete => c,
        _ => Criterion::Pending,
    };
    let state = if stopped {
        RunState::Stopped
    } else if complete
        && correctness == Criterion::Passed
        && liveness == Criterion::Passed
        && performance != Criterion::Failed
    {
        RunState::Passed
    } else {
        RunState::Failed
    };
    (
        state,
        Criteria {
            correctness,
            liveness,
            performance,
        },
        judgements,
    )
}

fn profile_json(p: &Profile) -> Value {
    json!({
        "name": p.name,
        "stack": p.stack,
        "seed": p.seed,
        "transits": p.transits.iter().map(|(t, z)| json!({"id": t, "zone": z})).collect::<Vec<_>>(),
        "accounts": p.accounts,
        "later_share": p.later_share,
        "commands_per_day": p.commands_per_day,
        "full_volume_days": p.full_volume_days.as_ref().map(|r| r
            .iter()
            .map(|r| json!({"from": r.start, "until": r.end}))
            .collect::<Vec<_>>()),
        "first_day": p.first_day,
        "last_day": p.last_day,
        "shape": Shape::from(p.load),
        "faults": {
            "day_end_failure": p.faults.day_end_failure,
            "service_kill": p.faults.service_kill,
            "connect_kill": p.faults.connect_kill,
            "consumer_kills": p.faults.consumer_kills,
            "rewritten_event": p.faults.rewritten_event,
        },
        "drain_timeout_s": p.drain_timeout.as_secs(),
        "thresholds": p.thresholds,
    })
}

fn write_json(path: &Path, v: &Value) -> Result<(), String> {
    let text = serde_json::to_vec_pretty(v).map_err(|e| e.to_string())?;
    std::fs::write(path, text).map_err(|e| format!("{}: {e}", path.display()))
}

fn read_json(path: &Path) -> Result<Value, String> {
    let text = std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
    serde_json::from_slice(&text).map_err(|e| format!("{}: {e}", path.display()))
}

/// The version of `package` that `repo`'s Cargo.lock pins, or `None` when the lock file or the
/// package is missing.
fn locked_version(repo: &Path, package: &str) -> Option<String> {
    let lock = std::fs::read_to_string(repo.join("Cargo.lock")).ok()?;
    let name = format!("name = \"{package}\"");
    let mut lines = lock.lines();
    lines.find(|l| l.trim() == name)?;
    let version = lines.next()?.trim().strip_prefix("version = \"")?;
    version.strip_suffix('"').map(str::to_string)
}

/// `git -C dir args`: its output, or `None` when git is missing (the image has none), the
/// directory is not a clone, or git fails. `safe.directory=*`: a clone mounted into a container
/// belongs to another user.
fn git(dir: &Path, args: &[&str]) -> Option<String> {
    let out = std::process::Command::new("git")
        .args(["-c", "safe.directory=*", "-C"])
        .arg(dir)
        .args(args)
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// The git commits of hptp-ledger (`HPTP_REPO_DIR`, else the tree built from), transaction-rules
/// (beside it) and the harness's own tree; null where not found, git missing (the image) included.
/// Also `image`, the commit the image was built from (`HPTP_IMAGE_COMMIT`, baked into it), and
/// `clone`, the commit of the clone it runs against (`HPTP_CLONE_COMMIT`, which make and
/// run-local.sh pass): null when unset.
pub fn commits() -> Value {
    let mut c = commits_at(&crate::stack::repo_dir());
    let var = |n: &str| std::env::var(n).ok().filter(|v| !v.trim().is_empty());
    c["image"] = json!(var("HPTP_IMAGE_COMMIT"));
    c["clone"] = json!(var("HPTP_CLONE_COMMIT"));
    c
}

/// A note when the image was built from another commit than the clone's (its profiles,
/// products and compose file): the results then describe the image's code, run with the
/// clone's settings. Nothing when either is unknown.
pub fn commit_mismatch(commits: &Value) -> Option<String> {
    let known = |k: &str| {
        commits[k]
            .as_str()
            .map(str::trim)
            .filter(|v| !v.is_empty() && *v != "unknown")
    };
    let (image, clone) = (known("image")?, known("clone")?);
    (image != clone).then(|| {
        format!(
            "the image was built from commit {image}, the clone is at {clone}: the code run is \
             the image's, the profiles, products and stack settings the clone's"
        )
    })
}

/// [`commits`] of the repository at `repo`.
pub fn commits_at(repo: &Path) -> Value {
    json!({
        "hptp_ledger": git(repo, &["rev-parse", "HEAD"]),
        "hptp_ledger_dirty": git(repo, &["status", "--porcelain"]).map(|s| !s.is_empty()),
        // the engine comes from crates.io: its version as Cargo.lock pins it
        "transaction_rules": locked_version(repo, "transaction-rules"),
        "harness_tree": git(repo, &["rev-parse", "HEAD:harness"]),
    })
}

/// `metrics: {on, scrape_interval_s}`: Prometheus asked `GET /-/ready` at `url`; not ready is
/// off. The scrape interval is read from its configuration, null if not found.
pub async fn metrics_status(url: &str) -> Value {
    let http = reqwest::Client::new();
    let base = url.trim_end_matches('/');
    let ready = http
        .get(format!("{base}/-/ready"))
        .timeout(Duration::from_secs(2))
        .send()
        .await
        .is_ok_and(|r| r.status().is_success());
    if !ready {
        return json!({ "on": false, "scrape_interval_s": null });
    }
    let interval = match http
        .get(format!("{base}/api/v1/status/config"))
        .timeout(Duration::from_secs(2))
        .send()
        .await
    {
        Ok(r) => r
            .json::<Value>()
            .await
            .ok()
            .and_then(|v| v["data"]["yaml"].as_str().and_then(scrape_interval)),
        Err(_) => None,
    };
    json!({ "on": true, "scrape_interval_s": interval })
}

/// The global `scrape_interval` of a Prometheus configuration, in seconds.
pub fn scrape_interval(yaml: &str) -> Option<f64> {
    let value = yaml
        .lines()
        .find_map(|l| l.trim().strip_prefix("scrape_interval:"))?
        .trim();
    let (n, unit) = value.split_at(value.find(|c: char| c.is_ascii_alphabetic())?);
    let n: f64 = n.parse().ok()?;
    Some(match unit {
        "ms" => n / 1000.0,
        "s" => n,
        "m" => n * 60.0,
        "h" => n * 3600.0,
        _ => return None,
    })
}

/// Runs each profile on a new `Local` stack (testcontainers; the components in-process),
/// dropped when the run ends.
pub struct LocalBackend;

impl Backend for LocalBackend {
    fn kind(&self) -> StackKind {
        StackKind::Local
    }

    fn default_workers(&self) -> u32 {
        local::WORKERS as u32
    }

    fn limits(&self) -> Value {
        json!("none")
    }

    /// Always fresh: each run starts a stack of its own (the driver checks it again).
    fn freshness(&self) -> BoxFuture<'_, Result<Vec<String>, String>> {
        Box::pin(async { Ok(vec![]) })
    }

    fn execute(
        self: Arc<Self>,
        profile: Profile,
        shape: WorkerShape,
        run: Arc<Run>,
    ) -> BoxFuture<'static, Result<Summary, String>> {
        let workers = shape.workers;
        // `Local::start` is not `Send` (testcontainers' exec): the run gets a thread and a
        // runtime of its own, which the stack does not outlive
        let (tx, rx) = tokio::sync::oneshot::channel();
        let thread = std::thread::Builder::new()
            .name("hptp-load-local".into())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(8)
                    .enable_all()
                    .build();
                let r = match rt {
                    Ok(rt) => rt.block_on(async move {
                        run.set_phase(Phase::Setup);
                        let stack =
                            Arc::new(Local::start_with_workers(&profile, workers as usize).await);
                        let observer = Arc::new(Observer::start(&stack.brokers()).await?);
                        let driver =
                            Driver::new(profile, stack.clone(), observer.clone(), Model::new());
                        drive_sampled(&driver, run, stack, observer).await
                    }),
                    Err(e) => Err(format!("the run's runtime: {e}")),
                };
                let _ = tx.send(r);
            });
        Box::pin(async move {
            thread.map_err(|e| format!("the run's thread: {e}"))?;
            rx.await
                .unwrap_or_else(|_| Err("the run's thread ended without a result (a panic)".into()))
        })
    }

    fn reset(
        self: Arc<Self>,
        _progress: ResetProgress,
    ) -> Option<BoxFuture<'static, Result<(), String>>> {
        None
    }
}

/// Runs each profile on the deployed stack (`deploy/stack/compose.yaml`), which must be fresh:
/// `make up`, or `POST /stack/reset` (`docker compose down -v`, `up -d`).
pub struct DeployedBackend {
    stack: Arc<Deployed>,
}

impl DeployedBackend {
    pub fn new(stack: Deployed) -> DeployedBackend {
        DeployedBackend {
            stack: Arc::new(stack),
        }
    }
}

impl Backend for DeployedBackend {
    fn kind(&self) -> StackKind {
        StackKind::Deployed
    }

    fn default_workers(&self) -> u32 {
        self.stack.workers()
    }

    /// The compose file sets no container limits: each container may use the host's.
    fn limits(&self) -> Value {
        json!("none")
    }

    fn freshness(&self) -> BoxFuture<'_, Result<Vec<String>, String>> {
        Box::pin(async move { crate::drive::freshness(self.stack.as_ref()).await })
    }

    fn execute(
        self: Arc<Self>,
        profile: Profile,
        shape: WorkerShape,
        run: Arc<Run>,
    ) -> BoxFuture<'static, Result<Summary, String>> {
        // as `LocalBackend`: the driver runs on a thread and a runtime of its own
        let (tx, rx) = tokio::sync::oneshot::channel();
        let stack = self.stack.clone();
        let thread = std::thread::Builder::new()
            .name("hptp-load-deployed".into())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(8)
                    .enable_all()
                    .build();
                let r = match rt {
                    Ok(rt) => rt.block_on(async move {
                        run.set_phase(Phase::Setup);
                        // refused before anything starts: acting on another stack than the
                        // one measured, or replicas the host cannot reach
                        stack.check_project().await?;
                        stack.check_replicas_reachable(profile.api_replicas)?;
                        stack.check_first_day(profile.first_day).await?;
                        // the api's settings and replicas, then the workers, each read back
                        // from the containers, and the replicas' addresses resolved
                        stack
                            .start_ledger(
                                profile.api_replicas,
                                profile.api_db_connections,
                                profile.prepared_statements,
                                shape,
                            )
                            .await?;
                        stack.begin_run().await?;
                        // the observer's legs over the profiled window only, by the samplers'
                        // own signal
                        let legs = stack.observer_legs().then(|| {
                            let open = profiling::window_signal(
                                profile.profiling.window,
                                Arc::new(profile.clone()),
                                run.clone(),
                            );
                            Arc::new(open) as crate::observe::LegsWindow
                        });
                        let observer =
                            Arc::new(Observer::start_with(&stack.brokers(), legs).await?);
                        drive_profiled(profile, stack, run, observer).await
                    }),
                    Err(e) => Err(format!("the run's runtime: {e}")),
                };
                let _ = tx.send(r);
            });
        Box::pin(async move {
            thread.map_err(|e| format!("the run's thread: {e}"))?;
            rx.await
                .unwrap_or_else(|_| Err("the run's thread ended without a result (a panic)".into()))
        })
    }

    fn reset(
        self: Arc<Self>,
        progress: ResetProgress,
    ) -> Option<BoxFuture<'static, Result<(), String>>> {
        let stack = self.stack.clone();
        Some(Box::pin(async move { stack.reset(&progress).await }))
    }

    fn ledger_image(&self) -> BoxFuture<'_, Option<String>> {
        Box::pin(async move { self.stack.image_id("api").await.ok() })
    }
}

/// A deployed run with its profiling (profiling spec): the database set up for the run (on or
/// off as `[profiling].enabled` says), the samplers beside the driver during the window, and
/// at the end, however the run ended, the top statements kept and the settings reset.
async fn drive_profiled(
    profile: Profile,
    stack: Arc<Deployed>,
    run: Arc<Run>,
    observer: Arc<Observer>,
) -> Result<Summary, String> {
    let settings = profile.profiling.clone();
    let plan = profiling::Plan::of(StackKind::Deployed, &settings);
    let profiler = run.profiler();
    let url = stack.admin_db_url();
    let db = profiling::Pg(url.clone());
    // a failed setup fails the run: its extras would be in an unknown state
    profiling::begin(plan, &settings, &db, &profiler).await?;
    let open = profiling::window_signal(settings.window, Arc::new(profile.clone()), run.clone());
    // the hostnames at the start (the stack reads them again after every restart)
    if let Err(e) = stack.record_hosts().await {
        profiler.note(format!(
            "profile: the containers' hostnames were not read at the start: {e}"
        ));
    }
    let samplers = profiling::Samplers::start(
        plan,
        &profile.profiling,
        Arc::new(profiling::sampler::Activity::new(url)),
        stack.clone(),
        &profiler,
        open.clone(),
    );
    // the flame graphs, once the window opens
    let (flames_stop, flames_stopped) = tokio::sync::watch::channel(false);
    let flames = tokio::spawn(profiling::flame::run(
        stack.clone(),
        profile.profiling.cpu_roles.clone(),
        profile.profiling.cpu_seconds,
        open,
        profiler.clone(),
        flames_stopped,
    ));
    let dyn_stack: Arc<dyn Stack> = stack.clone();
    let driver = Driver::new(profile, dyn_stack.clone(), observer.clone(), Model::new());
    let r = drive_sampled(&driver, run.clone(), dyn_stack, observer.clone()).await;
    let _ = flames_stop.send(true);
    let _ = flames.await;
    samplers.stop(&profiler).await;
    // the report's inputs from the stack, before the observer is dropped
    profiler.set_legs(observer.legs());
    if let Err(e) = stack.record_hosts().await {
        profiler.note(format!(
            "profile: the containers' hostnames were not read at the end: {e}"
        ));
    }
    profiler.add_hosts(stack.hosts_seen());
    if plan.extras {
        let since = run
            .measure()
            .intake_windows()
            .iter()
            .map(|(_, from, _)| *from)
            .min()
            .unwrap_or_else(|| run.status().started_at.as_millisecond());
        let log = stack.postgres_log_since(since).await;
        profiler.set_plans(log.map(|text| profiling::plans::entries(&text)));
    }
    profiling::end(plan, &db, &profiler).await;
    r
}

/// The deployed stack's backend, as `deploy/stack/.env` describes it.
pub fn deployed_backend() -> Result<DeployedBackend, String> {
    Deployed::open().map(DeployedBackend::new)
}

/// Runs `driver` with the sampler beside it, a sample a second, and one last sample after.
pub async fn drive_sampled(
    driver: &Driver,
    run: Arc<Run>,
    stack: Arc<dyn Stack>,
    observer: Arc<Observer>,
) -> Result<Summary, String> {
    let (stop, mut stopped) = tokio::sync::watch::channel(false);
    let sampler = {
        let (run, stack, observer) = (run.clone(), stack.clone(), observer.clone());
        tokio::spawn(async move {
            let mut admin = None;
            loop {
                if admin.is_none() {
                    admin = crate::db::connect(&stack.admin_db_url()).await.ok();
                }
                if let Some(c) = &admin {
                    measure::sample(&run.measure(), stack.as_ref(), &observer, c).await;
                    if c.is_closed() {
                        admin = None;
                    }
                }
                run.refresh_snapshot();
                let last = *stopped.borrow();
                if last {
                    return;
                }
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                    _ = stopped.changed() => {}
                }
            }
        })
    };
    let idle = tokio::task::spawn_blocking(crate::cpu_probe::idle)
        .await
        .unwrap_or_default();
    // each sample timestamped into the measure too: a staircase's per-step probe (plan 13)
    let probe = {
        let m = run.measure();
        crate::cpu_probe::Sampler::start(Duration::from_secs(1), move |at, d| {
            m.probe(at, d.as_secs_f64() * 1e6)
        })
    };
    let r = driver.run(&run).await;
    let during = tokio::task::spawn_blocking(move || probe.stop())
        .await
        .unwrap_or_default();
    let machine = crate::cpu_probe::MachineSpeed::of(&idle, &during);
    let _ = stop.send(true);
    let _ = sampler.await;
    let o = r.map_err(|e| e.to_string())?;
    let unresolved = o
        .findings
        .iter()
        .filter(|f| f.check == Check::V3 && f.detail.starts_with(crate::verify::UNRESOLVED))
        .count() as u64;
    Ok(Summary {
        state: Some(o.state),
        findings: o.findings,
        drained: o.last_closed,
        sent: o.sent,
        decided: o.decided,
        unresolved,
        answers: o.answers,
        resends: o.resends,
        faults: o.faults,
        ledger_rows_end: o.ledger_rows,
        drain: o.drain,
        machine,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_engine_version_is_the_one_cargo_lock_pins() {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let lock = std::fs::read_to_string(repo.join("Cargo.lock")).unwrap();
        let v = locked_version(&repo, "transaction-rules").unwrap();
        assert!(
            lock.contains(&format!("name = \"transaction-rules\"\nversion = \"{v}\"")),
            "{v}"
        );
        assert_eq!(commits_at(&repo)["transaction_rules"], v.as_str());
        assert_eq!(locked_version(&repo, "no-such-crate"), None);
    }

    #[tokio::test]
    async fn a_stop_keeps_its_first_moment_and_wakes_its_waiters() {
        let run = Run::new();
        assert_eq!(run.stopped_at_ms(), None);
        let before = jiff::Timestamp::now().as_millisecond();
        let ((), ()) = tokio::join!(run.until_stopped(), async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            run.stop();
        });
        let at = run.stopped_at_ms().expect("stopped");
        assert!(at >= before);
        tokio::time::sleep(Duration::from_millis(5)).await;
        run.stop();
        assert_eq!(run.stopped_at_ms(), Some(at));
        // already stopped: resolves at once
        run.until_stopped().await;
    }

    /// The deployed stack's default shape: 8 batch workers × [`RUN_WORKER_CONTAINERS`] (1).
    const SHAPE: WorkerShape = WorkerShape {
        workers: 8,
        containers: RUN_WORKER_CONTAINERS,
        group: BATCH_GROUP,
        max_lines_per_s: 0,
    };

    #[test]
    fn a_runs_default_shape_is_8_by_1_and_fits_the_connection_budget() {
        let o = Overrides::default();
        assert_eq!(
            o.worker_shape(SHAPE),
            WorkerShape {
                workers: 8,
                containers: 1,
                group: 10,
                max_lines_per_s: 0,
            }
        );
        // the stack's defaults: 8 batch workers + 2 in one container, one api with
        // API_DB_CONNECTIONS 8: 10 + 1 × (8 + 6 fixed) + 16 = 40
        assert!(check_total(SHAPE, 1, 8).is_ok());
        let given: Overrides = serde_json::from_value(json!({ "worker_containers": 2 })).unwrap();
        assert_eq!(given.worker_shape(SHAPE).containers, 2);
    }

    #[test]
    fn an_image_built_from_another_commit_than_the_clone_is_noted() {
        let c = |image: Value, clone: Value| json!({ "image": image, "clone": clone });
        assert_eq!(commit_mismatch(&c(json!("abc"), json!("abc"))), None);
        assert_eq!(commit_mismatch(&c(json!("unknown"), json!("abc"))), None);
        assert_eq!(commit_mismatch(&c(Value::Null, json!("abc"))), None);
        assert_eq!(commit_mismatch(&c(json!("abc"), Value::Null)), None);
        let note = commit_mismatch(&c(json!("abc"), json!("def"))).unwrap();
        assert!(note.contains("abc") && note.contains("def"), "{note}");
    }

    #[test]
    fn the_commits_are_null_outside_a_clone() {
        let dir = std::env::temp_dir().join(format!("commits-none-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let c = commits_at(&dir);
        std::fs::remove_dir_all(&dir).unwrap();
        for k in ["hptp_ledger", "hptp_ledger_dirty", "harness_tree"] {
            assert!(c[k].is_null(), "{k}: {c}");
        }
        // a directory that does not exist: null too, never an error
        assert!(commits_at(Path::new("/nonexistent/hptp-ledger"))["hptp_ledger"].is_null());
    }

    #[test]
    fn the_commits_of_this_clone_are_found() {
        let c = commits_at(&crate::stack::repo_dir_from(None));
        assert!(
            c["hptp_ledger"].as_str().is_some_and(|h| h.len() == 40),
            "{c}"
        );
    }

    /// `Snapshot.db_waits`: the sampler's last 30 s while its window is open, empty after.
    #[test]
    fn the_snapshot_carries_the_db_waits_of_the_last_30_s() {
        use crate::profiling::sampler::WaitKey;
        let run = Run::new();
        assert_eq!(run.refresh_snapshot().db_waits, vec![]);
        let key = |wait: Option<&str>| WaitKey {
            name: "worker-h-1".into(),
            state: Some("active".into()),
            wait_event_type: wait.map(|_| "Lock".into()),
            wait_event: wait.map(String::from),
        };
        let now = measure::now_ms();
        run.profiler()
            .waits
            .record(now - 200, vec![key(Some("tuple"))]);
        run.profiler().waits.record(now - 100, vec![key(None)]);
        let w = run.refresh_snapshot().db_waits;
        assert_eq!(w.len(), 2, "{w:?}");
        assert!(w.iter().all(|d| d.name == "worker-h-1" && d.share == 0.5));
        run.profiler().waits.close();
        assert_eq!(run.refresh_snapshot().db_waits, vec![]);
    }

    #[test]
    fn the_scrape_interval_is_read_from_the_configuration() {
        let yaml = "global:\n  scrape_interval: 15s\n  evaluation_interval: 1m\n";
        assert_eq!(scrape_interval(yaml), Some(15.0));
        assert_eq!(scrape_interval("  scrape_interval: 500ms"), Some(0.5));
        assert_eq!(scrape_interval("  scrape_interval: 2m"), Some(120.0));
        assert_eq!(scrape_interval("global: {}"), None);
    }

    #[test]
    fn overrides_out_of_range_are_refused_and_the_rest_applied() {
        let bad = [
            Overrides {
                workers: Some(0),
                ..Overrides::default()
            },
            Overrides {
                workers: Some(65),
                ..Overrides::default()
            },
            Overrides {
                accounts: Some(1_000_001),
                ..Overrides::default()
            },
            Overrides {
                commands_per_day: Some(0),
                ..Overrides::default()
            },
            Overrides {
                shape: Some(Shape::Closed { c: 0 }),
                ..Overrides::default()
            },
            Overrides {
                shape: Some(Shape::Open { rate: 0.0 }),
                ..Overrides::default()
            },
        ];
        for o in bad {
            assert!(o.validate().is_err(), "{o:?}");
        }
        let ok = Overrides {
            workers: Some(64),
            worker_containers: Some(2),
            accounts: Some(1_000_000),
            commands_per_day: Some(1_000),
            shape: Some(Shape::Open { rate: 0.5 }),
            ..Overrides::default()
        };
        assert!(ok.validate().is_ok());
    }

    /// Batch intake, Task 10: each batch-worker container opens `workers` pass connections, 1
    /// monitor and at most 1 transient one (a failed pass's count); each api its pool and
    /// [`API_FIXED_CONNECTIONS`]; the rest of the stack [`HEADROOM_CONNECTIONS`]. Together at
    /// most PostgreSQL's `max_connections`.
    #[test]
    fn the_connection_budget_counts_batch_workers_monitors_and_upload_connections() {
        let shape = |workers, containers| WorkerShape {
            workers,
            containers,
            group: BATCH_GROUP,
            max_lines_per_s: 0,
        };
        assert_eq!(MAX_CONNECTIONS, 300);
        assert_eq!(HEADROOM_CONNECTIONS, 16);
        // each api: 1 operator + 1 query + 2 batch upload + 2 batch read
        assert_eq!(API_FIXED_CONNECTIONS, 6);
        assert_eq!(BATCH_UPLOAD_CONNECTIONS, 2);
        // each batch-worker container: its workers + 1 monitor + 1 transient
        assert_eq!(BATCH_WORKER_CONTAINER_EXTRA, 2);
        // 8 × 1 + 2 + 1 × (8 + 6) + 16 = 40
        assert!(check_total(shape(8, 1), 1, 8).is_ok());
        // exactly 300: 10 × 1 + 2 + 4 × (62 + 6) + 16 = 12 + 272 + 16
        assert!(check_total(shape(10, 1), 4, 62).is_ok());
        // one more batch worker: 301
        let e = check_total(shape(11, 1), 4, 62).unwrap_err();
        assert!(e.contains("301") && e.contains("300"), "{e}");
        assert!(e.contains("monitor"), "{e}");
        // one more container of 10 is 12 more: 16 × 8 + 16 + 4 × (34 + 6) + 16 = 320
        assert!(check_total(shape(16, 8), 4, 34).is_err());
        // 16 × 8 + 16 + 2 × (34 + 6) + 16 = 240
        assert!(check_total(shape(16, 8), 2, 34).is_ok());
        // the workers' own limit still holds
        assert!(
            check_total(shape(64, 3), 1, 1).is_err(),
            "over MAX_WORKERS_TOTAL"
        );
        // the overrides alone refuse a combination that cannot fit even with one worker
        let o = Overrides {
            api_replicas: Some(8),
            api_db_connections: Some(64),
            ..Overrides::default()
        };
        assert!(o.validate().is_err());
    }

    /// Batch intake, Task 10: `batch_group` 1–50 (`BATCH_GROUP`), 10 unless overridden.
    #[test]
    fn the_batch_group_override_is_validated_and_reaches_the_params() {
        let o = |v: Value| serde_json::from_value::<Overrides>(v).unwrap();
        for bad in [json!({ "batch_group": 0 }), json!({ "batch_group": 51 })] {
            let e = o(bad.clone()).validate().unwrap_err();
            assert!(e.contains("batch_group"), "{bad}: {e}");
        }
        let profile = Profile::load(crate::stack::profiles_dir().join("baseline.toml")).unwrap();
        let (_, params) = Overrides::default().apply(profile.clone(), None, SHAPE);
        assert_eq!(params.batch_group, 10);
        let given = o(json!({ "batch_group": 20 }));
        assert!(given.validate().is_ok());
        let (_, params) = given.apply(profile, None, SHAPE);
        assert_eq!(params.batch_group, 20);
        assert_eq!(params.worker_shape().group, 20);
        // an older results.json has none: the default
        let mut v = serde_json::to_value(&params).unwrap();
        v.as_object_mut().unwrap().remove("batch_group");
        let back: Params = serde_json::from_value(v).unwrap();
        assert_eq!(back.batch_group, 10);
    }

    /// Mixed measurement, Task 2: `batch_max_lines_per_s` (`BATCH_MAX_LINES_PER_S`), 0 unless
    /// overridden, 0 to 1,000,000, and a group's sleep at most 10 s.
    #[test]
    fn the_batch_rate_cap_override_reaches_the_shape_and_is_checked() {
        let o = |v: Value| serde_json::from_value::<Overrides>(v).unwrap();
        let e = o(json!({ "batch_max_lines_per_s": 1_000_001 }))
            .validate()
            .unwrap_err();
        assert!(e.contains("batch_max_lines_per_s"), "{e}");
        let given = o(json!({ "batch_max_lines_per_s": 1000 }));
        given.validate().unwrap();
        let (_, params) = given.apply(staircase(), None, SHAPE);
        assert_eq!(params.batch_max_lines_per_s, 1000);
        assert_eq!(params.worker_shape().max_lines_per_s, 1000);
        let (_, params) = Overrides::default().apply(staircase(), None, SHAPE);
        assert_eq!(params.batch_max_lines_per_s, 0);
        // group 10 × 8 workers ≤ 10 × the cap; 0 is off
        assert!(
            check_cap(WorkerShape {
                max_lines_per_s: 8,
                ..SHAPE
            })
            .is_ok()
        );
        let e = check_cap(WorkerShape {
            max_lines_per_s: 7,
            ..SHAPE
        })
        .unwrap_err();
        assert!(e.contains("batch_max_lines_per_s"), "{e}");
        assert!(check_cap(SHAPE).is_ok());
        // an older results.json has none: off
        let mut v = serde_json::to_value(&params).unwrap();
        v.as_object_mut().unwrap().remove("batch_max_lines_per_s");
        assert_eq!(
            serde_json::from_value::<Params>(v)
                .unwrap()
                .batch_max_lines_per_s,
            0
        );
    }

    /// Profiling plan, Task 10: `api_replicas` 1–8, `api_db_connections` 1–64,
    /// `prepared_statements` a boolean, and the `[profiling]` fields, each validated as the
    /// profile's are.
    #[test]
    fn the_profiling_overrides_are_validated() {
        let o = |v: Value| serde_json::from_value::<Overrides>(v);
        for bad in [
            json!({ "api_replicas": 0 }),
            json!({ "api_replicas": 9 }),
            json!({ "api_db_connections": 0 }),
            json!({ "api_db_connections": 65 }),
            json!({ "profiling": { "wait_sample_hz": 0 } }),
            json!({ "profiling": { "auto_explain_sample": 2.0 } }),
            json!({ "profiling": { "cpu_seconds": 0 } }),
            json!({ "profiling": { "cpu_roles": ["nope"] } }),
        ] {
            assert!(o(bad.clone()).unwrap().validate().is_err(), "{bad}");
        }
        // not a boolean, an unknown field, a window that is not one: refused when read
        for bad in [
            json!({ "prepared_statements": "on" }),
            json!({ "profiling": { "colour": "blue" } }),
            json!({ "profiling": { "window": "sometimes" } }),
        ] {
            assert!(o(bad.clone()).is_err(), "{bad}");
        }
        // each at the top of its range (together they pass the connection budget: refused)
        assert!(
            o(json!({ "api_replicas": 8, "api_db_connections": 4 }))
                .unwrap()
                .validate()
                .is_ok()
        );
        let ok = o(json!({
            "api_replicas": 2, "api_db_connections": 64, "prepared_statements": true,
            "profiling": { "enabled": true, "window": "run", "auto_explain_ms": 20,
                           "auto_explain_sample": 1.0, "wait_sample_hz": 100,
                           "cpu_roles": ["api"], "cpu_seconds": 600 }
        }))
        .unwrap();
        assert!(ok.validate().is_ok());
    }

    #[test]
    fn the_profiling_overrides_reach_the_profile_and_the_params() {
        let profile = Profile::load(crate::stack::profiles_dir().join("baseline.toml")).unwrap();
        // nothing overridden: the profile's (its defaults: the deployed stack's 8 and on)
        let (p, params) = Overrides::default().apply(profile.clone(), None, SHAPE);
        assert_eq!(
            (p.api_replicas, p.api_db_connections, p.prepared_statements),
            (1, 8, true)
        );
        assert_eq!(params.profiling, Profiling::default());
        let v = serde_json::to_value(&params).unwrap();
        assert_eq!(v["api_replicas"], 1);
        assert_eq!(v["api_db_connections"], 8);
        assert_eq!(v["prepared_statements"], true);
        assert_eq!(v["profiling"]["enabled"], false);
        assert_eq!(v["profiling"]["window"], "full_volume");

        let o: Overrides = serde_json::from_value(json!({
            "api_replicas": 3, "api_db_connections": 16, "prepared_statements": true,
            "profiling": { "enabled": true, "wait_sample_hz": 5 }
        }))
        .unwrap();
        let (p, params) = o.apply(profile, None, SHAPE);
        assert_eq!(
            (p.api_replicas, p.api_db_connections, p.prepared_statements),
            (3, 16, true)
        );
        // only the fields given change
        let want = Profiling {
            enabled: true,
            wait_sample_hz: 5,
            ..Profiling::default()
        };
        assert_eq!(p.profiling, want);
        assert_eq!(
            (
                params.api_replicas,
                params.api_db_connections,
                params.prepared_statements
            ),
            (3, 16, true)
        );
        assert_eq!(params.profiling, want);
    }

    fn staircase() -> Profile {
        Profile::load(crate::stack::profiles_dir().join("staircase.toml")).unwrap()
    }

    /// `staircase.toml` with two history days (2027-01-01 and 01-02) before the stair day
    /// (01-03), and a last day that only rolls.
    fn two_history_days() -> Profile {
        let t = std::fs::read_to_string(crate::stack::profiles_dir().join("staircase.toml"))
            .unwrap()
            .replacen("to = \"2027-01-02\"", "to = \"2027-01-03\"", 1)
            .replacen("last_day = \"2027-01-03\"", "last_day = \"2027-01-04\"", 1);
        let p = Profile::parse(&t).unwrap();
        assert_eq!(p.history_days(), 2);
        p
    }

    fn plan(start: f64, step: f64, steps: u32) -> StairPlan {
        StairPlan {
            start,
            step,
            steps,
            step_secs: 30,
            warmup_secs: 10,
            history_c: 256,
        }
    }

    #[test]
    fn the_staircase_shape_round_trips_as_json() {
        let s = Shape::Staircase(plan(500.0, 500.0, 8));
        let v = serde_json::to_value(s).unwrap();
        assert_eq!(v["staircase"]["steps"], 8);
        assert_eq!(v["staircase"]["history_c"], 256);
        assert_eq!(serde_json::from_value::<Shape>(v).unwrap(), s);
        // history_c and warmup_secs default; max is TOML only
        let given: Shape = serde_json::from_value(json!({"staircase": {
            "start": 100.0, "step": 50.0, "steps": 3, "step_secs": 20}}))
        .unwrap();
        let Shape::Staircase(p) = given else {
            panic!("{given:?}")
        };
        assert_eq!((p.warmup_secs, p.history_c), (0, 256));
        assert!(
            serde_json::from_value::<Shape>(json!({"staircase": {
                "start": 100.0, "step": 50.0, "max": 300.0, "step_secs": 20}}))
            .is_err()
        );
        assert_eq!(Load::from(s), Load::Staircase(plan(500.0, 500.0, 8)));
        assert_eq!(Shape::from(Load::from(s)), s);
        // a broken plan is a bad override
        let bad = Overrides {
            shape: Some(Shape::Staircase(plan(500.0, 500.0, 51))),
            ..Overrides::default()
        };
        assert!(bad.validate().is_err());
    }

    #[test]
    fn history_per_account_sets_the_history_days_commands() {
        let o = Overrides {
            history_per_account: Some(50),
            ..Overrides::default()
        };
        assert!(o.validate().is_ok());
        let (p, params) = o.apply(staircase(), None, SHAPE);
        assert_eq!(p.commands_per_day, 50);
        assert_eq!(params.commands_per_day, 50);
        assert_eq!(params.history_days, 1);
        assert_eq!(params.history_commands_per_account, 50);
        assert_eq!(params.stair_draws, Some(545_000));
        assert!(staircase_checks(&p, o.history_per_account).is_ok());
        // two history days: 25 a day
        let (p, params) = o.apply(two_history_days(), None, SHAPE);
        assert_eq!(p.commands_per_day, 25);
        assert_eq!(params.history_days, 2);
        assert_eq!(params.history_commands_per_account, 50);
        // ceil: 51 over 2 days is 26 a day, 52 driven
        let o51 = Overrides {
            history_per_account: Some(51),
            ..Overrides::default()
        };
        let (p, params) = o51.apply(two_history_days(), None, SHAPE);
        assert_eq!(p.commands_per_day, 26);
        assert_eq!(params.history_commands_per_account, 52);
        // 0: no history commands
        let o0 = Overrides {
            history_per_account: Some(0),
            ..Overrides::default()
        };
        let (p, params) = o0.apply(two_history_days(), None, SHAPE);
        assert_eq!(p.commands_per_day, 0);
        assert_eq!(params.history_commands_per_account, 0);
        // the params of a closed run: no stair, its history fields 0 and stair_draws left out
        let (_, params) = Overrides::default().apply(
            Profile::load(crate::stack::profiles_dir().join("baseline.toml")).unwrap(),
            None,
            SHAPE,
        );
        assert_eq!(
            (params.history_days, params.history_commands_per_account),
            (0, 0)
        );
        let v = serde_json::to_value(&params).unwrap();
        assert!(v.get("stair_draws").is_none(), "{v}");
        // read back without the new fields (an older results.json)
        let mut old = v.clone();
        old.as_object_mut().unwrap().remove("history_days");
        old.as_object_mut()
            .unwrap()
            .remove("history_commands_per_account");
        assert_eq!(serde_json::from_value::<Params>(old).unwrap(), params);
        // out of range
        let big = Overrides {
            history_per_account: Some(10_001),
            ..Overrides::default()
        };
        assert!(big.validate().is_err());
    }

    #[test]
    fn the_staircase_start_checks_refuse_what_cannot_run() {
        let bad = |profile: Profile, o: Overrides| {
            let (p, _) = o.apply(profile, None, SHAPE);
            staircase_checks(&p, o.history_per_account).unwrap_err()
        };
        // history_per_account needs a staircase
        let e = bad(
            Profile::load(crate::stack::profiles_dir().join("baseline.toml")).unwrap(),
            Overrides {
                history_per_account: Some(10),
                ..Overrides::default()
            },
        );
        assert!(e.contains("history_per_account"), "{e}");
        // ... and a history day when it is above 0
        let no_history = Profile::parse(
            &std::fs::read_to_string(crate::stack::profiles_dir().join("staircase.toml"))
                .unwrap()
                .replacen("from = \"2027-01-01\"", "from = \"2027-01-02\"", 1),
        )
        .unwrap();
        assert_eq!(no_history.history_days(), 0);
        let e = bad(
            no_history.clone(),
            Overrides {
                history_per_account: Some(10),
                ..Overrides::default()
            },
        );
        assert!(e.contains("history day"), "{e}");
        let (p, _) = Overrides {
            history_per_account: Some(0),
            ..Overrides::default()
        }
        .apply(no_history, None, SHAPE);
        assert!(staircase_checks(&p, Some(0)).is_ok());
        // a staircase on a profile with faults
        let e = bad(
            Profile::load(crate::stack::profiles_dir().join("ci.toml")).unwrap(),
            Overrides {
                shape: Some(Shape::Staircase(plan(100.0, 100.0, 2))),
                ..Overrides::default()
            },
        );
        assert!(e.contains("faults"), "{e}");
        // 545,000 draws over 10 accounts: far above 10,000 an account
        let e = bad(
            staircase(),
            Overrides {
                accounts: Some(10),
                ..Overrides::default()
            },
        );
        assert!(e.contains("10000") || e.contains("10,000"), "{e}");
        // a history day of 100,000 accounts × 50 = 5,000,000 commands
        let e = bad(
            staircase(),
            Overrides {
                accounts: Some(100_000),
                history_per_account: Some(50),
                ..Overrides::default()
            },
        );
        assert!(e.contains("3000000") || e.contains("3,000,000"), "{e}");
        // the profile as it is passes
        assert!(staircase_checks(&staircase(), None).is_ok());
        // a closed profile has nothing to check
        assert!(
            staircase_checks(
                &Profile::load(crate::stack::profiles_dir().join("ci.toml")).unwrap(),
                None
            )
            .is_ok()
        );
    }

    fn finding(check: Check, expected: bool) -> Finding {
        let mut f = Finding::new(check, "x");
        f.expected = expected;
        f
    }

    #[test]
    fn the_verdict_follows_the_pass_criteria() {
        let t = Thresholds::default();
        let j = measure::Judged::default();
        let passed = Summary {
            state: Some(RunState::Passed),
            drained: true,
            findings: vec![finding(Check::V7, true)],
            ..Summary::default()
        };
        let (s, c, _) = verdict(&passed, false, &t, &j);
        assert_eq!(s, RunState::Passed);
        assert_eq!(
            (c.correctness, c.liveness, c.performance),
            (Criterion::Passed, Criterion::Passed, Criterion::NotSet)
        );
        let late = Summary {
            findings: vec![finding(Check::Liveness, false)],
            ..passed.clone()
        };
        let (s, c, _) = verdict(&late, false, &t, &j);
        assert_eq!(
            (s, c.correctness, c.liveness),
            (RunState::Failed, Criterion::Passed, Criterion::Failed)
        );
        let stopped = Summary {
            state: Some(RunState::Stopped),
            drained: false,
            ..passed.clone()
        };
        let (s, c, _) = verdict(&stopped, false, &t, &j);
        assert_eq!(
            (s, c.correctness, c.liveness),
            (RunState::Stopped, Criterion::Pending, Criterion::Pending)
        );
        // a threshold that fails turns a passing run into a failed one
        let strict = Thresholds {
            max_p99_accept_ms: Some(1.0),
            ..t
        };
        let slow = measure::Judged {
            p99_accept_ms: Some(5.0),
            ..j
        };
        let (s, c, _) = verdict(&passed, false, &strict, &slow);
        assert_eq!((s, c.performance), (RunState::Failed, Criterion::Failed));
        let (s, _, _) = verdict(&passed, true, &t, &j);
        assert_eq!(s, RunState::Failed);
    }

    fn mixed() -> Profile {
        Profile::load(crate::stack::profiles_dir().join("mixed.toml")).unwrap()
    }

    /// Mixed measurement, Task 3: `online_share` above 0 and below 1, on a mixed profile only;
    /// `params` records the intake and, on a mixed profile, the share.
    #[test]
    fn the_online_share_override_is_validated_and_only_for_a_mixed_profile() {
        let o = |v: Value| serde_json::from_value::<Overrides>(v).unwrap();
        for bad in [
            json!({ "online_share": 0.0 }),
            json!({ "online_share": 1.0 }),
            json!({ "online_share": 1.5 }),
        ] {
            let e = o(bad.clone()).validate().unwrap_err();
            assert!(e.contains("online_share"), "{bad}: {e}");
        }
        let given = o(json!({ "online_share": 0.3 }));
        given.validate().unwrap();
        assert!(check_online_share(&mixed(), &given).is_ok());
        let e = check_online_share(&staircase(), &given).unwrap_err();
        assert!(e.contains("online_share"), "{e}");
        assert!(check_online_share(&staircase(), &Overrides::default()).is_ok());
        let (p, params) = given.apply(mixed(), None, SHAPE);
        assert_eq!(p.online_share, 0.3);
        assert_eq!(
            (params.intake, params.online_share),
            (Intake::Mixed, Some(0.3))
        );
        let (_, params) = Overrides::default().apply(staircase(), None, SHAPE);
        assert_eq!((params.intake, params.online_share), (Intake::Online, None));
        // an older results.json has neither
        let mut v = serde_json::to_value(&params).unwrap();
        v.as_object_mut().unwrap().remove("intake");
        assert_eq!(
            serde_json::from_value::<Params>(v).unwrap().intake,
            Intake::Online
        );
    }

    /// A mixed stair day needs batch postings and fits `MAX_DAY_COMMANDS`.
    #[test]
    fn a_mixed_stair_day_needs_a_batch_and_fits_the_day() {
        assert!(staircase_checks(&mixed(), None).is_ok());
        let mut p = mixed();
        p.commands_per_day = 120; // the README's largest run: 545,000 + 5,029 × 120
        assert!(staircase_checks(&p, None).is_ok());
        p.commands_per_day = 0;
        let e = staircase_checks(&p, None).unwrap_err();
        assert!(e.contains("commands_per_day"), "{e}");
        p.commands_per_day = 1_000; // 545,000 + 5,029,000
        let e = staircase_checks(&p, None).unwrap_err();
        assert!(e.contains("3000000"), "{e}");
    }
}
