//! The per-run profile report (profiling spec, "The per-run profile report"): `profile.json`
//! and `profile.md` in the run's folder, written whatever the run's end ([`build`],
//! [`write`]), and served by `GET /runs/{id}/profile`.
//!
//! Its parts:
//! - from Prometheus over the window ([`sections`]): each role's stages, the workers' split
//!   (Q1), the api's (Q2), the event legs and the drain (Q3), the consumers' own stages, the
//!   read store over the run, the series count;
//! - from the database: the wait sampler, the top statements, `auto_explain`'s plans;
//! - from the harness: its accept latency, the drain's timeline, `docker stats`, the flame
//!   graphs, and the observer's legs.
//!
//! With Prometheus off its sections say so; the database, harness and observer parts stay.
//! [`markdown`] renders the readable `profile.md`.

use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::control::{Params, Run};
use crate::observe::ObserverLegs;
use crate::profile::{Profiling, Window};

use super::prom::{Prom, Quantile};
use super::sampler::{ContainerSummary, WaitTotals};
use super::{Parts, Profiler, db, flame, plans};

pub mod markdown;
pub mod sections;

use sections::{
    ApiStages, ConsumeRate, ConsumerLegs, ConsumerStages, ReadstoreStep, SeriesCount, Span, Split,
    StageRow, WorkerContainer,
};

/// A part of the report: its data, or off and why.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Section<T> {
    Taken(T),
    Off(String),
}

impl<T> Section<T> {
    pub fn taken(&self) -> Option<&T> {
        match self {
            Section::Taken(t) => Some(t),
            Section::Off(_) => None,
        }
    }

    fn of(r: Result<T, String>) -> Section<T> {
        match r {
            Ok(t) => Section::Taken(t),
            Err(e) => Section::Off(e),
        }
    }
}

/// A container of the workers' section with no worker: sync-posting A decides each command in
/// the api, which records the ledger's inner stages without a `worker` label (and no `handle`).
pub const NO_WORKERS: &str = "no workers on this mechanism";

/// A list, or off when empty (no section is left empty without saying why).
fn listed<T>(r: Result<Vec<T>, String>, empty: &str) -> Section<Vec<T>> {
    match r {
        Ok(v) if v.is_empty() => Section::Off(empty.into()),
        r => Section::of(r),
    }
}

/// The window the report covers.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WindowInfo {
    pub kind: Window,
    pub from_ms: i64,
    pub to_ms: i64,
    pub seconds: i64,
    pub note: Option<String>,
}

/// Prometheus as the report found it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PromInfo {
    pub on: bool,
    pub why_off: Option<String>,
    pub series: Option<SeriesCount>,
}

/// The run's profiling settings, as the report states them for every run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Settings {
    pub profiling: Profiling,
    pub parts: Parts,
    pub sampler: SamplerSettings,
    pub auto_explain: AutoExplainSettings,
    pub track_planning: bool,
    pub api_replicas: u32,
    pub api_db_connections: u32,
    pub prepared_statements: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SamplerSettings {
    pub on: bool,
    pub hz: u32,
    pub samples: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AutoExplainSettings {
    pub on: bool,
    pub log_min_duration_ms: u32,
    pub sample_rate: f64,
    pub log_analyze: bool,
    pub log_timing: bool,
    pub log_nested_statements: bool,
}

/// One of the spec's "Done" checks: `ok` is `None` where there was nothing to check.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Check {
    pub name: String,
    pub ok: Option<bool>,
    pub detail: String,
}

/// The intake's own statements (`intake::submit`), by their full text: matched whole
/// (whitespace aside, [`same_statement`]), since a part of the text also matches the workers'
/// statements (`lock_account`'s `FROM account a JOIN transit t ... FOR UPDATE OF a`,
/// `open_account`'s `SELECT time_zone FROM transit WHERE id`). The clock's text is shared with
/// the workers and the sweep, so its server time cannot be split by role.
pub const API_STATEMENTS: [(&str, &str); 3] = [
    ("transit lookup", intake::submit::TRANSIT_LOOKUP),
    ("account lookup", intake::submit::ACCOUNT_LOOKUP),
    ("outcome lookup", intake::submit::OUTCOME_LOOKUP),
];

/// Whether `query`, as `pg_stat_statements` holds it, is the statement `text`: the same words
/// whatever the whitespace between them.
pub fn same_statement(query: &str, text: &str) -> bool {
    query.split_whitespace().eq(text.split_whitespace())
}

/// The posting transaction's statements that only the workers run (`ledger::store`), by a
/// part of their text.
pub const WORKER_ONLY_STATEMENTS: [(&str, &str); 4] = [
    ("lock_command", "pg_advisory_xact_lock(hashtextextended"),
    (
        "outcome_lookup",
        "SELECT command, outcome FROM command_outcome",
    ),
    // the worker's form (`store.rs`): the consumers' repair read is `booking_date >=`
    (
        "history",
        "FROM ledger_entry WHERE account_id = $1 AND value_date >=",
    ),
    ("record_outcome", "INSERT INTO command_outcome"),
];

/// The posting transaction's statements the sweep's catch-up also runs (`ledger::catch_up`:
/// `lock_account`, `dayend::book`'s `insert_ledger`, `update_account`, `insert_outbox` and its
/// delete). `pg_stat_statements` cannot split them by role. The clock, `BEGIN` and `COMMIT`
/// are left out of both lists: other roles share those texts too.
pub const SHARED_STATEMENTS: [(&str, &str); 5] = [
    (
        "lock_account",
        "SELECT a.transit_id, t.time_zone, a.product",
    ),
    ("insert_ledger", "INSERT INTO ledger_entry"),
    ("update_account", "UPDATE account SET open_day"),
    ("insert_outbox", "INSERT INTO outbox"),
    ("delete_outbox", "DELETE FROM outbox WHERE id = ANY"),
];

/// Some statements' calls over the run, by name, and those not among the top statements.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Calls {
    pub per_command: Option<f64>,
    pub calls: i64,
    pub found: BTreeMap<String, i64>,
    /// Not among the top statements, so not counted (the figure is a lower bound then).
    pub missing: Vec<String>,
}

/// The workers' round trips per command (`pg_stat_statements` over the run, the commands
/// handled over the same run). `workers` counts the statements only workers run: the round
/// trips per command. `with_sweep` counts those the sweep's catch-up also runs, as they are
/// (nothing is subtracted), beside the sweep's own rolls and passes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkerRoundTrips {
    pub commands: f64,
    /// Worker-only and shared together: the whole posting transaction's statements found,
    /// the sweep's calls of the shared ones included.
    pub total_per_command: f64,
    pub workers: Calls,
    pub with_sweep: Calls,
    pub sweep_rolls: Option<f64>,
    pub sweep_catch_ups: Option<f64>,
}

fn calls_of(top: &[db::Statement], list: &[(&str, &str)], commands: f64) -> Calls {
    let mut found = BTreeMap::new();
    let mut missing = vec![];
    for (name, needle) in list {
        let hits: Vec<&db::Statement> = top.iter().filter(|s| s.query.contains(needle)).collect();
        if hits.is_empty() {
            missing.push(name.to_string());
        } else {
            found.insert(name.to_string(), hits.iter().map(|s| s.calls).sum());
        }
    }
    let calls: i64 = found.values().sum();
    Calls {
        per_command: (!found.is_empty()).then(|| calls as f64 / commands),
        calls,
        found,
        missing,
    }
}

/// [`WorkerRoundTrips`] from the top statements, the commands handled and the sweep's counts.
pub fn worker_round_trips(
    top: &[db::Statement],
    commands: Option<f64>,
    sweep: (Option<f64>, Option<f64>),
) -> Result<WorkerRoundTrips, String> {
    let commands = commands
        .filter(|n| *n > 0.0)
        .ok_or("no command handled over the run")?;
    let workers = calls_of(top, &WORKER_ONLY_STATEMENTS, commands);
    let with_sweep = calls_of(top, &SHARED_STATEMENTS, commands);
    if workers.found.is_empty() && with_sweep.found.is_empty() {
        return Err("the posting transaction's statements are not among the top 20".into());
    }
    Ok(WorkerRoundTrips {
        commands,
        total_per_command: (workers.calls + with_sweep.calls) as f64 / commands,
        workers,
        with_sweep,
        sweep_rolls: sweep.0,
        sweep_catch_ups: sweep.1,
    })
}

/// The residual's label: what client time less server time holds. Never "connection wait"
/// alone.
pub const RESIDUAL_LABEL: &str = "client time less server time: the wait behind other \
     submissions on the connection, the server's parse and analysis (which pg_stat_statements \
     does not count), the network, and the api's tokio scheduling";

/// A statement of the intake, server side.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ApiStatement {
    pub name: String,
    pub query: String,
    pub calls: i64,
    pub server_plan_ms_mean: f64,
    pub server_exec_ms_mean: f64,
}

/// The api's split (Q2's table).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Api {
    pub stages: Section<ApiStages>,
    /// The intake's statements among the top statements.
    pub statements: Section<Vec<ApiStatement>>,
    pub residual: Residual,
    pub accept: Accept,
    pub spread: Section<Spread>,
    /// Each api connection's share of samples active (`api-<host>-<i>`).
    pub backend_active_share: Section<BTreeMap<String, f64>>,
    pub notes: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Residual {
    pub label: String,
    /// Client `prepare` and `execute` per statement executed.
    pub client_ms_per_statement: Option<f64>,
    /// Server plan and execution per call of the intake's statements.
    pub server_ms_per_statement: Option<f64>,
    pub residual_ms: Option<f64>,
    pub why_not: Option<String>,
}

/// The harness's accept latency against the api's `request`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Accept {
    /// Client side, the answers within the window (the same population as `request`).
    pub harness_mean_ms: Option<f64>,
    /// Client side, the whole run (for reference only).
    pub harness_run_mean_ms: Option<f64>,
    pub harness: Value,
    /// Server side, every replica over the window.
    pub request_mean_ms: Option<f64>,
    /// The network and the api's accept queue.
    pub minus_request_ms: Option<f64>,
}

/// The api replicas' spread (`hptp_intake_requests_total` per instance).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Spread {
    pub replicas: u32,
    /// Each instance's share of the requests.
    pub shares: BTreeMap<String, f64>,
    /// The least share a replica may have: the spec's 25% with 3 replicas (0.75 / replicas).
    pub least: Option<f64>,
    pub valid_for_q2: bool,
    pub why_invalid: Option<String>,
}

/// The spread of `requests` (per instance) over `replicas` replicas.
pub fn spread(replicas: u32, requests: &BTreeMap<String, f64>) -> Spread {
    let total: f64 = requests.values().sum();
    let shares: BTreeMap<String, f64> = requests
        .iter()
        .map(|(i, n)| (i.clone(), if total > 0.0 { n / total } else { 0.0 }))
        .collect();
    let least = (replicas > 1).then(|| 0.75 / f64::from(replicas));
    let why = least.and_then(|least| {
        if shares.len() != replicas as usize {
            return Some(format!(
                "{} replica(s) had requests, not {replicas}",
                shares.len()
            ));
        }
        shares.iter().find(|(_, s)| **s < least).map(|(i, s)| {
            format!(
                "{i} had {:.1}% of the requests, under {:.1}%",
                s * 100.0,
                least * 100.0
            )
        })
    });
    Spread {
        replicas,
        shares,
        least,
        valid_for_q2: why.is_none(),
        why_invalid: why,
    }
}

/// The observer's legs, in milliseconds.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ObserverLeg {
    pub stage: String,
    pub count: u64,
    pub mean_ms: f64,
    pub p50_ms: f64,
    pub p99_ms: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ObserverLegsReport {
    pub legs: Vec<ObserverLeg>,
    pub sum_of_means_ms: Option<f64>,
    pub accept_to_applied_mean_ms: Option<f64>,
    pub gap: Option<f64>,
}

/// The observer's legs from its HDR histograms.
pub fn observer_legs(l: &ObserverLegs) -> ObserverLegsReport {
    let legs: Vec<ObserverLeg> = l
        .all()
        .iter()
        .map(|(stage, h)| {
            let p = h.p();
            ObserverLeg {
                stage: stage.to_string(),
                count: p.count,
                mean_ms: if p.count > 0 {
                    h.histogram().mean() / 1000.0
                } else {
                    0.0
                },
                p50_ms: p.p50,
                p99_ms: p.p99,
            }
        })
        .collect();
    let mean = |s: &str| {
        legs.iter()
            .find(|l| l.stage == s && l.count > 0)
            .map(|l| l.mean_ms)
    };
    let total = mean("accept_to_applied");
    let parts: Option<f64> = ["queue_wait", "ledger_to_kafka", "kafka_to_consumer"]
        .iter()
        .map(|s| mean(s))
        .sum();
    let gap = match (parts, total) {
        (Some(s), Some(t)) if t > 0.0 => Some((s - t).abs() / t),
        _ => None,
    };
    ObserverLegsReport {
        legs,
        sum_of_means_ms: parts,
        accept_to_applied_mean_ms: total,
        gap,
    }
}

/// Q3's table: the legs, the split, the drain.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Legs {
    pub consumers: Section<Vec<ConsumerLegs>>,
    pub observer: Section<ObserverLegsReport>,
    pub split: Section<Split>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Drain {
    /// `results.json`'s `drain.timeline` and `drain.per_consumer`.
    pub timeline: Value,
    pub per_consumer: Value,
    pub from_ms: Option<i64>,
    pub to_ms: Option<i64>,
    pub rates: Section<Vec<ConsumeRate>>,
    pub stages: Section<Vec<ConsumerStages>>,
}

/// The database waits of one `application_name`, or of a worker container's workers together.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WaitGroup {
    pub name: String,
    /// Prometheus's `instance`s, joined through the container's hostname: every address it
    /// had over the run (a restart may move it).
    pub instances: Vec<String>,
    pub samples: u64,
    pub rows: Vec<WaitRow>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WaitRow {
    pub state: Option<String>,
    pub wait_event_type: Option<String>,
    pub wait_event: Option<String>,
    pub share: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FlameEntry {
    pub role: String,
    pub host: Option<String>,
    #[serde(flatten)]
    pub outcome: flame::Outcome,
    pub file: Option<String>,
}

/// The harness's own figures.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Harness {
    pub accept: Value,
    pub accept_mean_ms: Option<f64>,
    pub max_queue_depth: Option<i64>,
}

/// The whole report: `profile.json`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Report {
    pub run_id: String,
    /// Why the full build failed, when this is the fallback without Prometheus.
    #[serde(default)]
    pub build_failed: Option<String>,
    pub state: Value,
    pub error: Value,
    pub window: WindowInfo,
    pub prometheus: PromInfo,
    pub settings: Settings,
    /// The closed list of stage values (`stages::STAGES`), for the UI.
    pub stage_names: Vec<String>,
    pub summary: Vec<String>,
    pub checks: Vec<Check>,
    pub workers: Section<Vec<WorkerContainer>>,
    /// The workers' round trips per command, beside the api's.
    pub worker_round_trips: Section<WorkerRoundTrips>,
    pub api: Api,
    pub legs: Legs,
    pub drain: Drain,
    pub consumers: Section<Vec<ConsumerStages>>,
    pub readstore_over_run: Section<Vec<ReadstoreStep>>,
    pub db_waits: Section<Vec<WaitGroup>>,
    pub statements: Section<Vec<db::Statement>>,
    pub slow_plans: Section<Vec<plans::SlowPlan>>,
    pub containers: Section<Vec<ContainerSummary>>,
    pub flames: Section<Vec<FlameEntry>>,
    pub harness: Harness,
    pub notes: Vec<String>,
}

/// The window: the full-volume intake (its first start to its last barrier) or the whole run;
/// the run's span when the intake never ran.
pub fn window(
    kind: Window,
    intake: &[(jiff::civil::Date, i64, i64)],
    run: (i64, i64),
) -> WindowInfo {
    let (from, to, note) = match kind {
        Window::Run => (run.0, run.1, None),
        Window::FullVolume => {
            let from = intake.iter().map(|(_, f, _)| *f).min();
            let to = intake.iter().map(|(_, _, t)| *t).max();
            match (from, to) {
                (Some(f), Some(t)) => (
                    f,
                    t,
                    (intake.len() > 1).then(|| {
                        format!(
                            "{} full-volume days: from the first's intake to the last's barrier, \
                             the steps between included",
                            intake.len()
                        )
                    }),
                ),
                _ => (
                    run.0,
                    run.1,
                    Some(
                        "the full-volume intake never ran: the report covers the run's span".into(),
                    ),
                ),
            }
        }
    };
    WindowInfo {
        kind,
        from_ms: from,
        to_ms: to,
        seconds: (to - from).div_euclid(1000).max(0),
        note,
    }
}

fn ms_of(v: &Value) -> Option<i64> {
    v.as_str()
        .and_then(|s| s.parse::<jiff::Timestamp>().ok())
        .map(|t| t.as_millisecond())
}

/// The aggregate wait row over the ledger's backends: A's pool (`api-*`) and the workers
/// (`worker-*`) together. The `LWLock:WALWrite` share of this row is the spec's.
pub const LEDGER_BACKENDS: &str = "ledger backends (api-* and worker-*)";

/// Whether `name` is one of the ledger's backends for [`LEDGER_BACKENDS`].
fn is_ledger_backend(name: &str) -> bool {
    name.starts_with("api-") || name.starts_with("worker-")
}

/// The database waits by `application_name`, and each worker container's workers together
/// (`worker-<host>`), each joined to its Prometheus instance through `hosts`.
pub fn wait_groups(t: &WaitTotals, hosts: &sections::Hosts) -> Vec<WaitGroup> {
    type Key = (Option<String>, Option<String>, Option<String>);
    let mut by: BTreeMap<String, BTreeMap<Key, u64>> = BTreeMap::new();
    for c in &t.counts {
        let key = (
            c.state.clone(),
            c.wait_event_type.clone(),
            c.wait_event.clone(),
        );
        *by.entry(c.name.clone())
            .or_default()
            .entry(key.clone())
            .or_default() += c.count;
        if is_ledger_backend(&c.name) {
            *by.entry(LEDGER_BACKENDS.into())
                .or_default()
                .entry(key.clone())
                .or_default() += c.count;
        }
        // `worker-<host>-<n>`: the container's group too
        if let Some(container) = c
            .name
            .strip_prefix("worker-")
            .and_then(|r| r.rsplit_once('-'))
            .filter(|(_, n)| n.chars().all(|c| c.is_ascii_digit()))
            .map(|(host, _)| format!("worker-{host} (all workers)"))
        {
            *by.entry(container).or_default().entry(key).or_default() += c.count;
        }
    }
    by.into_iter()
        .map(|(name, keys)| {
            let all: u64 = keys.values().sum();
            let host = match name
                .strip_suffix(" (all workers)")
                .and_then(|n| n.strip_prefix("worker-"))
            {
                Some(h) => Some(h.to_string()),
                None if name == LEDGER_BACKENDS => None,
                None => ["worker-", "api-"]
                    .iter()
                    .find_map(|p| name.strip_prefix(p))
                    .and_then(|r| r.rsplit_once('-'))
                    .map(|(h, _)| h.to_string()),
            };
            let instances: Vec<String> = host
                .and_then(|h| hosts.get(&h))
                .map(|a| a.iter().map(|a| format!("{a}:9100")).collect())
                .unwrap_or_default();
            let mut rows: Vec<WaitRow> = keys
                .into_iter()
                .map(|((state, wt, we), n)| WaitRow {
                    state,
                    wait_event_type: wt,
                    wait_event: we,
                    share: n as f64 / all.max(1) as f64,
                })
                .collect();
            rows.sort_by(|a, b| b.share.total_cmp(&a.share));
            WaitGroup {
                name,
                instances,
                samples: all,
                rows,
            }
        })
        .collect()
}

/// The intake's statements among `top`.
pub fn api_statements(top: &[db::Statement]) -> Vec<ApiStatement> {
    API_STATEMENTS
        .iter()
        .filter_map(|(name, needle)| {
            let s = top.iter().find(|s| same_statement(&s.query, needle))?;
            let calls = s.calls.max(1) as f64;
            Some(ApiStatement {
                name: name.to_string(),
                query: s.query.clone(),
                calls: s.calls,
                server_plan_ms_mean: s.total_plan_ms / calls,
                server_exec_ms_mean: s.total_exec_ms / calls,
            })
        })
        .collect()
}

/// The residual from the api's stages (all replicas) and its statements.
pub fn residual(all: Option<&[StageRow]>, statements: &[ApiStatement]) -> Residual {
    let sum = |s: &str| all.and_then(|a| a.iter().find(|r| r.stage == s));
    let client = match (sum("prepare"), sum("execute")) {
        (p, Some(e)) if e.count > 0.0 => {
            Some((p.map_or(0.0, |p| p.sum_s) + e.sum_s) / e.count * 1000.0)
        }
        _ => None,
    };
    let calls: i64 = statements.iter().map(|s| s.calls).sum();
    let server = (calls > 0).then(|| {
        statements
            .iter()
            .map(|s| (s.server_plan_ms_mean + s.server_exec_ms_mean) * s.calls as f64)
            .sum::<f64>()
            / calls as f64
    });
    let why_not = match (client, server) {
        (None, _) => Some("no api execute stage in the window".to_string()),
        (_, None) => Some(
            "the intake's statements are not among the top 20 of pg_stat_statements".to_string(),
        ),
        _ => None,
    };
    Residual {
        label: RESIDUAL_LABEL.into(),
        client_ms_per_statement: client,
        server_ms_per_statement: server,
        residual_ms: client.zip(server).map(|(c, s)| c - s),
        why_not,
    }
}

/// Prometheus's scrape interval in seconds: `deploy/stack/prometheus.yml`'s `scrape_interval`
/// (1s). Change both together.
pub const SCRAPE_INTERVAL_S: f64 = 1.0;

/// The `workers_unaccounted` check's base limit: the spec's 2%.
pub const UNACCOUNTED_BASE: f64 = 0.02;

/// The `legs_sum` check's base limit: the spec's 1%.
pub const LEGS_BASE: f64 = 0.01;

/// What a window's ends can add to a share: each counter is read at a scrape, up to one scrape
/// interval off the window's ends, over the window's length. 0 for an empty window.
pub fn scrape_slack(window_seconds: i64) -> f64 {
    if window_seconds > 0 {
        SCRAPE_INTERVAL_S / window_seconds as f64
    } else {
        0.0
    }
}

/// A check's limit over a window of `window_seconds`: `base` + scrape interval / window, so a
/// short window is not failed by the scrape's granularity and a long one keeps about `base`.
pub fn window_limit(base: f64, window_seconds: i64) -> f64 {
    base + scrape_slack(window_seconds)
}

/// How a limit is stated in a check's detail: `4.44% (2% + 1 s scrape / 41 s window)`.
fn limit_text(base: f64, window_seconds: i64) -> String {
    format!(
        "{:.2}% ({}% + {} s scrape / {} s window)",
        window_limit(base, window_seconds) * 100.0,
        base * 100.0,
        SCRAPE_INTERVAL_S,
        window_seconds
    )
}

/// The spec's "Done" checks, from the report's sections. `workers_unaccounted` and `legs_sum`
/// allow their base (2%, 1%) plus the scrape interval over the window ([`window_limit`]).
pub fn checks(r: &Report) -> Vec<Check> {
    let mut out = vec![];
    let secs = r.window.seconds;
    // workers: at most 2% (+ the scrape's share of the window) unaccounted, each
    let unaccounted = window_limit(UNACCOUNTED_BASE, secs);
    out.push(match r.workers.taken() {
        Some(cs) => {
            let bad: Vec<String> = cs
                .iter()
                .flat_map(|c| {
                    c.workers
                        .iter()
                        .filter(|w| w.unaccounted.abs() > unaccounted)
                        .map(move |w| {
                            format!(
                                "{} worker {}: {:.1}%",
                                c.instance,
                                w.worker,
                                w.unaccounted * 100.0
                            )
                        })
                })
                .collect();
            let n: usize = cs.iter().map(|c| c.workers.len()).sum();
            Check {
                name: "workers_unaccounted".into(),
                ok: (n > 0).then_some(bad.is_empty()),
                detail: if bad.is_empty() {
                    format!(
                        "{n} worker(s), each within {} unaccounted",
                        limit_text(UNACCOUNTED_BASE, secs)
                    )
                } else {
                    format!(
                        "over {} unaccounted: {}",
                        limit_text(UNACCOUNTED_BASE, secs),
                        bad.join("; ")
                    )
                },
            }
        }
        None => Check {
            name: "workers_unaccounted".into(),
            ok: None,
            detail: "the workers' section is off".into(),
        },
    });
    // inner stages: at least 90% of handle
    out.push(match r.workers.taken() {
        Some(cs) => {
            let known: Vec<(&str, f64)> = cs
                .iter()
                .filter_map(|c| c.inner_coverage.map(|v| (c.instance.as_str(), v)))
                .collect();
            let bad: Vec<String> = known
                .iter()
                .filter(|(_, v)| *v < 0.9)
                .map(|(i, v)| format!("{i}: {:.1}%", v * 100.0))
                .collect();
            let from_api = cs
                .iter()
                .filter(|c| c.workers.is_empty() && !c.inner.is_empty())
                .count();
            Check {
                name: "inner_stages".into(),
                ok: (!known.is_empty()).then_some(bad.is_empty()),
                detail: if known.is_empty() && from_api > 0 {
                    format!(
                        "{from_api} container(s) with the inner stages from the api ({NO_WORKERS}): \
                         no handle to compare them with"
                    )
                } else if bad.is_empty() {
                    format!("{} container(s), each at least 90% of handle", known.len())
                } else {
                    format!("under 90% of handle: {}", bad.join("; "))
                },
            }
        }
        None => Check {
            name: "inner_stages".into(),
            ok: None,
            detail: "the workers' section is off".into(),
        },
    });
    // legs: the means add up within 1% (+ the scrape's share of the window)
    let legs = window_limit(LEGS_BASE, secs);
    let mut gaps: Vec<(String, f64)> = vec![];
    if let Some(cs) = r.legs.consumers.taken() {
        gaps.extend(
            cs.iter()
                .filter_map(|c| c.gap.map(|g| (c.consumer.clone(), g))),
        );
    }
    if let Some(o) = r.legs.observer.taken() {
        gaps.extend(o.gap.map(|g| ("observer".to_string(), g)));
    }
    let bad: Vec<String> = gaps
        .iter()
        .filter(|(_, g)| *g > legs)
        .map(|(c, g)| format!("{c}: {:.2}%", g * 100.0))
        .collect();
    out.push(Check {
        name: "legs_sum".into(),
        ok: (!gaps.is_empty()).then_some(bad.is_empty()),
        detail: if gaps.is_empty() {
            "no legs to check".into()
        } else if bad.is_empty() {
            format!(
                "{} source(s), each mean sum within {} of accept_to_applied",
                gaps.len(),
                limit_text(LEGS_BASE, secs)
            )
        } else {
            format!(
                "off by more than {}: {}",
                limit_text(LEGS_BASE, secs),
                bad.join("; ")
            )
        },
    });
    // quantiles: each one past the top bucket is marked, and none above it is a plain value
    let (clipped, unmarked) = quantile_audit(r);
    out.push(Check {
        name: "quantiles".into(),
        ok: Some(unmarked.is_empty()),
        detail: if !unmarked.is_empty() {
            format!("past the top bucket, unmarked: {}", unmarked.join(", "))
        } else if clipped.is_empty() {
            "no quantile past the top bucket".into()
        } else {
            format!(
                "{} quantile(s) past the top bucket, each marked \"> 3,600 s\": {}",
                clipped.len(),
                clipped.join(", ")
            )
        },
    });
    out
}

/// The top finite bucket of every `*_stage_seconds` histogram.
fn top_bucket() -> f64 {
    stages::STAGE_BUCKETS.last().copied().unwrap_or(3600.0)
}

/// Every reported quantile checked: those in the `+Inf` bucket (each must print as "> …"),
/// and those unmarked (a plain value past the top bucket, or a marked one that does not print
/// as above it).
fn quantile_audit(r: &Report) -> (Vec<String>, Vec<String>) {
    let mut clipped = vec![];
    let mut unmarked = vec![];
    let top = top_bucket();
    for (what, row) in all_rows(r) {
        for (q, v) in [("p50", row.p50_s), ("p99", row.p99_s)] {
            let name = format!("{what} {} {q}", row.stage);
            match v {
                Some(Quantile::Above { .. }) => {
                    if !quantile_text(v).starts_with("> ") {
                        unmarked.push(name.clone());
                    }
                    clipped.push(name);
                }
                Some(Quantile::Value(x)) if x > top => unmarked.push(name),
                _ => {}
            }
        }
    }
    (clipped, unmarked)
}

/// Every stage row of the report, named by where it is.
fn all_rows(r: &Report) -> Vec<(String, &StageRow)> {
    let mut out: Vec<(String, &StageRow)> = vec![];
    fn push<'a>(out: &mut Vec<(String, &'a StageRow)>, what: String, rows: &'a [StageRow]) {
        out.extend(rows.iter().map(|row| (what.clone(), row)));
    }
    if let Some(cs) = r.workers.taken() {
        for c in cs {
            for w in &c.workers {
                push(&mut out, format!("worker {}", w.worker), &w.stages);
                if let Some(q) = &w.queue_wait {
                    push(
                        &mut out,
                        format!("worker {}", w.worker),
                        std::slice::from_ref(q),
                    );
                }
            }
            push(&mut out, "inner".into(), &c.inner);
        }
    }
    if let Some(a) = r.api.stages.taken() {
        push(&mut out, "api".into(), &a.all);
        for rep in &a.replicas {
            push(&mut out, format!("api {}", rep.instance), &rep.stages);
        }
    }
    if let Some(cs) = r.legs.consumers.taken() {
        for c in cs {
            push(&mut out, c.consumer.clone(), &c.legs);
        }
    }
    for (when, s) in [("", &r.consumers), ("drain ", &r.drain.stages)] {
        if let Some(cs) = s.taken() {
            for c in cs {
                push(&mut out, format!("{when}{}", c.consumer), &c.stages);
            }
        }
    }
    out
}

/// "Where the time went": each consumer's mean accept → applied by leg, and the workers' and
/// the api's top stages.
pub fn summary(r: &Report) -> Vec<String> {
    let mut out = vec![];
    if let Some(cs) = r.legs.consumers.taken() {
        for c in cs {
            let legs: Vec<String> = c
                .legs
                .iter()
                .filter(|l| l.stage != "accept_to_applied")
                .filter_map(|l| Some(format!("{} {}", l.stage, markdown::secs(l.mean_s?))))
                .collect();
            if let Some(t) = c.accept_to_applied_mean_s {
                out.push(format!(
                    "{}: accept → applied {} mean = {}",
                    c.consumer,
                    markdown::secs(t),
                    legs.join(" + ")
                ));
            }
        }
    } else if let Some(o) = r.legs.observer.taken()
        && let Some(t) = o.accept_to_applied_mean_ms
    {
        out.push(format!(
            "observer: accept → read {:.1} ms mean (Prometheus off: the consumers' legs are \
             not known)",
            t
        ));
    }
    if let Some(cs) = r.workers.taken() {
        let mut by: BTreeMap<String, f64> = BTreeMap::new();
        let mut n = 0.0;
        for w in cs.iter().flat_map(|c| &c.workers) {
            n += 1.0;
            for s in &w.stages {
                *by.entry(s.stage.clone()).or_default() += s.share.unwrap_or(0.0);
            }
        }
        let mut v: Vec<(String, f64)> = by.into_iter().map(|(s, x)| (s, x / n)).collect();
        v.sort_by(|a, b| b.1.total_cmp(&a.1));
        let top: Vec<String> = v
            .iter()
            .take(3)
            .map(|(s, x)| format!("{s} {:.0}%", x * 100.0))
            .collect();
        if !top.is_empty() {
            out.push(format!("workers' wall time: {}", top.join(", ")));
        }
    }
    if let Some(a) = r.api.stages.taken() {
        let mut v: Vec<&StageRow> = a.all.iter().filter(|s| s.stage != "request").collect();
        v.sort_by(|a, b| b.share.unwrap_or(0.0).total_cmp(&a.share.unwrap_or(0.0)));
        let top: Vec<String> = v
            .iter()
            .take(3)
            .filter_map(|s| Some(format!("{} {:.0}%", s.stage, s.share? * 100.0)))
            .collect();
        if !top.is_empty() {
            out.push(format!("api request time: {}", top.join(", ")));
        }
    }
    if out.is_empty() {
        out.push("no stage data: Prometheus was off and the observer kept no legs".into());
    }
    out
}

/// What [`build`] reads besides the run: Prometheus.
pub struct Sources<'a> {
    pub prom: &'a dyn Prom,
}

/// Prometheus answers, or why not.
async fn probe(prom: &dyn Prom, at_s: i64) -> Result<(), String> {
    super::prom::vector(&prom.instant("vector(1)", at_s).await?).map(|_| ())
}

/// The report of `run`, whose `results.json` is `results`.
pub async fn build(src: Sources<'_>, run: &Run, results: &Value) -> Report {
    let profiler: &Profiler = &run.profiler();
    let measure = run.measure();
    let params: Option<Params> = serde_json::from_value(results["params"].clone()).ok();
    let profiling = params
        .as_ref()
        .map(|p| p.profiling.clone())
        .unwrap_or_default();
    let started = ms_of(&results["status"]["started_at"]).unwrap_or(0);
    let ended = ms_of(&results["status"]["ended_at"]).unwrap_or_else(crate::measure::now_ms);
    let window = window(
        profiling.window,
        &measure.intake_windows(),
        (started, ended),
    );
    let span = Span::of(window.from_ms, window.to_ms);
    let depth = measure.depth_per_s();
    let hosts = profiler.hosts();
    let parts: Parts = serde_json::from_value(results["profile"].clone()).unwrap_or_default();
    let taken = |p: &str| parts.taken.iter().any(|t| t == p);
    let mut notes: Vec<String> = vec![];

    let prom_on = probe(src.prom, span.at_s).await;
    let prom = prom_on.as_ref().ok().map(|_| src.prom);
    let off = |why: &str| match &prom_on {
        Err(e) => format!("Prometheus was off ({e})"),
        Ok(()) => why.to_string(),
    };
    macro_rules! from_prom {
        ($p:ident => $e:expr, $empty:expr) => {
            match prom {
                Some($p) => listed($e.await, $empty),
                None => Section::Off(off("")),
            }
        };
    }

    let series = match prom {
        Some(p) => sections::series(p, span.at_s).await.ok(),
        None => None,
    };
    // with no worker (A), a container's only rows are the ledger's inner stages, from the api
    let workers: Section<Vec<WorkerContainer>> = from_prom!(
        p => sections::workers(p, span, &depth, &hosts),
        "no worker stages in the window"
    );
    let consumer_legs: Section<Vec<ConsumerLegs>> =
        from_prom!(p => sections::legs(p, span), "no event legs in the window");
    let split = match (prom, consumer_legs.taken(), workers.taken()) {
        (Some(p), Some(l), Some(w)) => match sections::split(p, span, l, w).await {
            Ok(Some(s)) => Section::Taken(s),
            Ok(None) => Section::Off("no ledger_to_kafka leg or no handle in the window".into()),
            Err(e) => Section::Off(e),
        },
        (None, ..) => Section::Off(off("")),
        _ => Section::Off("needs both the event legs and the workers' inner stages".into()),
    };
    let observer = match profiler.legs() {
        Some(l) => Section::Taken(observer_legs(&l)),
        None => Section::Off(
            "the observer kept no legs: host mode (its clock is the host's, not the Docker \
             VM's), the local stack, or a run that ended before its observer started"
                .into(),
        ),
    };

    // the api
    let api_stages = match prom {
        Some(p) => match sections::api(p, span, &hosts).await {
            Ok(a) if a.replicas.is_empty() => {
                Section::Off("no api stages in the window".to_string())
            }
            r => Section::of(r),
        },
        None => Section::Off(off("")),
    };
    let statements = profiler.statements();
    let api_statements = api_statements(&statements);
    let residual = residual(
        api_stages.taken().map(|a| a.all.as_slice()),
        &api_statements,
    );
    let request_mean_ms = api_stages
        .taken()
        .and_then(|a| a.all.iter().find(|r| r.stage == "request"))
        .and_then(|r| r.mean_s)
        .map(|s| s * 1000.0);
    let harness_mean_ms = measure.accept_mean_ms_between(window.from_ms, window.to_ms);
    let harness_run_mean_ms = measure.accept_mean_ms();
    let accept_p = results["figures"]["latency_ms"]["accept"].clone();
    let api_replicas = params.as_ref().map_or(1, |p| p.api_replicas);
    let spread_s = match api_stages.taken() {
        Some(a) => Section::Taken(spread(
            api_replicas,
            &a.replicas
                .iter()
                .map(|r| (r.instance.clone(), r.requests))
                .collect(),
        )),
        None => Section::Off(off("no api stages in the window")),
    };
    let totals = profiler.waits.totals();
    let api_active: BTreeMap<String, f64> = totals
        .counts
        .iter()
        .filter(|c| c.name.starts_with("api-") && c.state.as_deref() == Some("active"))
        .fold(BTreeMap::new(), |mut m, c| {
            *m.entry(c.name.clone()).or_default() += c.share;
            m
        });
    let api = Api {
        stages: api_stages,
        statements: if !taken(super::PG_STAT_STATEMENTS) {
            Section::Off("pg_stat_statements was off".into())
        } else if api_statements.is_empty() {
            Section::Off("the intake's statements are not among the top 20".into())
        } else {
            Section::Taken(api_statements)
        },
        residual,
        accept: Accept {
            harness_mean_ms,
            harness_run_mean_ms,
            harness: accept_p.clone(),
            request_mean_ms,
            minus_request_ms: harness_mean_ms.zip(request_mean_ms).map(|(h, r)| h - r),
        },
        spread: spread_s,
        backend_active_share: if api_active.is_empty() {
            Section::Off(if totals.samples == 0 {
                "the wait sampler was off".into()
            } else {
                "no api connection was sampled active".into()
            })
        } else {
            Section::Taken(api_active)
        },
        notes: vec![
            "accept − request compares the harness's accepts answered within the window with \
             the api's request over the same window"
                .into(),
            "the residual's client side covers the window and includes the clock statement; \
             its server side (pg_stat_statements) covers the whole run and leaves the clock out"
                .into(),
            "the clock statement's text is shared by the api, the workers and the sweep: its \
             server time cannot be split by role, so the api's client timings stand for it, and \
             the server time per statement leaves it out"
                .into(),
            "reliable-command's queries (pgmq.send inside `send`) stay unprepared: their \
             prepare round trips remain with PREPARED_STATEMENTS on"
                .into(),
        ],
    };

    // the drain
    let timeline = results["drain"]["timeline"].clone();
    let at = |e: &str| {
        timeline.as_array().and_then(|t| {
            t.iter()
                .find(|x| x["event"] == e)
                .and_then(|x| x["at_ms"].as_i64())
        })
    };
    let drain_from = at("queue_empty").or(at("drain_start"));
    let drain_to = at("drain_end").or(at("verify_end"));
    let (rates, drain_stages) = match (prom, drain_from, drain_to) {
        (Some(p), Some(f), Some(t)) if t > f => {
            let s = Span::of(f, t);
            (
                listed(sections::consume_rates(p, s).await, "no events consumed"),
                listed(sections::consumers(p, s).await, "no consumer stages"),
            )
        }
        (None, ..) => (Section::Off(off("")), Section::Off(off(""))),
        _ => {
            let why = "the run did not reach the end of its drain";
            (Section::Off(why.into()), Section::Off(why.into()))
        }
    };
    let consumers = from_prom!(
        p => sections::consumers(p, span),
        "no consumer stages in the window"
    );
    let worker_round_trips = if !taken(super::PG_STAT_STATEMENTS) {
        Section::Off("pg_stat_statements was off".into())
    } else {
        match prom {
            Some(p) => {
                let run_span = Span::of(started, ended);
                match sections::run_counts(p, run_span).await {
                    Ok((n, rolls, passes)) => Section::of(worker_round_trips(
                        &profiler.statements(),
                        n,
                        (rolls, passes),
                    )),
                    Err(e) => Section::Off(e),
                }
            }
            None => Section::Off(off("")),
        }
    };
    let readstore_over_run = match prom {
        Some(p) => listed(
            sections::readstore_over_run(p, started.div_euclid(1000), span.at_s.max(ended / 1000))
                .await,
            "no read store events in the run",
        ),
        None => Section::Off(off("")),
    };

    // the database
    let db_waits = if totals.samples == 0 {
        Section::Off(if profiling.enabled {
            "the wait sampler took no sample (its window never opened, or the local stack)".into()
        } else {
            "the wait sampler is off: [profiling].enabled is false".into()
        })
    } else {
        Section::Taken(wait_groups(&totals, &hosts))
    };
    let statements_s = if taken(super::PG_STAT_STATEMENTS) {
        listed(Ok(statements), "pg_stat_statements had no statement")
    } else {
        Section::Off("pg_stat_statements was off (the local stack, or its read failed)".into())
    };
    let slow_plans = match profiler.plans() {
        Some(Ok(e)) => listed(
            Ok(plans::distinct(&e, &depth)),
            "auto_explain logged no plan over its threshold in the window",
        ),
        Some(Err(e)) => Section::Off(format!("the postgres log was not read: {e}")),
        None => Section::Off(if taken(super::AUTO_EXPLAIN) {
            "auto_explain was on, but its log was not read (the run ended before)".into()
        } else {
            "auto_explain was off".into()
        }),
    };
    let containers = listed(
        Ok(profiler.stats.summary()),
        "docker stats took no sample (the local stack, or the window never opened)",
    );
    let flames = if profiling.cpu_roles.is_empty() {
        Section::Off("none asked for: [profiling].cpu_roles is empty".into())
    } else {
        let mut f: Vec<FlameEntry> = profiler
            .flames()
            .into_iter()
            .map(|f| FlameEntry {
                file: f.file(),
                role: f.role,
                host: f.host,
                outcome: f.outcome,
            })
            .collect();
        for role in &profiling.cpu_roles {
            if !f.iter().any(|x| &x.role == role) {
                f.push(FlameEntry {
                    role: role.clone(),
                    host: None,
                    outcome: flame::Outcome::Off(
                        "not taken: the run ended before its window".into(),
                    ),
                    file: None,
                });
            }
        }
        Section::Taken(f)
    };
    if let Err(e) = &prom_on {
        notes.push(format!(
            "Prometheus was off ({e}): the stages, legs, consume rates and the read store over \
             the run are not known; the database, harness and observer parts stay"
        ));
    }
    notes.extend(window.note.clone());

    let settings = Settings {
        sampler: SamplerSettings {
            on: taken(super::DB_WAITS),
            hz: profiling.wait_sample_hz,
            samples: totals.samples,
        },
        auto_explain: AutoExplainSettings {
            on: taken(super::AUTO_EXPLAIN),
            log_min_duration_ms: profiling.auto_explain_ms,
            sample_rate: profiling.auto_explain_sample,
            log_analyze: true,
            log_timing: false,
            log_nested_statements: true,
        },
        track_planning: taken(super::TRACK_PLANNING),
        api_replicas,
        api_db_connections: params.as_ref().map_or(1, |p| p.api_db_connections),
        prepared_statements: params.as_ref().is_some_and(|p| p.prepared_statements),
        profiling,
        parts,
    };
    let mut r = Report {
        run_id: results["run_id"].as_str().unwrap_or_default().to_string(),
        build_failed: None,
        state: results["status"]["state"].clone(),
        error: results["error"].clone(),
        prometheus: PromInfo {
            on: prom_on.is_ok(),
            why_off: prom_on.err(),
            series,
        },
        window,
        settings,
        stage_names: stages::STAGES.iter().map(|s| s.to_string()).collect(),
        summary: vec![],
        checks: vec![],
        workers,
        worker_round_trips,
        api,
        legs: Legs {
            consumers: consumer_legs,
            observer,
            split,
        },
        drain: Drain {
            timeline,
            per_consumer: results["drain"]["per_consumer"].clone(),
            from_ms: drain_from,
            to_ms: drain_to,
            rates,
            stages: drain_stages,
        },
        consumers,
        readstore_over_run,
        db_waits,
        statements: statements_s,
        slow_plans,
        containers,
        flames,
        harness: Harness {
            accept: accept_p,
            accept_mean_ms: harness_run_mean_ms,
            max_queue_depth: depth.values().copied().max(),
        },
        notes,
    };
    r.checks = checks(&r);
    r.summary = summary(&r);
    r
}

/// `profile.json`, `profile.md`, the flame graphs and `auto_explain.log` into `dir`. Each file
/// on its own: a failure of one leaves the others.
pub fn write(dir: &Path, r: &Report, profiler: &Profiler) -> Vec<String> {
    let mut errors = vec![];
    let mut put = |name: &str, bytes: &[u8]| {
        if let Err(e) = std::fs::write(dir.join(name), bytes) {
            errors.push(format!("{name}: {e}"));
        }
    };
    let json = serde_json::to_vec_pretty(r).unwrap_or_else(|e| {
        format!("{{\"error\": \"the report did not serialise: {e}\"}}").into_bytes()
    });
    put("profile.json", &json);
    put("profile.md", markdown::render(r).as_bytes());
    for f in profiler.flames() {
        if let Some(name) = f.file() {
            put(&name, &f.svg);
        }
    }
    if let Some(Ok(e)) = profiler.plans()
        && !e.is_empty()
    {
        put("auto_explain.log", plans::to_log(&e).as_bytes());
    }
    errors
}

/// The longest a report's build may take (Prometheus's queries included) before the run
/// ends with a report that says so.
pub const BUILD_LIMIT: std::time::Duration = std::time::Duration::from_secs(180);

/// [`build`] on a task of its own, within `limit`: a panic or a timeout is an error (the
/// run still ends, with [`write_failed`]'s report).
pub async fn build_guarded(
    prom: std::sync::Arc<dyn Prom>,
    run: std::sync::Arc<Run>,
    results: Value,
    limit: std::time::Duration,
) -> Result<Report, String> {
    let task = tokio::spawn(async move {
        build(
            Sources {
                prom: prom.as_ref(),
            },
            &run,
            &results,
        )
        .await
    });
    let abort = task.abort_handle();
    match tokio::time::timeout(limit, task).await {
        Ok(Ok(r)) => Ok(r),
        Ok(Err(e)) => Err(format!("the report's build failed: {e}")),
        Err(_) => {
            abort.abort();
            Err(format!(
                "the report's build took over {} s (Prometheus not answering?)",
                limit.as_secs()
            ))
        }
    }
}

/// The report within `limit`; if that build panics or runs out of time, the report again
/// without Prometheus (its database, harness and observer parts, built from what the run
/// holds) saying why. `Err` only when that fails too.
pub async fn build_with_fallback(
    prom: std::sync::Arc<dyn Prom>,
    run: std::sync::Arc<Run>,
    results: Value,
    limit: std::time::Duration,
) -> Result<Report, String> {
    let why = match build_guarded(prom, run.clone(), results.clone(), limit).await {
        Ok(r) => return Ok(r),
        Err(why) => why,
    };
    let off = std::sync::Arc::new(super::prom::Unavailable(format!("not asked: {why}")));
    match build_guarded(off, run, results, FALLBACK_LIMIT).await {
        Ok(mut r) => {
            r.notes.insert(
                0,
                format!(
                    "the full report could not be built ({why}): this one leaves out Prometheus"
                ),
            );
            r.build_failed = Some(why);
            Ok(r)
        }
        Err(again) => Err(format!("{why}; without Prometheus too: {again}")),
    }
}

/// The fallback's own limit: it asks nothing over the network.
pub const FALLBACK_LIMIT: std::time::Duration = std::time::Duration::from_secs(30);

/// [`write`], and if it panics (rendering), [`write_failed`].
pub fn write_guarded(dir: &Path, r: &Report, profiler: &Profiler, results: &Value) -> Vec<String> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| write(dir, r, profiler))) {
        Ok(errors) => errors,
        Err(_) => write_failed(dir, results, "writing the report panicked"),
    }
}

/// A minimal report when the full one could not be built: the run, its state and why.
pub fn write_failed(dir: &Path, results: &Value, why: &str) -> Vec<String> {
    let json = serde_json::json!({
        "run_id": results["run_id"],
        "state": results["status"]["state"],
        "error": results["error"],
        "report_failed": why,
    });
    let md = format!(
        "# Profile of run {}\n\nState: {}\n\n**The profile report could not be built:** \
         {why}.\n",
        results["run_id"].as_str().unwrap_or(""),
        results["status"]["state"].as_str().unwrap_or("unknown")
    );
    let mut errors = vec![];
    let pretty = serde_json::to_vec_pretty(&json).unwrap_or_default();
    for (name, bytes) in [("profile.json", pretty), ("profile.md", md.into_bytes())] {
        if let Err(e) = std::fs::write(dir.join(name), bytes) {
            errors.push(format!("{name}: {e}"));
        }
    }
    errors
}

/// A quantile as the report prints it: seconds, or "> 3,600 s" past the top bucket.
pub fn quantile_text(q: Option<Quantile>) -> String {
    match q {
        None => "–".into(),
        Some(Quantile::Value(s)) => markdown::secs(s),
        Some(Quantile::Above { above }) => format!("> {} s", markdown::thousands(above)),
    }
}

#[cfg(test)]
mod tests;
