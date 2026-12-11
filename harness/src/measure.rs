//! What a run measures (spec, "Measured"), from the outside: HDR histograms of the answer
//! latency (to a decided answer: `200`, `201`, `422`; sync-posting spec, "Measures") and of
//! submit-to-published latency (the broker's `LogAppendTime` minus the driver's send time),
//! 1-second buckets of decided answers (by kind and status too) and of outcomes published, the
//! roll time per transit
//! and day, the consumer lags, the output lags and the queue; the headline (spec, "The
//! headline") and the performance criterion (spec, "Pass criteria" 3).
//!
//! [`Measure`] is fed by the driver (latencies, clock moves, intake windows, days closed), by
//! [`sample`] once a second (the observer's buckets and closes, the queue, the lags, the
//! outputs) and read as a [`Snapshot`] (the control API's) and as the figures of
//! `results.json`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::time::Duration;

use hdrhistogram::Histogram;
use hdrhistogram::serialization::V2DeflateSerializer;
use hdrhistogram::serialization::interval_log::{IntervalLogWriterBuilder, Tag};
use jiff::Timestamp;
use jiff::civil::Date;
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjectPath;
use serde::{Deserialize, Serialize};

use crate::control::Phase;
use crate::observe::Observer;
use crate::profile::Thresholds;
use crate::stack::{GL_BUCKET, RECON_BUCKET, Stack};

/// The per-second series a snapshot holds: the last 300 seconds.
pub const SERIES_SECONDS: i64 = 300;
/// The share of a full-volume day's intake left out of the headline at each end.
pub const HEADLINE_TRIM: f64 = 0.05;
/// The largest latency recorded: an hour, in microseconds (larger ones are recorded as it).
const MAX_MICROS: u64 = 3_600_000_000;

/// `{p50, p95, p99, max, count}` in milliseconds, over the run so far.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct P {
    pub p50: f64,
    pub p95: f64,
    pub p99: f64,
    pub max: f64,
    pub count: u64,
}

/// One latency's HDR histogram, in microseconds.
#[derive(Clone, Debug)]
pub struct Latency(Histogram<u64>);

impl Default for Latency {
    fn default() -> Self {
        Latency::new()
    }
}

impl Latency {
    pub fn new() -> Latency {
        Latency(Histogram::new_with_bounds(1, MAX_MICROS, 3).expect("valid bounds"))
    }

    pub fn record(&mut self, d: Duration) {
        let us = (d.as_micros() as u64).clamp(1, MAX_MICROS);
        self.0.record(us).expect("within bounds");
    }

    /// A latency in milliseconds, not negative.
    pub fn record_ms(&mut self, ms: u64) {
        self.record(Duration::from_millis(ms));
    }

    pub fn p(&self) -> P {
        let ms = |us: u64| us as f64 / 1000.0;
        if self.0.is_empty() {
            return P::default();
        }
        P {
            p50: ms(self.0.value_at_quantile(0.50)),
            p95: ms(self.0.value_at_quantile(0.95)),
            p99: ms(self.0.value_at_quantile(0.99)),
            max: ms(self.0.max()),
            count: self.0.len(),
        }
    }

    pub fn histogram(&self) -> &Histogram<u64> {
        &self.0
    }
}

/// The buckets of `series` from `to - n + 1` to `to`, a second each, 0 where none.
pub fn trailing(series: &BTreeMap<i64, u64>, to: i64, n: i64) -> Vec<(i64, u64)> {
    (to - n + 1..=to)
        .map(|t| (t, series.get(&t).copied().unwrap_or(0)))
        .collect()
}

/// How far around a day's intake window (the driver's clock) its publications are looked for
/// (the broker's clock).
pub const HEADLINE_MARGIN_S: i64 = 2;

/// The buckets of each day's publications (spec, "The headline"): the window is the day's first
/// to last publication in broker time, found within its intake window (Unix seconds, inclusive)
/// widened by [`HEADLINE_MARGIN_S`]; a second each, 0 where none, with the first and last
/// [`HEADLINE_TRIM`] of it (rounded up) left out. The days are pooled.
pub fn headline_buckets(series: &BTreeMap<i64, u64>, windows: &[(i64, i64)]) -> Vec<u64> {
    let mut out = Vec::new();
    for (from, to) in windows {
        let mut published = series
            .range(from - HEADLINE_MARGIN_S..=to + HEADLINE_MARGIN_S)
            .filter(|(_, n)| **n > 0)
            .map(|(t, _)| *t);
        let Some(first) = published.next() else {
            continue;
        };
        let last = published.next_back().unwrap_or(first);
        let all: Vec<u64> = (first..=last)
            .map(|t| series.get(&t).copied().unwrap_or(0))
            .collect();
        let trim = (all.len() as f64 * HEADLINE_TRIM).ceil() as usize;
        if all.len() > 2 * trim {
            out.extend_from_slice(&all[trim..all.len() - trim]);
        }
    }
    out
}

/// `pg_stat_wal`'s counters read at one moment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct WalMark {
    pub records: i64,
    pub bytes: f64,
    pub syncs: i64,
}

/// A full-volume day's intake window, in Unix milliseconds, with `pg_stat_wal` at its edges.
#[derive(Clone, Copy, Debug, PartialEq)]
struct WalWindow {
    from_ms: i64,
    to_ms: i64,
    from: WalMark,
    to: WalMark,
}

/// `results.json`'s `wal`: the WAL per command decided in the same window (spec, "What is
/// measured"). A figure is `None` when no command was decided there.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct WalFigures {
    pub bytes_per_decided: Option<f64>,
    pub syncs_per_decided: Option<f64>,
    pub records_per_decided: Option<f64>,
}

/// The counters' deltas over each window `(from, to, decided in it)`, summed, divided by the
/// decided ones summed. `None` when there is no window; each figure `None` when nothing was
/// decided (and never a negative one: a reset counter reads as `None` too).
pub fn wal_figures(windows: &[(WalMark, WalMark, u64)]) -> Option<WalFigures> {
    if windows.is_empty() {
        return None;
    }
    let decided: u64 = windows.iter().map(|w| w.2).sum();
    let delta = |f: &dyn Fn(&WalMark) -> f64| -> Option<f64> {
        let d: f64 = windows.iter().map(|(a, b, _)| f(b) - f(a)).sum();
        (decided > 0 && d >= 0.0).then(|| d / decided as f64)
    };
    Some(WalFigures {
        bytes_per_decided: delta(&|m| m.bytes),
        syncs_per_decided: delta(&|m| m.syncs as f64),
        records_per_decided: delta(&|m| m.records as f64),
    })
}

/// The `q`-th percentile (0 to 100) of `values`, nearest rank; `None` when empty.
pub fn percentile(values: &[f64], q: f64) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    let mut v = values.to_vec();
    v.sort_by(f64::total_cmp);
    let rank = ((q / 100.0) * v.len() as f64).ceil() as usize;
    Some(v[rank.clamp(1, v.len()) - 1])
}

/// The median of `values` (the mean of the middle two of an even count); `None` when empty.
pub fn median(values: &[f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    let mut v = values.to_vec();
    v.sort_by(f64::total_cmp);
    let n = v.len();
    Some(if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    })
}

/// The longest run of empty buckets inside the windows, in seconds.
pub fn longest_stall(series: &BTreeMap<i64, u64>, windows: &[(i64, i64)]) -> u64 {
    let mut longest = 0;
    for (from, to) in windows {
        let mut run = 0;
        for t in *from..=*to {
            if series.get(&t).copied().unwrap_or(0) == 0 {
                run += 1;
                longest = longest.max(run);
            } else {
                run = 0;
            }
        }
    }
    longest
}

/// A criterion's verdict (the control API's `Status.criteria`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Criterion {
    Pending,
    Passed,
    Failed,
    NotSet,
}

/// The figures the performance criterion judges (spec, "Pass criteria" 3).
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Judged {
    pub median_throughput: Option<f64>,
    pub p99_accept_ms: Option<f64>,
    pub p99_publish_ms: Option<f64>,
    pub max_roll_s: Option<f64>,
    pub max_output_lag_s: Option<f64>,
}

/// One threshold against its figure: `passed` is null when the profile sets no threshold (the
/// figure is reported, not judged).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Judgement {
    pub name: String,
    pub threshold: Option<f64>,
    pub value: Option<f64>,
    pub passed: Option<bool>,
}

/// The performance criterion: each threshold the profile sets must hold (a minimum for the
/// throughput, a maximum for the rest); a figure that was never measured fails a threshold set
/// on it. `NotSet` when the profile sets none.
pub fn judge(t: &Thresholds, f: &Judged) -> (Criterion, Vec<Judgement>) {
    let rows = [
        (
            "min_median_throughput",
            t.min_median_throughput,
            f.median_throughput,
            true,
        ),
        (
            "max_p99_accept_ms",
            t.max_p99_accept_ms,
            f.p99_accept_ms,
            false,
        ),
        (
            "max_p99_publish_ms",
            t.max_p99_publish_ms,
            f.p99_publish_ms,
            false,
        ),
        ("max_roll_s", t.max_roll_s, f.max_roll_s, false),
        (
            "max_output_lag_s",
            t.max_output_lag_s,
            f.max_output_lag_s,
            false,
        ),
    ];
    let judged: Vec<Judgement> = rows
        .into_iter()
        .map(|(name, threshold, value, minimum)| Judgement {
            name: name.to_string(),
            threshold,
            value,
            passed: threshold.map(|th| match value {
                Some(v) if minimum => v >= th,
                Some(v) => v <= th,
                None => false,
            }),
        })
        .collect();
    let set: Vec<bool> = judged.iter().filter_map(|j| j.passed).collect();
    let criterion = if set.is_empty() {
        Criterion::NotSet
    } else if set.iter().all(|p| *p) {
        Criterion::Passed
    } else {
        Criterion::Failed
    };
    (criterion, judged)
}

/// The control API's `Snapshot`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Snapshot {
    pub at: Timestamp,
    pub day: Option<Date>,
    pub phase: Option<Phase>,
    pub throughput: Throughput,
    pub latency_ms: Latencies,
    pub queue: Queue,
    pub lag: Lag,
    pub output_lag_s: OutputLag,
    pub roll_s: Vec<Roll>,
    pub findings: FindingCounts,
    /// The database waits of the last 30 s (profiling spec, "DB waits panel"): empty outside
    /// a profiled window. Set by the run ([`crate::control::Run::refresh_snapshot`]).
    #[serde(default)]
    pub db_waits: Vec<crate::profiling::sampler::DbWait>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Throughput {
    /// Decided answers, `[[t, n]]`: `t` a Unix second, the last [`SERIES_SECONDS`].
    #[serde(default)]
    pub decided_per_s: Vec<(i64, u64)>,
    /// The old name of `decided_per_s`, kept for one release (the UI reads it).
    pub accepted_per_s: Vec<(i64, u64)>,
    pub published_per_s: Vec<(i64, u64)>,
    pub by_outcome: ByOutcome,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ByOutcome {
    pub deposited: u64,
    pub withdrawn: u64,
    pub rejected: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Latencies {
    /// The answer latency: to each decided answer, the decision included.
    #[serde(default)]
    pub answered: P,
    /// The old name of `answered`, kept for one release (the UI and the profile report read it).
    pub accept: P,
    pub publish: P,
}

impl Latencies {
    pub fn new(answered: P, publish: P) -> Latencies {
        Latencies {
            answered,
            accept: answered,
            publish,
        }
    }
}

/// The command queue: its messages ready or in flight (`depth`), and those parked behind an
/// open TSQ entry (`parked`), which stay in the queue table; null until sampled.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Queue {
    pub depth: Option<i64>,
    pub parked: Option<i64>,
}

/// Each consumer group's lag in messages; null until sampled.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lag {
    pub readstore: Option<i64>,
    pub gl: Option<i64>,
    pub archiver: Option<i64>,
}

/// The latest day's output lag in seconds (the most of its transits), null until one is seen.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OutputLag {
    pub gl: Option<f64>,
    pub recon_report: Option<f64>,
    pub recon_checks: Option<f64>,
}

/// The roll on `day`: from the clock's move to `day` to the last account's `day_closed` or
/// `day_end_failed` for the day before, in `transit`.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Roll {
    pub transit: i32,
    pub day: Date,
    pub seconds: f64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FindingCounts {
    pub expected: u64,
    pub unexpected: u64,
}

/// What the observer counted: outcomes published per second (broker time), by event type, and
/// per (transit, day closed) the broker time of the last `day_closed` (not late) or
/// `day_end_failed`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Observed {
    pub published: BTreeMap<i64, u64>,
    pub by_type: BTreeMap<String, u64>,
    pub closes: BTreeMap<(i32, Date), i64>,
}

/// The outputs of one (transit, day), each the seconds from the day's close to its object.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Outputs {
    pub gl: Option<f64>,
    pub recon_report: Option<f64>,
    pub checks_gl: Option<f64>,
    pub checks_readstore: Option<f64>,
}

impl Outputs {
    fn complete(&self) -> bool {
        self.gl.is_some()
            && self.recon_report.is_some()
            && self.checks_gl.is_some()
            && self.checks_readstore.is_some()
    }

    fn checks(&self) -> Option<f64> {
        Some(self.checks_gl?.max(self.checks_readstore?))
    }

    fn most(&self) -> Option<f64> {
        [
            self.gl,
            self.recon_report,
            self.checks_gl,
            self.checks_readstore,
        ]
        .into_iter()
        .flatten()
        .reduce(f64::max)
    }
}

/// Which output of a (transit, day).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Output {
    Gl,
    ReconReport,
    ChecksGl,
    ChecksReadstore,
}

impl Output {
    pub const ALL: [Output; 4] = [
        Output::Gl,
        Output::ReconReport,
        Output::ChecksGl,
        Output::ChecksReadstore,
    ];

    /// Its bucket and object path (contract 5; plan 9's report paths).
    pub fn object(self, transit: i32, day: Date) -> (&'static str, String) {
        match self {
            Output::Gl => (
                GL_BUCKET,
                format!("gl/dt={day}/transit={transit}/_manifest.json"),
            ),
            Output::ReconReport => (
                RECON_BUCKET,
                format!("reports/dt={day}/transit={transit}/day-end.json"),
            ),
            Output::ChecksGl => (RECON_BUCKET, recon::check::path(transit, day, "gl")),
            Output::ChecksReadstore => {
                (RECON_BUCKET, recon::check::path(transit, day, "readstore"))
            }
        }
    }
}

#[derive(Default)]
struct Inner {
    /// The answer latency: to each decided answer.
    answered: Latency,
    publish: Latency,
    /// Submit-to-published latencies below 0: the broker's clock behind the driver's.
    negative_publish: u64,
    /// What a figure could not be, said once each (a negative output lag or roll).
    notes: Vec<String>,
    /// Decided answers per Unix second.
    decided: BTreeMap<i64, u64>,
    /// The same, by `kind/status` (`deposit/accepted`, `open/opened` ...).
    decided_by: BTreeMap<String, BTreeMap<i64, u64>>,
    /// Per Unix second of the answer: the answer latencies' sum in µs and their count.
    answer_us: BTreeMap<i64, (u64, u64)>,
    observed: Observed,
    /// Full-volume days' intake, (day, from, to) in Unix milliseconds: from the intake's start
    /// to its barrier.
    intake: Vec<(Date, i64, i64)>,
    /// `pg_stat_wal` at the edges of each full-volume day's intake.
    wal: Vec<WalWindow>,
    /// When the clock moved to each day, in Unix milliseconds.
    clock: BTreeMap<Date, i64>,
    /// The days the product changes (a restart with another product right after the clock).
    product_change: BTreeSet<Date>,
    /// When each day's barrier passed: its outputs' lag counts from then (spec, "Output lag").
    closed: BTreeMap<Date, i64>,
    transits: Vec<i32>,
    outputs: BTreeMap<(i32, Date), Outputs>,
    queue: Queue,
    max_queue: Option<i64>,
    /// The queue's depth (parked ones apart) every second it was sampled: `[[t, depth]]`.
    queue_series: BTreeMap<i64, i64>,
    lag: Lag,
    max_lag: Lag,
}

/// A run's measurements, shared by the driver, the sampler and the control API.
#[derive(Default)]
pub struct Measure {
    inner: Mutex<Inner>,
}

fn max_opt(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    }
}

/// Now, in Unix milliseconds.
pub fn now_ms() -> i64 {
    Timestamp::now().as_millisecond()
}

impl Measure {
    pub fn new(transits: Vec<i32>) -> Measure {
        let m = Measure::default();
        m.lock().transits = transits;
        m
    }

    /// The run's transits, whose outputs are looked for (a run's driver sets them).
    pub fn set_transits(&self, transits: Vec<i32>) {
        self.lock().transits = transits;
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// A command of `kind` (`open`, `deposit`, `withdrawal`) decided at `at_ms` (Unix): answered
    /// `200`, `201` or `422` with body `status` (`opened`, `accepted`, `rejected`), `latency`
    /// after it was due.
    pub fn decided(&self, at_ms: i64, latency: Duration, kind: &str, status: &str) {
        let mut i = self.lock();
        let second = at_ms.div_euclid(1000);
        i.answered.record(latency);
        *i.decided.entry(second).or_default() += 1;
        *i.decided_by
            .entry(format!("{kind}/{status}"))
            .or_default()
            .entry(second)
            .or_default() += 1;
        let us = latency.as_micros().min(u128::from(u64::MAX)) as u64;
        let s = i.answer_us.entry(second).or_default();
        s.0 += us;
        s.1 += 1;
    }

    /// An accepted command's outcome published `ms` after it was sent.
    /// A negative one (the broker's clock behind the driver's) is counted apart, not recorded.
    pub fn published(&self, ms: i64) {
        let mut i = self.lock();
        match u64::try_from(ms) {
            Ok(ms) => i.publish.record_ms(ms),
            Err(_) => i.negative_publish += 1,
        }
    }

    pub fn observed(&self, observed: Observed) {
        self.lock().observed = observed;
    }

    /// The clock moved to `day` at `at_ms`; `product_change` if the product changes that day.
    pub fn clock_moved(&self, day: Date, at_ms: i64, product_change: bool) {
        let mut i = self.lock();
        i.clock.insert(day, at_ms);
        if product_change {
            i.product_change.insert(day);
        }
    }

    /// A full-volume day's intake, from its start to its barrier, in Unix milliseconds.
    pub fn intake(&self, day: Date, from_ms: i64, to_ms: i64) {
        self.lock().intake.push((day, from_ms, to_ms));
    }

    /// `day`'s barrier passed at `at_ms`: its outputs are looked for from then.
    pub fn barrier(&self, day: Date, at_ms: i64) {
        self.lock().closed.insert(day, at_ms);
    }

    /// The (transit, day, output)s closed and not yet seen, to look for.
    pub fn pending_outputs(&self) -> Vec<(i32, Date, Output)> {
        let i = self.lock();
        let mut out = Vec::new();
        for day in i.closed.keys() {
            for t in &i.transits {
                let have = i.outputs.get(&(*t, *day)).copied().unwrap_or_default();
                if have.complete() {
                    continue;
                }
                for o in Output::ALL {
                    let seen = match o {
                        Output::Gl => have.gl,
                        Output::ReconReport => have.recon_report,
                        Output::ChecksGl => have.checks_gl,
                        Output::ChecksReadstore => have.checks_readstore,
                    };
                    if seen.is_none() {
                        out.push((*t, *day, o));
                    }
                }
            }
        }
        out
    }

    /// What a figure could not be, said once in `results.json`'s notes.
    pub fn add_note(&self, note: String) {
        self.lock().notes.push(note);
    }

    /// `output` of (transit, day) seen at `at_ms`.
    pub fn output_seen(&self, transit: i32, day: Date, output: Output, at_ms: i64) {
        let mut i = self.lock();
        let Some(closed) = i.closed.get(&day).copied() else {
            return;
        };
        if at_ms < closed {
            // looked for only after the barrier, so the anchor is wrong: said, not recorded
            let note = format!(
                "{output:?} of transit {transit}, {day}: seen {} ms before its barrier",
                closed - at_ms
            );
            i.notes.push(note);
            return;
        }
        let s = (at_ms - closed) as f64 / 1000.0;
        let o = i.outputs.entry((transit, day)).or_default();
        let slot = match output {
            Output::Gl => &mut o.gl,
            Output::ReconReport => &mut o.recon_report,
            Output::ChecksGl => &mut o.checks_gl,
            Output::ChecksReadstore => &mut o.checks_readstore,
        };
        slot.get_or_insert(s);
    }

    /// When the command queue emptied (the drain timeline's start), in milliseconds on the
    /// second: its first sample of depth 0 after its last non-zero one. `None` while it is not
    /// empty, or was never sampled above 0.
    pub fn queue_emptied_ms(&self) -> Option<i64> {
        let i = self.lock();
        let (last_busy, _) = i.queue_series.iter().rev().find(|(_, d)| **d > 0)?;
        i.queue_series
            .range(last_busy + 1..)
            .next()
            .map(|(t, _)| t * 1000)
    }

    /// `pg_stat_wal` at the start of a full-volume day's intake and at its barrier, with the
    /// window's Unix-millisecond edges (the same ones as [`Measure::intake`]'s).
    pub fn wal_window(&self, from_ms: i64, to_ms: i64, from: WalMark, to: WalMark) {
        self.lock().wal.push(WalWindow {
            from_ms,
            to_ms,
            from,
            to,
        });
    }

    /// The full-volume days' intake windows, `(day, from_ms, to_ms)` (the profiled window).
    pub fn intake_windows(&self) -> Vec<(Date, i64, i64)> {
        self.lock().intake.clone()
    }

    /// The queue's depth each second it was sampled, by Unix second.
    pub fn depth_per_s(&self) -> BTreeMap<i64, i64> {
        self.lock().queue_series.clone()
    }

    /// The mean answer latency (client side, to a decided answer) of the answers from `from_ms` to
    /// `to_ms` (to the second), in milliseconds; `None` when there were none.
    pub fn accept_mean_ms_between(&self, from_ms: i64, to_ms: i64) -> Option<f64> {
        let i = self.lock();
        let (sum, n) = i
            .answer_us
            .range(from_ms.div_euclid(1000)..=to_ms.div_euclid(1000))
            .fold((0u64, 0u64), |(s, n), (_, (a, b))| (s + a, n + b));
        (n > 0).then(|| sum as f64 / n as f64 / 1000.0)
    }

    /// The mean answer latency (client side, to a decided answer) over the run, in
    /// milliseconds; `None` before the first.
    pub fn accept_mean_ms(&self) -> Option<f64> {
        let i = self.lock();
        let h = i.answered.histogram();
        (!h.is_empty()).then(|| h.mean() / 1000.0)
    }

    /// The queue sampled at `at_ms`.
    pub fn queue(&self, at_ms: i64, q: Queue) {
        let mut i = self.lock();
        i.queue = q;
        i.max_queue = max_opt(i.max_queue, q.depth);
        if let Some(d) = q.depth {
            i.queue_series.insert(at_ms.div_euclid(1000), d);
        }
    }

    pub fn lag(&self, lag: Lag) {
        let mut i = self.lock();
        i.lag = lag;
        i.max_lag = Lag {
            readstore: max_opt(i.max_lag.readstore, lag.readstore),
            gl: max_opt(i.max_lag.gl, lag.gl),
            archiver: max_opt(i.max_lag.archiver, lag.archiver),
        };
    }

    /// Each roll: per transit and day `D` after the first, from the clock's move to `D` to the
    /// last close of `D − 1` the observer read.
    pub fn rolls(&self) -> Vec<Roll> {
        let i = self.lock();
        rolls(&i)
    }

    /// The snapshot at `at`.
    pub fn snapshot(
        &self,
        at: Timestamp,
        day: Option<Date>,
        phase: Option<Phase>,
        findings: FindingCounts,
    ) -> Snapshot {
        let i = self.lock();
        let now = at.as_second();
        let latest = |f: &dyn Fn(&Outputs) -> Option<f64>| -> Option<f64> {
            let day = i
                .outputs
                .iter()
                .filter(|(_, o)| f(o).is_some())
                .map(|((_, d), _)| *d)
                .max()?;
            i.outputs
                .iter()
                .filter(|((_, d), _)| *d == day)
                .filter_map(|(_, o)| f(o))
                .reduce(f64::max)
        };
        Snapshot {
            at,
            day,
            phase,
            throughput: Throughput {
                decided_per_s: trailing(&i.decided, now, SERIES_SECONDS),
                accepted_per_s: trailing(&i.decided, now, SERIES_SECONDS),
                published_per_s: trailing(&i.observed.published, now, SERIES_SECONDS),
                by_outcome: by_outcome(&i.observed.by_type),
            },
            latency_ms: Latencies::new(i.answered.p(), i.publish.p()),
            queue: i.queue,
            lag: i.lag,
            output_lag_s: OutputLag {
                gl: latest(&|o| o.gl),
                recon_report: latest(&|o| o.recon_report),
                recon_checks: latest(&|o| o.checks()),
            },
            roll_s: rolls(&i),
            findings,
            db_waits: vec![],
        }
    }

    /// The figures of `results.json`, and what the performance criterion judges.
    pub fn figures(&self) -> Figures {
        let i = self.lock();
        let windows: Vec<(i64, i64)> = i
            .intake
            .iter()
            .map(|(_, from, to)| (from.div_euclid(1000), to.div_euclid(1000)))
            .collect();
        let buckets: Vec<f64> = headline_buckets(&i.observed.published, &windows)
            .into_iter()
            .map(|n| n as f64)
            .collect();
        let decided_buckets: Vec<f64> = headline_buckets(&i.decided, &windows)
            .into_iter()
            .map(|n| n as f64)
            .collect();
        let all_rolls = rolls(&i);
        let ordinary: Vec<f64> = all_rolls
            .iter()
            .filter(|r| !i.product_change.contains(&r.day))
            .map(|r| r.seconds)
            .collect();
        let change: Vec<Roll> = all_rolls
            .iter()
            .filter(|r| i.product_change.contains(&r.day))
            .copied()
            .collect();
        let answered = i.answered.p();
        let publish = i.publish.p();
        let by = by_outcome(&i.observed.by_type);
        let outcomes = by.deposited + by.withdrawn + by.rejected;
        let output_lags: Vec<OutputDay> = i
            .outputs
            .iter()
            .map(|((t, d), o)| OutputDay {
                transit: *t,
                day: *d,
                outputs: *o,
            })
            .collect();
        let answered_p99 = (answered.count > 0).then_some(answered.p99);
        let headline = Headline {
            decided_per_s_median: median(&decided_buckets),
            decided_per_s_p5: percentile(&decided_buckets, 5.0),
            answered_p99_ms: answered_p99,
            published_per_s_median: median(&buckets),
            published_per_s_p5: percentile(&buckets, 5.0),
            accept_p99_ms: answered_p99,
            publish_p99_ms: (publish.count > 0).then_some(publish.p99),
            ordinary_roll_s: median(&ordinary),
        };
        let judged = Judged {
            median_throughput: headline.published_per_s_median,
            p99_accept_ms: headline.accept_p99_ms,
            p99_publish_ms: headline.publish_p99_ms,
            max_roll_s: all_rolls.iter().map(|r| r.seconds).reduce(f64::max),
            max_output_lag_s: output_lags
                .iter()
                .filter_map(|o| o.outputs.most())
                .reduce(f64::max),
        };
        let wal_windows: Vec<(WalMark, WalMark, u64)> = i
            .wal
            .iter()
            .map(|w| {
                let seconds = w.from_ms.div_euclid(1000)..=w.to_ms.div_euclid(1000);
                (
                    w.from,
                    w.to,
                    i.decided.range(seconds).map(|(_, n)| *n).sum(),
                )
            })
            .collect();
        Figures {
            wal: wal_figures(&wal_windows),
            headline,
            judged,
            longest_stall_s: longest_stall(&i.observed.published, &windows),
            decided: i.decided.values().sum(),
            accepted: i.decided.values().sum(),
            published: i.observed.published.values().sum(),
            by_outcome: by,
            published_by_type: i.observed.by_type.clone(),
            rejection_share: (outcomes > 0).then(|| by.rejected as f64 / outcomes as f64),
            latency_ms: Latencies::new(answered, publish),
            roll_s: all_rolls,
            product_change_roll_s: change,
            full_volume_days: i.intake.iter().map(|(d, _, _)| *d).collect(),
            queue: QueueFigures {
                max_depth: i.max_queue,
                depth_per_s: i.queue_series.iter().map(|(t, d)| (*t, *d)).collect(),
            },
            max_lag: i.max_lag,
            output_lag_s: output_lags,
            published_per_s: i.observed.published.iter().map(|(t, n)| (*t, *n)).collect(),
            decided_per_s: i.decided.iter().map(|(t, n)| (*t, *n)).collect(),
            accepted_per_s: i.decided.iter().map(|(t, n)| (*t, *n)).collect(),
            decided_by: i
                .decided_by
                .iter()
                .map(|(k, s)| (k.clone(), s.iter().map(|(t, n)| (*t, *n)).collect()))
                .collect(),
            negative_publish_latencies: i.negative_publish,
            notes: i.notes.iter().cloned().chain(negative_rolls(&i)).collect(),
        }
    }

    /// The two histograms as an HDR interval log (tags `accept` and `publish`, milliseconds).
    pub fn hdr_log(&self, start: Timestamp) -> Result<Vec<u8>, String> {
        let i = self.lock();
        let mut buf = Vec::new();
        let mut serializer = V2DeflateSerializer::new();
        let start_time =
            std::time::UNIX_EPOCH + Duration::from_millis(start.as_millisecond().max(0) as u64);
        let mut w = IntervalLogWriterBuilder::new()
            .add_comment(
                "hptp-load: the answer latency (tag accept) and submit to published (publish)",
            )
            .with_start_time(start_time)
            .with_base_time(start_time)
            .with_max_value_divisor(1000.0)
            .begin_log_with(&mut buf, &mut serializer)
            .map_err(|e| e.to_string())?;
        let elapsed = Duration::from_millis((now_ms() - start.as_millisecond()).max(0) as u64);
        for (tag, h) in [("accept", &i.answered), ("publish", &i.publish)] {
            w.write_histogram(h.histogram(), Duration::ZERO, elapsed, Tag::new(tag))
                .map_err(|e| format!("{e:?}"))?;
        }
        drop(w);
        Ok(buf)
    }
}

fn by_outcome(by_type: &BTreeMap<String, u64>) -> ByOutcome {
    let n = |t: &str| by_type.get(t).copied().unwrap_or(0);
    ByOutcome {
        deposited: n("deposited"),
        withdrawn: n("withdrawn"),
        rejected: n("transaction_rejected"),
    }
}

/// The rolls whose last close the broker stamped before the driver moved the clock.
fn negative_rolls(i: &Inner) -> Vec<String> {
    let mut out = Vec::new();
    for (day, moved) in &i.clock {
        let Ok(before) = day.yesterday() else {
            continue;
        };
        for ((t, _), last) in i.observed.closes.iter().filter(|((_, d), _)| *d == before) {
            if last < moved {
                out.push(format!(
                    "the roll of transit {t} on {day}: its last close is {} ms before the clock's \
                     move (two clocks); left out",
                    moved - last
                ));
            }
        }
    }
    out
}

fn rolls(i: &Inner) -> Vec<Roll> {
    let mut out = Vec::new();
    for (day, moved) in &i.clock {
        let Some(before) = day.yesterday().ok() else {
            continue;
        };
        // the transits that closed the day before, as the observer read them
        // a close before the clock's move (two clocks) is left out: `negative_rolls` says so
        for ((t, _), last) in i.observed.closes.iter().filter(|((_, d), _)| *d == before) {
            if last >= moved {
                out.push(Roll {
                    transit: *t,
                    day: *day,
                    seconds: (last - moved) as f64 / 1000.0,
                });
            }
        }
    }
    out
}

/// `results.json`'s headline (plan 10b's ask 3; spec, "The headline"). The decided ones are the
/// sync-posting spec's: the figures its decision rule `T` uses.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Headline {
    #[serde(default)]
    pub decided_per_s_median: Option<f64>,
    #[serde(default)]
    pub decided_per_s_p5: Option<f64>,
    #[serde(default)]
    pub answered_p99_ms: Option<f64>,
    pub published_per_s_median: Option<f64>,
    pub published_per_s_p5: Option<f64>,
    /// The old name of `answered_p99_ms`, kept for one release (the UI's history).
    pub accept_p99_ms: Option<f64>,
    pub publish_p99_ms: Option<f64>,
    pub ordinary_roll_s: Option<f64>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct QueueFigures {
    pub max_depth: Option<i64>,
    pub depth_per_s: Vec<(i64, i64)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct OutputDay {
    pub transit: i32,
    pub day: Date,
    #[serde(flatten)]
    pub outputs: Outputs,
}

/// Every figure a run reports.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Figures {
    pub headline: Headline,
    pub judged: Judged,
    /// The WAL written and synced per decided command over the full-volume days' intake
    /// (`pg_stat_wal`); `None` when it was not read.
    #[serde(default)]
    pub wal: Option<WalFigures>,
    pub longest_stall_s: u64,
    /// Commands decided (answered `200`, `201` or `422`).
    #[serde(default)]
    pub decided: u64,
    /// The old name of `decided`, kept for one release.
    pub accepted: u64,
    pub published: u64,
    pub by_outcome: ByOutcome,
    pub published_by_type: BTreeMap<String, u64>,
    pub rejection_share: Option<f64>,
    pub latency_ms: Latencies,
    pub roll_s: Vec<Roll>,
    pub product_change_roll_s: Vec<Roll>,
    pub full_volume_days: Vec<Date>,
    pub queue: QueueFigures,
    pub max_lag: Lag,
    pub output_lag_s: Vec<OutputDay>,
    /// The whole run's series, `[[t, n]]`, one number a second at most (seconds with none left
    /// out).
    pub published_per_s: Vec<(i64, u64)>,
    #[serde(default)]
    pub decided_per_s: Vec<(i64, u64)>,
    /// The old name of `decided_per_s`, kept for one release.
    pub accepted_per_s: Vec<(i64, u64)>,
    /// Decided answers per second by `kind/status` (`deposit/accepted`, `withdrawal/rejected`,
    /// `open/opened` ...), `[[t, n]]` each.
    #[serde(default)]
    pub decided_by: BTreeMap<String, Vec<(i64, u64)>>,
    /// Submit-to-published latencies below 0 (the broker's clock behind the driver's), not in
    /// the histogram.
    pub negative_publish_latencies: u64,
    /// What a figure could not be (a negative output lag or roll).
    pub notes: Vec<String>,
}

/// The queue's depth and parked messages: `pgmq.metrics`' length, and the messages of a FIFO
/// group with an open TSQ entry (they stay in the queue table), counted apart.
pub async fn sample_queue(admin: &tokio_postgres::Client) -> Result<Queue, String> {
    let q = intake::db::QUEUE;
    let sql = format!(
        "SELECT (SELECT queue_length FROM pgmq.metrics($1)),
                (SELECT count(*) FROM pgmq.q_{q} m
                  WHERE m.headers->>'x-pgmq-group' IN
                        (SELECT fifo_group FROM reliable.tsq
                          WHERE queue = $1 AND resolution IS NULL))"
    );
    let r = admin
        .query_one(&sql, &[&q])
        .await
        .map_err(|e| format!("the queue: {e}"))?;
    let length: i64 = r.get(0);
    let parked: i64 = r.get(1);
    Ok(Queue {
        depth: Some(length - parked),
        parked: Some(parked),
    })
}

/// One second's sample: the observer's counts, the queue, the consumer lags and the outputs
/// that have appeared. A part that fails is left as it was (and logged).
pub async fn sample(
    measure: &Measure,
    stack: &dyn Stack,
    observer: &Observer,
    admin: &tokio_postgres::Client,
) {
    measure.observed(observer.record().observed());
    match sample_queue(admin).await {
        Ok(q) => measure.queue(now_ms(), q),
        Err(e) => tracing::warn!("sample: {e}"),
    }
    let brokers = stack.brokers();
    match tokio::task::spawn_blocking(move || crate::outputs::lags(&brokers)).await {
        Ok(Ok((lags, _))) => measure.lag(Lag {
            readstore: lags.get("readstore").copied(),
            gl: lags.get("gl").copied(),
            archiver: lags.get("archiver").copied(),
        }),
        Ok(Err(e)) => tracing::warn!("sample: the lags: {e}"),
        Err(e) => tracing::warn!("sample: the lags: {e}"),
    }
    for (t, d, o) in measure.pending_outputs() {
        let (bucket, path) = o.object(t, d);
        if stack
            .objects(bucket)
            .head(&ObjectPath::from(path.as_str()))
            .await
            .is_ok()
        {
            measure.output_seen(t, d, o, now_ms());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn day(s: &str) -> Date {
        s.parse().unwrap()
    }

    #[test]
    fn the_queue_empties_at_its_first_0_after_its_last_non_zero_sample() {
        let m = Measure::default();
        assert_eq!(m.queue_emptied_ms(), None);
        let q = |d| Queue {
            depth: Some(d),
            parked: Some(0),
        };
        m.queue(10_000, q(0));
        // never above 0: never emptied
        assert_eq!(m.queue_emptied_ms(), None);
        m.queue(11_000, q(40));
        m.queue(12_400, q(0));
        m.queue(13_000, q(3));
        // not empty yet
        assert_eq!(m.queue_emptied_ms(), None);
        m.queue(14_000, q(0));
        m.queue(15_000, q(0));
        assert_eq!(m.queue_emptied_ms(), Some(14_000));
    }

    #[test]
    fn percentiles_of_a_known_set_of_latencies() {
        let mut l = Latency::new();
        for ms in 1..=100 {
            l.record(Duration::from_millis(ms));
        }
        let p = l.p();
        assert_eq!(p.count, 100);
        // HDR's 3 significant digits
        assert!((p.p50 - 50.0).abs() < 0.1, "{p:?}");
        assert!((p.p95 - 95.0).abs() < 0.1, "{p:?}");
        assert!((p.p99 - 99.0).abs() < 0.1, "{p:?}");
        assert!((p.max - 100.0).abs() < 0.1, "{p:?}");
        assert_eq!(Latency::new().p(), P::default());
        // a negative publish latency is counted apart
        let m = Measure::default();
        m.published(-5);
        m.published(7);
        let f = m.figures();
        assert_eq!(f.latency_ms.publish.count, 1);
        assert_eq!(f.negative_publish_latencies, 1);
    }

    #[test]
    fn buckets_are_one_second_each_and_trail_300_seconds() {
        let m = Measure::new(vec![1]);
        for at in [1_000_000, 1_000_400, 1_000_999, 1_002_000] {
            m.decided(at, Duration::from_millis(3), "deposit", "accepted");
        }
        let s = m.snapshot(
            Timestamp::from_second(1_002).unwrap(),
            None,
            None,
            FindingCounts::default(),
        );
        let a = &s.throughput.accepted_per_s;
        assert_eq!(a.len(), SERIES_SECONDS as usize);
        assert_eq!(a.last(), Some(&(1_002, 1)));
        assert_eq!(a[a.len() - 2], (1_001, 0));
        assert_eq!(a[a.len() - 3], (1_000, 3));
        assert_eq!(a[0].0, 1_002 - SERIES_SECONDS + 1);
        assert_eq!(s.latency_ms.accept.count, 4);
    }

    #[test]
    fn the_headline_excludes_the_first_and_last_5_percent() {
        // a 40-second intake: 2 seconds at each end are left out
        let mut series = BTreeMap::new();
        for t in 0..40 {
            series.insert(t, 100);
        }
        series.insert(0, 1);
        series.insert(1, 1);
        series.insert(38, 1_000);
        series.insert(39, 1_000);
        let b = headline_buckets(&series, &[(0, 39)]);
        assert_eq!(b.len(), 36);
        assert!(b.iter().all(|n| *n == 100));
        // an empty second inside the window counts as 0
        series.remove(&20);
        let b: Vec<f64> = headline_buckets(&series, &[(0, 39)])
            .into_iter()
            .map(|n| n as f64)
            .collect();
        assert_eq!(b.iter().filter(|n| **n == 0.0).count(), 1);
        assert_eq!(median(&b), Some(100.0));
        assert_eq!(percentile(&b, 5.0), Some(100.0));
        assert_eq!(longest_stall(&series, &[(0, 39)]), 1);
        assert_eq!(median(&[]), None);
        assert_eq!(median(&[1.0, 2.0, 3.0, 4.0]), Some(2.5));
        assert_eq!(percentile(&[5.0, 1.0, 3.0], 5.0), Some(1.0));
    }

    #[test]
    fn the_headline_window_is_the_days_first_to_last_publication_trimmed_up() {
        // the intake window is 100..=199 (the driver's clock); publications from 120 to 149
        let mut series = BTreeMap::new();
        for t in 120..150 {
            series.insert(t, 10);
        }
        series.insert(130, 0);
        // 30 seconds: 5% is 1.5, rounded up to 2 at each end
        let b = headline_buckets(&series, &[(100, 199)]);
        assert_eq!(b.len(), 26);
        assert_eq!(b.iter().filter(|n| **n == 0).count(), 1);
        // a publication just outside the window (broker clock ahead) is found within the margin
        series.insert(201, 10);
        assert_eq!(headline_buckets(&series, &[(100, 199)]).len(), 72);
        // a day with no publication adds nothing
        assert!(headline_buckets(&series, &[(1_000, 1_100)]).is_empty());
    }

    /// Sync-posting spec, "What is measured": `pg_stat_wal`'s deltas over the intake window,
    /// divided by the commands decided in the same window; zero decided is `null`.
    #[test]
    fn the_wal_figures_divide_the_deltas_by_the_decided_in_the_window() {
        let mark = |records, bytes, syncs| WalMark {
            records,
            bytes,
            syncs,
        };
        let w = wal_figures(&[(mark(100, 1_000.0, 10), mark(1_100, 51_000.0, 210), 500)]).unwrap();
        assert_eq!(w.bytes_per_decided, Some(100.0));
        assert_eq!(w.syncs_per_decided, Some(0.4));
        assert_eq!(w.records_per_decided, Some(2.0));
        // two days pool their deltas and their commands
        let w = wal_figures(&[
            (mark(0, 0.0, 0), mark(10, 100.0, 10), 10),
            (mark(500, 5_000.0, 50), mark(530, 5_300.0, 60), 30),
        ])
        .unwrap();
        assert_eq!(w.bytes_per_decided, Some(10.0));
        // nothing decided: null, not a panic or an infinity
        let z = wal_figures(&[(mark(0, 0.0, 0), mark(9, 90.0, 3), 0)]).unwrap();
        assert_eq!(z, WalFigures::default());
        let json = serde_json::to_value(z).unwrap();
        assert!(json["bytes_per_decided"].is_null() && json["syncs_per_decided"].is_null());
        // a counter reset inside the window (a restart) is not a negative figure
        let r = wal_figures(&[(mark(9, 90.0, 3), mark(0, 0.0, 0), 5)]).unwrap();
        assert_eq!(r, WalFigures::default());
        // never read: no figure at all
        assert_eq!(wal_figures(&[]), None);
    }

    /// The window's decided count is the decided series over the intake's own seconds.
    #[test]
    fn the_measure_counts_the_decided_in_the_wal_window() {
        let m = Measure::new(vec![1]);
        for t in 100..=109i64 {
            for _ in 0..4 {
                m.decided(t * 1000, Duration::from_millis(1), "deposit", "accepted");
            }
        }
        // outside the window
        m.decided(500_000, Duration::from_millis(1), "deposit", "accepted");
        assert_eq!(m.figures().wal, None);
        let mark = |bytes| WalMark {
            records: 0,
            bytes,
            syncs: 0,
        };
        m.wal_window(100_000, 109_999, mark(0.0), mark(4_000.0));
        assert_eq!(m.figures().wal.unwrap().bytes_per_decided, Some(100.0));
    }

    #[test]
    fn the_headline_comes_from_the_full_volume_days_intake() {
        let m = Measure::new(vec![1]);
        let mut published = BTreeMap::new();
        for t in 100..=139 {
            published.insert(t, 50);
        }
        // outside the intake: not in the headline
        published.insert(500, 9_999);
        m.observed(Observed {
            published,
            ..Observed::default()
        });
        m.intake(day("2027-01-02"), 100_000, 139_999);
        let f = m.figures();
        assert_eq!(f.headline.published_per_s_median, Some(50.0));
        assert_eq!(f.headline.published_per_s_p5, Some(50.0));
        assert_eq!(f.published, 40 * 50 + 9_999);
        assert_eq!(f.published_per_s.len(), 41);
        assert_eq!(f.full_volume_days, vec![day("2027-01-02")]);
    }

    /// Sync-posting spec, "Measures": the headline decided/s over the decided series and the
    /// full-volume day's intake, trimmed by 5% at each end; decided/s by kind and status; the
    /// answer latency; the old names kept as aliases.
    #[test]
    fn the_decided_headline_excludes_the_first_and_last_5_percent() {
        let m = Measure::new(vec![1]);
        // a 40-second intake from 100 s: 2 seconds at each end are left out. The middle is half 4
        // and half 6 a second, so the median (5) moves if either end is kept: the low end's 1s
        // pull it to 4, the high end's 10s to 6
        for t in 100..=139i64 {
            let n = match t {
                100 | 101 => 1,
                138 | 139 => 10,
                102..=119 => 4,
                _ => 6,
            };
            for i in 0..n {
                let (kind, status) = if i % 2 == 0 {
                    ("deposit", "accepted")
                } else {
                    ("withdrawal", "rejected")
                };
                m.decided(t * 1000 + i, Duration::from_millis(5), kind, status);
            }
        }
        // outside the intake: not in the headline
        m.decided(500_000, Duration::from_millis(5), "open", "opened");
        m.intake(day("2027-01-02"), 100_000, 139_999);
        let f = m.figures();
        assert_eq!(f.headline.decided_per_s_median, Some(5.0));
        // untrimmed at the low end, the p5 would be 1
        assert_eq!(f.headline.decided_per_s_p5, Some(4.0));
        // 2 seconds of 1, 2 of 10, 18 of 4, 18 of 6, and the one outside
        let total = 2 + 2 * 10 + 18 * 4 + 18 * 6 + 1;
        assert_eq!(f.decided, total);
        assert_eq!(f.accepted, f.decided, "the old name, an alias");
        assert_eq!(f.decided_per_s.len(), 41);
        assert_eq!(f.accepted_per_s, f.decided_per_s);
        assert_eq!(f.decided_by["open/opened"], vec![(500, 1)]);
        assert_eq!(f.decided_by["deposit/accepted"][0], (100, 1));
        assert_eq!(f.decided_by["withdrawal/rejected"][0], (102, 2));
        assert_eq!(f.latency_ms.answered.count, total);
        assert_eq!(f.latency_ms.accept, f.latency_ms.answered);
        assert_eq!(f.headline.answered_p99_ms, f.headline.accept_p99_ms);
        assert!(f.headline.answered_p99_ms.is_some());
        let json = serde_json::to_value(&f).unwrap();
        for key in [
            "decided",
            "accepted",
            "decided_per_s",
            "accepted_per_s",
            "decided_by",
        ] {
            assert!(json.get(key).is_some(), "{key}");
        }
        assert!(json["latency_ms"].get("answered").is_some());
        assert!(json["latency_ms"].get("accept").is_some());
        // the live series, under both names
        let s = m.snapshot(
            Timestamp::from_second(139).unwrap(),
            None,
            None,
            FindingCounts::default(),
        );
        assert_eq!(s.throughput.decided_per_s.last(), Some(&(139, 10)));
        assert_eq!(s.throughput.accepted_per_s, s.throughput.decided_per_s);
    }

    #[test]
    fn rolls_count_from_the_clock_to_the_last_close_of_the_day_before() {
        // the transits are the observer's: a measure with none set still rolls
        let m = Measure::default();
        let (d1, d2, d3) = (day("2027-01-01"), day("2027-01-02"), day("2027-01-03"));
        m.clock_moved(d1, 0, false);
        m.clock_moved(d2, 10_000, false);
        m.clock_moved(d3, 20_000, true);
        let mut closes = BTreeMap::new();
        closes.insert((1, d1), 12_500);
        closes.insert((2, d1), 11_000);
        closes.insert((1, d2), 26_000);
        m.observed(Observed {
            closes,
            ..Observed::default()
        });
        let rolls = m.rolls();
        assert_eq!(
            rolls,
            vec![
                Roll {
                    transit: 1,
                    day: d2,
                    seconds: 2.5
                },
                Roll {
                    transit: 2,
                    day: d2,
                    seconds: 1.0
                },
                Roll {
                    transit: 1,
                    day: d3,
                    seconds: 6.0
                },
            ]
        );
        let f = m.figures();
        // the product change's roll is apart from the ordinary ones
        assert_eq!(f.headline.ordinary_roll_s, Some(1.75));
        assert_eq!(f.product_change_roll_s.len(), 1);
        assert_eq!(f.judged.max_roll_s, Some(6.0));
    }

    #[test]
    fn output_lag_counts_from_the_days_close() {
        let m = Measure::new(vec![1]);
        let d = day("2027-01-01");
        assert!(m.pending_outputs().is_empty());
        m.barrier(d, 1_000);
        assert_eq!(m.pending_outputs().len(), 4);
        m.output_seen(1, d, Output::Gl, 3_000);
        m.output_seen(1, d, Output::ChecksGl, 4_000);
        m.output_seen(1, d, Output::ChecksReadstore, 5_500);
        let s = m.snapshot(Timestamp::UNIX_EPOCH, None, None, FindingCounts::default());
        assert_eq!(s.output_lag_s.gl, Some(2.0));
        assert_eq!(s.output_lag_s.recon_checks, Some(4.5));
        assert_eq!(s.output_lag_s.recon_report, None);
        assert_eq!(m.pending_outputs(), vec![(1, d, Output::ReconReport)]);
        assert_eq!(m.figures().judged.max_output_lag_s, Some(4.5));
    }

    #[test]
    fn a_threshold_set_fails_a_criterion_an_unset_one_reports_only() {
        let figures = Judged {
            median_throughput: Some(900.0),
            p99_accept_ms: Some(40.0),
            p99_publish_ms: Some(80.0),
            max_roll_s: Some(3.0),
            max_output_lag_s: None,
        };
        let (c, rows) = judge(&Thresholds::default(), &figures);
        assert_eq!(c, Criterion::NotSet);
        assert!(rows.iter().all(|r| r.passed.is_none()));
        assert_eq!(rows[0].value, Some(900.0));

        let held = Thresholds {
            min_median_throughput: Some(500.0),
            max_p99_accept_ms: Some(50.0),
            ..Thresholds::default()
        };
        let (c, rows) = judge(&held, &figures);
        assert_eq!(c, Criterion::Passed);
        assert_eq!(rows[0].passed, Some(true));
        assert_eq!(rows[2].passed, None);

        let broken = Thresholds {
            max_p99_publish_ms: Some(50.0),
            ..held
        };
        assert_eq!(judge(&broken, &figures).0, Criterion::Failed);
        // a threshold on a figure never measured fails
        let unmeasured = Thresholds {
            max_output_lag_s: Some(10.0),
            ..Thresholds::default()
        };
        let (c, rows) = judge(&unmeasured, &figures);
        assert_eq!(c, Criterion::Failed);
        assert_eq!(rows[4].passed, Some(false));
    }

    #[test]
    fn the_hdr_log_holds_both_histograms() {
        let m = Measure::new(vec![1]);
        m.decided(now_ms(), Duration::from_millis(7), "deposit", "accepted");
        m.published(12);
        let log = String::from_utf8(m.hdr_log(Timestamp::now()).unwrap()).unwrap();
        assert!(log.contains("Tag=accept"), "{log}");
        assert!(log.contains("Tag=publish"), "{log}");
    }
}
