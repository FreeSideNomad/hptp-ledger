//! The report's Prometheus sections: each role's stages over the window, the workers' split
//! (Q1), the api's (Q2), the event legs and the drain (Q3), the read store over the run, and
//! the series count. Each reads the window's `increase` of a histogram family
//! ([`super::super::prom::histograms`]); an empty answer is a section with no series.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use stages::{
    API_STAGE, ARCHIVER_STAGE, EVENT_STAGE, GL_STAGE, READSTORE_DOCUMENT_BYTES, READSTORE_STAGE,
    SWEEP_STAGE, WORKER_STAGE,
};

use super::super::prom::{self, Histogram, Histograms, Prom, Quantile};

/// The worker's outer stages: per worker, they cover its wall time.
pub const OUTER: [&str; 7] = [
    "read",
    "handle",
    "ack",
    "tsq_unread",
    "read_empty",
    "idle",
    "reconnect",
];

/// The posting transaction's steps (per container, no `worker` label).
pub const INNER: [&str; 10] = [
    "begin",
    "lock_command",
    "outcome_lookup",
    "lock_account",
    "clock",
    "history",
    "decide",
    "roll",
    "write",
    "commit",
];

/// The five event legs, in the spec's order; the first four add up to the last.
pub const LEGS: [&str; 5] = [
    "queue_wait",
    "ledger_to_kafka",
    "kafka_to_consumer",
    "receive_to_durable",
    "accept_to_applied",
];

/// The stream consumers and their stage families. Reconciliation reads no stream and has no
/// stages: [`consumers`] reports its gauges ([`RECON_GAUGES`]) and its pass time.
pub const CONSUMERS: [(&str, &str); 3] = [
    ("gl", GL_STAGE),
    ("readstore", READSTORE_STAGE),
    ("archiver", ARCHIVER_STAGE),
];

/// The step of the report's series over time, in seconds.
pub const STEP_S: i64 = 10;

/// An interval Prometheus is asked about: `secs` seconds up to `at_s`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    pub at_s: i64,
    pub secs: i64,
}

impl Span {
    /// `from_ms` to `to_ms`, in whole seconds (at least one).
    pub fn of(from_ms: i64, to_ms: i64) -> Span {
        let at_s = (to_ms + 999).div_euclid(1000);
        Span {
            at_s,
            secs: (at_s - from_ms.div_euclid(1000)).max(1),
        }
    }

    pub fn from_s(&self) -> i64 {
        self.at_s - self.secs
    }
}

/// One stage over an interval.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StageRow {
    pub stage: String,
    pub count: f64,
    pub sum_s: f64,
    pub mean_s: Option<f64>,
    pub p50_s: Option<Quantile>,
    pub p99_s: Option<Quantile>,
    /// The stage's time over the role's whole: a worker's wall time, the api's `request`, the
    /// handle time for the inner stages, the interval for a consumer (which may run stages
    /// concurrently, so its shares may add up past 1).
    pub share: Option<f64>,
}

/// The row of `stage` from `h`, its share over `whole` seconds.
pub fn row(stage: &str, h: &Histogram, whole: Option<f64>) -> StageRow {
    StageRow {
        stage: stage.into(),
        count: h.count,
        sum_s: h.sum,
        mean_s: h.mean(),
        p50_s: h.quantile(0.5),
        p99_s: h.quantile(0.99),
        share: whole.filter(|w| *w > 0.0).map(|w| h.sum / w),
    }
}

/// `b` added into `a`: counts, sums and buckets of the same bound.
pub fn merge(a: &mut Histogram, b: &Histogram) {
    a.count += b.count;
    a.sum += b.sum;
    for (le, n) in &b.buckets {
        match a.buckets.iter_mut().find(|(l, _)| l == le) {
            Some(x) => x.1 += n,
            None => a.buckets.push((*le, *n)),
        }
    }
}

/// The position of `stage` in the closed list (unknown ones last).
fn order(stage: &str) -> usize {
    stages::STAGES
        .iter()
        .position(|s| *s == stage)
        .unwrap_or(usize::MAX)
}

/// Rows of `hs` keyed `[.., stage]`, in the closed list's order.
fn rows_of<'a>(
    hs: impl Iterator<Item = (&'a str, &'a Histogram)>,
    whole: impl Fn(&str) -> Option<f64>,
) -> Vec<StageRow> {
    let mut rows: Vec<StageRow> = hs.map(|(s, h)| row(s, h, whole(s))).collect();
    rows.sort_by_key(|r| order(&r.stage));
    rows
}

/// The stages of one histogram family over `span`, summed over every instance.
pub async fn role(prom: &dyn Prom, family: &str, span: Span) -> Result<Vec<StageRow>, String> {
    let hs = prom::histograms(prom, family, "", &["stage"], span.at_s, span.secs).await?;
    let secs = span.secs as f64;
    Ok(rows_of(hs.iter().map(|(k, h)| (k[0].as_str(), h)), |_| {
        Some(secs)
    }))
}

/// Each container hostname and every address it had over the run.
pub type Hosts = BTreeMap<String, std::collections::BTreeSet<String>>;

/// `address:port` to the container's hostname: the one that had that address.
pub fn host_of(instance: &str, hosts: &Hosts) -> Option<String> {
    let addr = instance.rsplit_once(':').map_or(instance, |(a, _)| a);
    hosts
        .iter()
        .find(|(_, a)| a.contains(addr))
        .map(|(h, _)| h.clone())
}

/// The depth sampled at second `s`, or the last one before it within [`STEP_S`].
pub fn depth_at(depth_per_s: &BTreeMap<i64, i64>, s: i64) -> Option<i64> {
    depth_per_s
        .range(s - STEP_S..=s)
        .next_back()
        .map(|(_, d)| *d)
}

/// One worker's wall time over the window.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkerSplit {
    pub worker: String,
    pub wall_s: f64,
    /// The outer stages, each a share of `wall_s`.
    pub stages: Vec<StageRow>,
    /// `accepted_at` to `handle()`: not part of the wall time.
    pub queue_wait: Option<StageRow>,
    /// 1 − the outer stages' time over the wall time (the spec's check: at most 2%).
    pub unaccounted: f64,
}

/// One step of a container's series over time.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DepthStep {
    /// The step's end, a Unix second: it covers the [`STEP_S`] seconds before.
    pub t: i64,
    /// The command queue's depth then (the harness's samples).
    pub depth: Option<i64>,
    /// Outer stages: share of the workers' time in the step, and mean.
    pub outer: Vec<StepStage>,
    /// Inner stages: mean.
    pub inner: Vec<StepStage>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StepStage {
    pub stage: String,
    pub share: Option<f64>,
    pub mean_s: Option<f64>,
}

/// One worker container (Q1's table).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkerContainer {
    pub instance: String,
    pub host: Option<String>,
    pub workers: Vec<WorkerSplit>,
    /// The inner stages, each a share of the container's `handle` time.
    pub inner: Vec<StageRow>,
    pub handle_s: f64,
    pub handle_count: f64,
    /// The inner stages' time over `handle`'s (the spec's check: at least 90%).
    pub inner_coverage: Option<f64>,
    /// `handle` less the inner stages: the JSON decode and the rest, as a share.
    pub decode_remainder: Option<f64>,
    pub over_depth: Vec<DepthStep>,
}

/// The workers over `span`: each worker's split, each container's inner stages, and both
/// against the queue's depth in [`STEP_S`] steps.
pub async fn workers(
    prom: &dyn Prom,
    span: Span,
    depth_per_s: &BTreeMap<i64, i64>,
    hosts: &Hosts,
) -> Result<Vec<WorkerContainer>, String> {
    let hs = prom::histograms(
        prom,
        WORKER_STAGE,
        "",
        &["instance", "worker", "stage"],
        span.at_s,
        span.secs,
    )
    .await?;
    let mut by: BTreeMap<String, (BTreeMap<String, Histograms>, Histograms)> = BTreeMap::new();
    for (k, h) in hs {
        let (instance, worker, stage) = (k[0].clone(), k[1].clone(), k[2].clone());
        let c = by.entry(instance).or_default();
        if worker.is_empty() {
            c.1.insert(vec![stage], h);
        } else {
            c.0.entry(worker).or_default().insert(vec![stage], h);
        }
    }
    let steps = over_depth(prom, span, depth_per_s).await?;
    let wall = span.secs as f64;
    let mut out = vec![];
    for (instance, (workers, inner)) in by {
        let mut handle = Histogram::default();
        let mut splits = vec![];
        let mut ws: Vec<(String, Histograms)> = workers.into_iter().collect();
        ws.sort_by_key(|(w, _)| (w.parse::<u64>().unwrap_or(u64::MAX), w.clone()));
        for (worker, stages) in &ws {
            if let Some(h) = stages.get(&vec!["handle".to_string()]) {
                merge(&mut handle, h);
            }
            let outer: Vec<StageRow> = rows_of(
                stages
                    .iter()
                    .filter(|(k, _)| OUTER.contains(&k[0].as_str()))
                    .map(|(k, h)| (k[0].as_str(), h)),
                |_| Some(wall),
            );
            let covered: f64 = outer.iter().map(|r| r.sum_s).sum();
            splits.push(WorkerSplit {
                worker: worker.clone(),
                wall_s: wall,
                unaccounted: 1.0 - covered / wall,
                stages: outer,
                queue_wait: stages
                    .get(&vec!["queue_wait".to_string()])
                    .map(|h| row("queue_wait", h, None)),
            });
        }
        let inner_rows = rows_of(
            inner
                .iter()
                .filter(|(k, _)| INNER.contains(&k[0].as_str()))
                .map(|(k, h)| (k[0].as_str(), h)),
            |_| Some(handle.sum),
        );
        let inner_s: f64 = inner_rows.iter().map(|r| r.sum_s).sum();
        let coverage = (handle.sum > 0.0).then(|| inner_s / handle.sum);
        out.push(WorkerContainer {
            host: host_of(&instance, hosts),
            over_depth: steps.get(&instance).cloned().unwrap_or_default(),
            instance,
            workers: splits,
            inner: inner_rows,
            handle_s: handle.sum,
            handle_count: handle.count,
            inner_coverage: coverage,
            decode_remainder: coverage.map(|c| 1.0 - c),
        });
    }
    // the step shares need each container's workers
    for c in &mut out {
        let n = c.workers.len().max(1) as f64;
        for s in &mut c.over_depth {
            for o in &mut s.outer {
                o.share = o.share.map(|sum| sum / (STEP_S as f64 * n));
            }
        }
    }
    Ok(out)
}

/// Each container's steps over `span` (outer shares still as sums: [`workers`] divides them).
async fn over_depth(
    prom: &dyn Prom,
    span: Span,
    depth_per_s: &BTreeMap<i64, i64>,
) -> Result<BTreeMap<String, Vec<DepthStep>>, String> {
    let range = (span.from_s() + STEP_S, span.at_s, STEP_S);
    if range.0 > range.1 {
        return Ok(BTreeMap::new());
    }
    let q = |suffix: &str, selector: &str| {
        prom::increase(
            WORKER_STAGE,
            suffix,
            selector,
            &["instance", "stage"],
            STEP_S,
        )
    };
    let by = ["instance", "stage"];
    let outer_sum = prom::ranges(prom, &q("_sum", "{worker!=\"\"}"), &by, range).await?;
    let outer_count = prom::ranges(prom, &q("_count", "{worker!=\"\"}"), &by, range).await?;
    let inner_sum = prom::ranges(prom, &q("_sum", "{worker=\"\"}"), &by, range).await?;
    let inner_count = prom::ranges(prom, &q("_count", "{worker=\"\"}"), &by, range).await?;
    let mut steps: BTreeMap<String, BTreeMap<i64, DepthStep>> = BTreeMap::new();
    let mut add = |sums: &BTreeMap<Vec<String>, BTreeMap<i64, f64>>,
                   counts: &BTreeMap<Vec<String>, BTreeMap<i64, f64>>,
                   outer: bool| {
        for (k, points) in sums {
            let (instance, stage) = (&k[0], &k[1]);
            if outer && !OUTER.contains(&stage.as_str()) {
                continue;
            }
            for (t, sum) in points {
                let count = counts.get(k).and_then(|c| c.get(t)).copied().unwrap_or(0.0);
                let step = steps
                    .entry(instance.clone())
                    .or_default()
                    .entry(*t)
                    .or_insert_with(|| DepthStep {
                        t: *t,
                        depth: depth_at(depth_per_s, *t),
                        outer: vec![],
                        inner: vec![],
                    });
                let s = StepStage {
                    stage: stage.clone(),
                    share: outer.then_some(*sum),
                    mean_s: (count > 0.0).then(|| sum / count),
                };
                if outer {
                    step.outer.push(s);
                } else {
                    step.inner.push(s);
                }
            }
        }
    };
    add(&outer_sum, &outer_count, true);
    add(&inner_sum, &inner_count, false);
    Ok(steps
        .into_iter()
        .map(|(i, by_t)| {
            let mut v: Vec<DepthStep> = by_t.into_values().collect();
            for s in &mut v {
                s.outer.sort_by_key(|x| order(&x.stage));
                s.inner.sort_by_key(|x| order(&x.stage));
            }
            (i, v)
        })
        .collect())
}

/// One api replica.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ApiReplica {
    pub instance: String,
    pub host: Option<String>,
    /// Its stages; each share is of its `request` time.
    pub stages: Vec<StageRow>,
    /// Its requests (`hptp_intake_requests_total`, every status).
    pub requests: f64,
}

/// The api's stages over the window, per replica and over all.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ApiStages {
    pub replicas: Vec<ApiReplica>,
    /// Every replica's together; each share is of `request`.
    pub all: Vec<StageRow>,
    /// `prepare` count + `execute` count + 2 per `send`, over the submissions (`send` count:
    /// a rejected or duplicate request submits nothing).
    pub round_trips_per_command: Option<f64>,
}

/// The api's stages and each replica's requests over `span`.
pub async fn api(prom: &dyn Prom, span: Span, hosts: &Hosts) -> Result<ApiStages, String> {
    let hs = prom::histograms(
        prom,
        API_STAGE,
        "",
        &["instance", "stage"],
        span.at_s,
        span.secs,
    )
    .await?;
    let requests = prom::values(
        prom,
        &format!(
            "sum by (instance) (increase({}[{}s]))",
            service::metrics::INTAKE_REQUESTS,
            span.secs
        ),
        &["instance"],
        span.at_s,
    )
    .await?;
    let mut by: BTreeMap<String, Histograms> = BTreeMap::new();
    for k in requests.keys() {
        by.entry(k[0].clone()).or_default();
    }
    let mut all: BTreeMap<String, Histogram> = BTreeMap::new();
    for (k, h) in &hs {
        by.entry(k[0].clone())
            .or_default()
            .insert(vec![k[1].clone()], h.clone());
        merge(all.entry(k[1].clone()).or_default(), h);
    }
    let request_of = |hs: &Histograms| hs.get(&vec!["request".to_string()]).map(|h| h.sum);
    let replicas = by
        .iter()
        .map(|(instance, stages)| {
            let whole = request_of(stages);
            ApiReplica {
                instance: instance.clone(),
                host: host_of(instance, hosts),
                stages: rows_of(stages.iter().map(|(k, h)| (k[0].as_str(), h)), |_| whole),
                requests: requests
                    .get(&vec![instance.clone()])
                    .copied()
                    .unwrap_or(0.0),
            }
        })
        .collect();
    let count = |s: &str| all.get(s).map_or(0.0, |h| h.count);
    let request = all.get("request").map(|h| h.sum);
    let round_trips = (count("send") > 0.0)
        .then(|| (count("prepare") + count("execute") + 2.0 * count("send")) / count("send"));
    Ok(ApiStages {
        replicas,
        all: rows_of(all.iter().map(|(s, h)| (s.as_str(), h)), |_| request),
        round_trips_per_command: round_trips,
    })
}

/// One consumer's event legs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ConsumerLegs {
    pub consumer: String,
    pub legs: Vec<StageRow>,
    /// The four legs' means added up.
    pub sum_of_means_s: Option<f64>,
    pub accept_to_applied_mean_s: Option<f64>,
    /// |sum − `accept_to_applied`| over `accept_to_applied` (the spec's check: within 1%, plus
    /// the scrape interval over the window: `report::window_limit`).
    pub gap: Option<f64>,
}

/// The four legs' means against `accept_to_applied`'s: `(sum, total, gap)`.
pub fn legs_gap(means: [Option<f64>; 4], total: Option<f64>) -> (Option<f64>, Option<f64>) {
    let parts: Option<Vec<f64>> = means.into_iter().collect();
    let sum = parts.map(|p| p.iter().sum::<f64>());
    let gap = match (sum, total) {
        (Some(s), Some(t)) if t > 0.0 => Some((s - t).abs() / t),
        _ => None,
    };
    (sum, gap)
}

/// The event legs per consumer (Prometheus's `job`) over `span`.
pub async fn legs(prom: &dyn Prom, span: Span) -> Result<Vec<ConsumerLegs>, String> {
    let hs = prom::histograms(
        prom,
        EVENT_STAGE,
        "",
        &["job", "stage"],
        span.at_s,
        span.secs,
    )
    .await?;
    let mut by: BTreeMap<String, BTreeMap<String, Histogram>> = BTreeMap::new();
    for (k, h) in hs {
        by.entry(k[0].clone()).or_default().insert(k[1].clone(), h);
    }
    Ok(by
        .into_iter()
        .map(|(consumer, legs)| {
            let mean = |s: &str| legs.get(s).and_then(Histogram::mean);
            let total = mean("accept_to_applied");
            let (sum, gap) = legs_gap(
                [
                    mean("queue_wait"),
                    mean("ledger_to_kafka"),
                    mean("kafka_to_consumer"),
                    mean("receive_to_durable"),
                ],
                total,
            );
            ConsumerLegs {
                consumer,
                legs: rows_of(
                    LEGS.iter().filter_map(|l| legs.get(*l).map(|h| (*l, h))),
                    |_| None,
                ),
                sum_of_means_s: sum,
                accept_to_applied_mean_s: total,
                gap,
            }
        })
        .collect())
}

/// `ledger_to_kafka` split into the ledger's part and Debezium's with the produce.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Split {
    /// Every consumer's `ledger_to_kafka` mean.
    pub ledger_to_kafka_mean_s: f64,
    /// The mean `handle` time after `handled_at`: the inner stages through `commit`, per
    /// handle.
    pub ledger_part_s: f64,
    /// The rest: Debezium and the produce.
    pub debezium_and_produce_s: f64,
    /// Debezium's `MilliSecondsBehindSource` over the window, beside it as a check.
    pub debezium_behind_ms_mean: Option<f64>,
    pub debezium_behind_ms_max: Option<f64>,
    /// Always true: the two populations differ (commands against events).
    pub estimate: bool,
}

/// The split of `legs`' `ledger_to_kafka` with `workers`' inner stages, over `span`.
pub async fn split(
    prom: &dyn Prom,
    span: Span,
    legs: &[ConsumerLegs],
    workers: &[WorkerContainer],
) -> Result<Option<Split>, String> {
    let (n, sum) = legs
        .iter()
        .flat_map(|c| c.legs.iter().filter(|r| r.stage == "ledger_to_kafka"))
        .fold((0.0, 0.0), |(n, s), r| (n + r.count, s + r.sum_s));
    let handles: f64 = workers.iter().map(|w| w.handle_count).sum();
    let inner: f64 = workers
        .iter()
        .flat_map(|w| w.inner.iter().map(|r| r.sum_s))
        .sum();
    if n <= 0.0 || handles <= 0.0 {
        return Ok(None);
    }
    let behind = |f: &str| {
        format!(
            "max({f}_over_time(debezium_metrics_MilliSecondsBehindSource[{}s]))",
            span.secs
        )
    };
    let one = |m: BTreeMap<Vec<String>, f64>| m.into_values().next();
    let mean = one(prom::values(prom, &behind("avg"), &[], span.at_s).await?);
    let max = one(prom::values(prom, &behind("max"), &[], span.at_s).await?);
    let l2k = sum / n;
    let ledger = inner / handles;
    Ok(Some(Split {
        ledger_to_kafka_mean_s: l2k,
        ledger_part_s: ledger,
        debezium_and_produce_s: l2k - ledger,
        debezium_behind_ms_mean: mean,
        debezium_behind_ms_max: max,
        estimate: true,
    }))
}

/// A consumer's own stages over an interval, with its gauges.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ConsumerStages {
    pub consumer: String,
    pub stages: Vec<StageRow>,
    /// Recon's: each of [`RECON_GAUGES`] at its most over the interval (the most of its
    /// series), and [`RECON_PASS_SECONDS`], the mean pass time over the interval.
    pub gauges: BTreeMap<String, f64>,
    /// The read store's MongoDB round trips per event handled
    /// (`hptp_readstore_mongo_calls_total` over `hptp_readstore_events_total`), and its mean
    /// document size in bytes.
    pub mongo_calls_per_event: Option<f64>,
    pub document_bytes_mean: Option<f64>,
}

/// Recon's gauges: the (transit, day)s due without an object, per object, and the accounts
/// holding a day, per cause.
pub const RECON_GAUGES: [&str; 2] = ["hptp_recon_days_pending", "hptp_recon_held_accounts"];

/// Recon's pass time, a histogram: its mean over the interval is reported with the gauges.
pub const RECON_PASS_SECONDS: &str = "hptp_recon_pass_seconds";

/// Each consumer's own stages over `span`; the sweep's too (as `sweep`).
pub async fn consumers(prom: &dyn Prom, span: Span) -> Result<Vec<ConsumerStages>, String> {
    let mut out = vec![];
    let roles = CONSUMERS
        .iter()
        .map(|(c, family)| (*c, Some(*family)))
        .chain([("recon", None), ("sweep", Some(SWEEP_STAGE))]);
    for (c, family) in roles {
        let stages = match family {
            Some(family) => role(prom, family, span).await?,
            None => vec![],
        };
        let mut gauges = BTreeMap::new();
        let (mut calls, mut bytes) = (None, None);
        if c == "recon" {
            let one = |q: String| async move {
                Ok::<_, String>(
                    prom::values(prom, &q, &[], span.at_s)
                        .await?
                        .into_values()
                        .next(),
                )
            };
            for g in RECON_GAUGES {
                let q = format!("max(max_over_time({g}[{}s]))", span.secs);
                if let Some(v) = one(q).await? {
                    gauges.insert(g.to_string(), v);
                }
            }
            let sum = one(format!(
                "sum(increase({RECON_PASS_SECONDS}_sum[{}s]))",
                span.secs
            ))
            .await?;
            let count = one(format!(
                "sum(increase({RECON_PASS_SECONDS}_count[{}s]))",
                span.secs
            ))
            .await?;
            if let (Some(sum), Some(count)) = (sum, count.filter(|n| *n > 0.0)) {
                gauges.insert(RECON_PASS_SECONDS.to_string(), sum / count);
            }
        }
        if c == "readstore" {
            let total = |name: &str| {
                let q = format!("sum(increase({name}[{}s]))", span.secs);
                async move {
                    Ok::<_, String>(
                        prom::values(prom, &q, &[], span.at_s)
                            .await?
                            .into_values()
                            .next(),
                    )
                }
            };
            let n = total("hptp_readstore_mongo_calls_total").await?;
            let events = total("hptp_readstore_events_total").await?.unwrap_or(0.0);
            calls = n.filter(|_| events > 0.0).map(|n| n / events);
            let doc = prom::histograms(
                prom,
                READSTORE_DOCUMENT_BYTES,
                "",
                &[],
                span.at_s,
                span.secs,
            )
            .await?;
            bytes = doc.values().next().and_then(Histogram::mean);
        }
        if stages.is_empty() && gauges.is_empty() {
            continue;
        }
        out.push(ConsumerStages {
            consumer: c.to_string(),
            stages,
            gauges,
            mongo_calls_per_event: calls,
            document_bytes_mean: bytes,
        });
    }
    Ok(out)
}

/// The read store in one step of the run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReadstoreStep {
    /// The step's end (Unix second).
    pub t: i64,
    /// The messages handled (`hptp_readstore_events_total`).
    pub events: f64,
    /// The cost per event: the time of [`READSTORE_BUSY`] over the events.
    pub cost_per_event_s: Option<f64>,
    pub mongo_calls_per_event: Option<f64>,
    pub document_bytes_mean: Option<f64>,
}

/// The batched read store's stages that handle a batch: all of its loop but `wait` and
/// `gather`, which receive one.
pub const READSTORE_BUSY: [&str; 5] = ["load", "apply", "write", "repair", "store_offset"];

/// The read store from `from_s` to `to_s` in [`STEP_S`] steps: its cost per event against
/// its mean document size; steps without events are left out.
pub async fn readstore_over_run(
    prom: &dyn Prom,
    from_s: i64,
    to_s: i64,
) -> Result<Vec<ReadstoreStep>, String> {
    let range = (from_s + STEP_S, to_s.max(from_s + STEP_S), STEP_S);
    let one = |q: String| async move {
        Ok::<_, String>(
            prom::ranges(prom, &q, &[], range)
                .await?
                .into_values()
                .next()
                .unwrap_or_default(),
        )
    };
    let inc = |name: &str, suffix: &str, selector: &str| {
        format!("sum(increase({name}{suffix}{selector}[{STEP_S}s]))")
    };
    let sel = format!("{{stage=~\"{}\"}}", READSTORE_BUSY.join("|"));
    let busy_sum = one(inc(READSTORE_STAGE, "_sum", &sel)).await?;
    let events = one(inc("hptp_readstore_events_total", "", "")).await?;
    let calls = one(inc("hptp_readstore_mongo_calls_total", "", "")).await?;
    let bytes_sum = one(inc(READSTORE_DOCUMENT_BYTES, "_sum", "")).await?;
    let bytes_count = one(inc(READSTORE_DOCUMENT_BYTES, "_count", "")).await?;
    Ok(events
        .iter()
        .filter(|(_, n)| **n > 0.0)
        .map(|(t, n)| {
            let per = |m: &BTreeMap<i64, f64>| m.get(t).map(|x| x / n);
            let bytes = match (bytes_sum.get(t), bytes_count.get(t)) {
                (Some(s), Some(c)) if *c > 0.0 => Some(s / c),
                _ => None,
            };
            ReadstoreStep {
                t: *t,
                events: *n,
                cost_per_event_s: per(&busy_sum),
                mongo_calls_per_event: per(&calls),
                document_bytes_mean: bytes,
            }
        })
        .collect())
}

/// A consumer's consume rate over the drain.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ConsumeRate {
    pub consumer: String,
    pub events: f64,
    pub seconds: f64,
    pub per_s: f64,
}

/// Each stream consumer's events consumed over `span` (`hptp_<consumer>_events_total`, by job).
/// Reconciliation consumes no stream.
pub async fn consume_rates(prom: &dyn Prom, span: Span) -> Result<Vec<ConsumeRate>, String> {
    let q = format!(
        "sum by (job) (increase({{__name__=~\"hptp_(gl|readstore|archiver)_events_total\"}}[{}s]))",
        span.secs
    );
    let secs = span.secs as f64;
    Ok(prom::values(prom, &q, &["job"], span.at_s)
        .await?
        .into_iter()
        .map(|(k, events)| ConsumeRate {
            consumer: k[0].clone(),
            events,
            seconds: secs,
            per_s: events / secs,
        })
        .collect())
}

/// Prometheus's series at the window's end: the stack's own (`hptp_*`) and all.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct SeriesCount {
    pub hptp: Option<f64>,
    pub all: Option<f64>,
}

pub async fn series(prom: &dyn Prom, at_s: i64) -> Result<SeriesCount, String> {
    let one = |q: &'static str| async move {
        Ok::<_, String>(prom::values(prom, q, &[], at_s).await?.into_values().next())
    };
    Ok(SeriesCount {
        hptp: one("count({__name__=~\"hptp_.+\"})").await?,
        all: one("count({__name__=~\".+\"})").await?,
    })
}

/// Over `span`: the commands the workers handled (`handle` counts), the sweep's rolls
/// (`roll`) and its passes (`catch_up`).
pub async fn run_counts(
    prom: &dyn Prom,
    span: Span,
) -> Result<(Option<f64>, Option<f64>, Option<f64>), String> {
    let count = |family: &'static str, stage: &'static str| async move {
        let q = format!(
            "sum(increase({family}_count{{stage=\"{stage}\"}}[{}s]))",
            span.secs
        );
        Ok::<_, String>(
            prom::values(prom, &q, &[], span.at_s)
                .await?
                .into_values()
                .next(),
        )
    };
    Ok((
        count(WORKER_STAGE, "handle").await?,
        count(SWEEP_STAGE, "roll").await?,
        count(SWEEP_STAGE, "catch_up").await?,
    ))
}
