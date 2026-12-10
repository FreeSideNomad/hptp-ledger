//! The run's samplers (profiling spec, "Database waits" and "Container CPU and memory"):
//! `pg_stat_activity` at `wait_sample_hz` during the profiled window, counted by
//! (`application_name`, `state`, `wait_event_type`, `wait_event`), with its last 30 s for the
//! live `Snapshot.db_waits`; and `docker stats` every 5 s.
//!
//! Each sampler keeps plain data ([`WaitSampler::totals`], [`StatsSampler::summary`]) that the
//! profile report reads at the run's end. Outside the window neither samples, and the waits'
//! last 30 s are empty.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::measure::now_ms;

/// The live view's span: the last 30 s of samples.
pub const RING_MS: i64 = 30_000;
/// `docker stats` is taken this often.
pub const STATS_EVERY: Duration = Duration::from_secs(5);
/// A `pg_stat_activity` sample (its connect included) is given up after this long: a
/// half-open connection must not hang the sampler (final review B, I2).
pub const WAIT_SAMPLE_TIMEOUT: Duration = Duration::from_secs(2);
/// A `docker stats` call is given up (its process killed) after this long: a stalled Docker
/// must not hang the sampler.
pub const STATS_TIMEOUT: Duration = Duration::from_secs(15);

/// The ledger database's backends but the sampler's own (`pid <> pg_backend_pid()`): client
/// backends only (not Debezium's walsender, nor PostgreSQL's own processes).
pub const ACTIVITY_SQL: &str = "SELECT coalesce(application_name, ''), state, wait_event_type, \
     wait_event FROM pg_stat_activity WHERE pid <> pg_backend_pid() \
     AND datname = current_database() AND backend_type = 'client backend'";

/// One backend in one sample, and the key the samples are counted by.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct WaitKey {
    /// `application_name` (`api-<host>-<i>`, `worker-<host>-<n>`, `sweep`, …).
    pub name: String,
    /// `active`, `idle`, `idle in transaction`, …
    pub state: Option<String>,
    pub wait_event_type: Option<String>,
    pub wait_event: Option<String>,
}

/// `Snapshot.db_waits`' entry: a key's share of its name's samples over the last 30 s.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DbWait {
    pub name: String,
    pub state: Option<String>,
    pub wait_event_type: Option<String>,
    pub wait_event: Option<String>,
    /// This key's samples over all samples of `name`, 0 to 1.
    pub share: f64,
}

/// A key's samples over the whole window.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WaitCount {
    pub name: String,
    pub state: Option<String>,
    pub wait_event_type: Option<String>,
    pub wait_event: Option<String>,
    pub count: u64,
    /// This key's samples over all samples of `name`, 0 to 1.
    pub share: f64,
}

/// The waits over the whole window: the report's input.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct WaitTotals {
    /// The samples taken (ticks of the sampler, each one `pg_stat_activity` read).
    pub samples: u64,
    /// Unix ms of the first and last sample.
    pub first_ms: Option<i64>,
    pub last_ms: Option<i64>,
    pub counts: Vec<WaitCount>,
}

#[derive(Default)]
struct WaitInner {
    open: bool,
    ring: VecDeque<(i64, Vec<WaitKey>)>,
    totals: BTreeMap<WaitKey, u64>,
    samples: u64,
    first_ms: Option<i64>,
    last_ms: Option<i64>,
}

/// The `pg_stat_activity` samples: the window's counts and the last 30 s.
#[derive(Default)]
pub struct WaitSampler {
    inner: Mutex<WaitInner>,
}

/// Each key's count and its share of its name's samples, by key.
fn shares(counts: &BTreeMap<WaitKey, u64>) -> Vec<(WaitKey, u64, f64)> {
    let mut per_name: BTreeMap<&str, u64> = BTreeMap::new();
    for (k, n) in counts {
        *per_name.entry(&k.name).or_default() += n;
    }
    counts
        .iter()
        .map(|(k, n)| {
            let all = per_name[k.name.as_str()];
            (k.clone(), *n, *n as f64 / all as f64)
        })
        .collect()
}

impl WaitSampler {
    fn lock(&self) -> std::sync::MutexGuard<'_, WaitInner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// One sample at `at_ms`: its backends counted, and kept for the last 30 s.
    pub fn record(&self, at_ms: i64, rows: Vec<WaitKey>) {
        let mut i = self.lock();
        i.open = true;
        for r in &rows {
            *i.totals.entry(r.clone()).or_default() += 1;
        }
        i.samples += 1;
        i.first_ms.get_or_insert(at_ms);
        i.last_ms = Some(at_ms);
        i.ring.push_back((at_ms, rows));
        while i.ring.front().is_some_and(|(t, _)| *t <= at_ms - RING_MS) {
            i.ring.pop_front();
        }
    }

    /// The window closed: the last 30 s are dropped (the totals are kept).
    pub fn close(&self) {
        let mut i = self.lock();
        i.open = false;
        i.ring.clear();
    }

    /// Whether the window is open (a sample taken and not closed since).
    pub fn is_open(&self) -> bool {
        self.lock().open
    }

    /// The last 30 s before `now_ms`, as `Snapshot.db_waits`: empty outside the window.
    pub fn last_30s(&self, now_ms: i64) -> Vec<DbWait> {
        let i = self.lock();
        if !i.open {
            return vec![];
        }
        let mut counts: BTreeMap<WaitKey, u64> = BTreeMap::new();
        for (_, rows) in i.ring.iter().filter(|(t, _)| *t > now_ms - RING_MS) {
            for r in rows {
                *counts.entry(r.clone()).or_default() += 1;
            }
        }
        shares(&counts)
            .into_iter()
            .map(|(k, _, share)| DbWait {
                name: k.name,
                state: k.state,
                wait_event_type: k.wait_event_type,
                wait_event: k.wait_event,
                share,
            })
            .collect()
    }

    /// The window's counts.
    pub fn totals(&self) -> WaitTotals {
        let i = self.lock();
        WaitTotals {
            samples: i.samples,
            first_ms: i.first_ms,
            last_ms: i.last_ms,
            counts: shares(&i.totals)
                .into_iter()
                .map(|(k, count, share)| WaitCount {
                    name: k.name,
                    state: k.state,
                    wait_event_type: k.wait_event_type,
                    wait_event: k.wait_event,
                    count,
                    share,
                })
                .collect(),
        }
    }
}

/// One `pg_stat_activity` read: every backend of the database but this connection's own.
pub async fn sample_activity(c: &tokio_postgres::Client) -> Result<Vec<WaitKey>, String> {
    let rows = c
        .query(ACTIVITY_SQL, &[])
        .await
        .map_err(|e| format!("pg_stat_activity: {e}"))?;
    Ok(rows
        .iter()
        .map(|r| WaitKey {
            name: r.get(0),
            state: r.get(1),
            wait_event_type: r.get(2),
            wait_event: r.get(3),
        })
        .collect())
}

/// Where the `pg_stat_activity` rows come from: the ledger's database ([`Activity`]), or a
/// fake.
pub trait ActivitySource: Send + Sync {
    fn sample(&self) -> BoxFuture<'_, Result<Vec<WaitKey>, String>>;
}

/// `pg_stat_activity` over one `harness` connection to `url`, opened on first use and again
/// after a failure, at most once a second.
pub struct Activity {
    url: String,
    client: tokio::sync::Mutex<Option<tokio_postgres::Client>>,
    last_try: Mutex<Option<std::time::Instant>>,
}

impl Activity {
    pub fn new(url: impl Into<String>) -> Activity {
        Activity {
            url: url.into(),
            client: tokio::sync::Mutex::new(None),
            last_try: Mutex::new(None),
        }
    }
}

impl ActivitySource for Activity {
    fn sample(&self) -> BoxFuture<'_, Result<Vec<WaitKey>, String>> {
        Box::pin(async move {
            match tokio::time::timeout(WAIT_SAMPLE_TIMEOUT, self.sample_once()).await {
                Ok(r) => r,
                Err(_) => {
                    // the connection may be half-open: a new one next time
                    *self.client.lock().await = None;
                    Err(format!(
                        "no answer within {} s (reconnecting)",
                        WAIT_SAMPLE_TIMEOUT.as_secs()
                    ))
                }
            }
        })
    }
}

impl Activity {
    async fn sample_once(&self) -> Result<Vec<WaitKey>, String> {
        let mut client = self.client.lock().await;
        if client.as_ref().is_none_or(|c| c.is_closed()) {
            *client = None;
            {
                let mut last = self.last_try.lock().unwrap_or_else(|p| p.into_inner());
                if last.is_some_and(|t| t.elapsed() < Duration::from_secs(1)) {
                    return Err("not connected (retrying each second)".into());
                }
                *last = Some(std::time::Instant::now());
            }
            let c = crate::db::connect(&self.url)
                .await
                .map_err(|e| format!("connecting: {e}"))?;
            *client = Some(c);
        }
        let c = client.as_ref().expect("connected");
        sample_activity(c).await
    }
}

/// Samples `source` at `hz` while `open()` says the window is open, and closes the sampler's
/// live view while it is not, until `stop`.
pub async fn run_waits(
    source: Arc<dyn ActivitySource>,
    hz: u32,
    sampler: Arc<WaitSampler>,
    open: impl Fn() -> bool + Send,
    mut stop: watch::Receiver<bool>,
) {
    let every = Duration::from_secs_f64(1.0 / f64::from(hz.max(1)));
    let mut tick = tokio::time::interval(every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = stop.changed() => {}
        }
        if *stop.borrow() {
            sampler.close();
            return;
        }
        if !open() {
            sampler.close();
            continue;
        }
        // bounded, and given up at once on stop (final review B, I2); the source's own
        // timeout comes first, this one catches any source
        let sample = tokio::time::timeout(WAIT_SAMPLE_TIMEOUT * 2, source.sample());
        let r = tokio::select! {
            r = sample => r,
            _ = stop.changed() => {
                sampler.close();
                return;
            }
        };
        match r {
            Ok(Ok(rows)) => sampler.record(now_ms(), rows),
            Ok(Err(e)) => tracing::warn!("the wait sampler: {e}"),
            Err(_) => tracing::warn!("the wait sampler: no answer, given up"),
        }
    }
}

/// One container's figures in one `docker stats`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ContainerStat {
    /// The container's name (`<project>-<service>-<n>`).
    pub name: String,
    /// CPU, in percent of one core (Docker's `CPUPerc`: 250 is two and a half cores).
    pub cpu_percent: f64,
    /// Memory in use, in bytes.
    pub mem_bytes: u64,
}

/// Where `docker stats` comes from: the deployed stack, or a fake.
pub trait StatsSource: Send + Sync {
    fn stats(&self) -> BoxFuture<'_, Result<Vec<ContainerStat>, String>>;
}

/// `1.5GiB`, `20.5MiB`, `512kB`, `3B`: bytes (binary and decimal units, as Docker prints them).
pub fn parse_bytes(text: &str) -> Option<u64> {
    let t = text.trim();
    let at = t
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(t.len());
    let (n, unit) = t.split_at(at);
    let n: f64 = n.parse().ok()?;
    let k = match unit.trim() {
        "B" | "" => 1.0,
        "kB" | "KB" => 1e3,
        "MB" => 1e6,
        "GB" => 1e9,
        "TB" => 1e12,
        "KiB" => 1024.0,
        "MiB" => 1024.0 * 1024.0,
        "GiB" => 1024.0 * 1024.0 * 1024.0,
        "TiB" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
        _ => return None,
    };
    Some((n * k).round() as u64)
}

/// `docker stats --no-stream --format '{{json .}}'`: one object a line.
pub fn parse_docker_stats(text: &str) -> Result<Vec<ContainerStat>, String> {
    text.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(|l| {
            let v: serde_json::Value =
                serde_json::from_str(l).map_err(|e| format!("docker stats: {e}: {l}"))?;
            let field = |k: &str| v[k].as_str().unwrap_or_default();
            let cpu = field("CPUPerc").trim_end_matches('%');
            let cpu_percent = cpu
                .parse()
                .map_err(|e| format!("docker stats: CPUPerc {cpu}: {e}"))?;
            let used = field("MemUsage").split('/').next().unwrap_or_default();
            let mem_bytes = parse_bytes(used)
                .ok_or_else(|| format!("docker stats: MemUsage {}", field("MemUsage")))?;
            Ok(ContainerStat {
                name: field("Name").to_string(),
                cpu_percent,
                mem_bytes,
            })
        })
        .collect()
}

/// One container's `docker stats` over the window.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ContainerSummary {
    pub name: String,
    pub samples: u64,
    pub cpu_mean_percent: f64,
    pub cpu_peak_percent: f64,
    pub mem_mean_bytes: u64,
    pub mem_peak_bytes: u64,
}

/// One sample of one container.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StatsSample {
    pub at_ms: i64,
    #[serde(flatten)]
    pub stat: ContainerStat,
}

/// The `docker stats` samples of the window.
#[derive(Default)]
pub struct StatsSampler {
    samples: Mutex<Vec<StatsSample>>,
}

impl StatsSampler {
    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<StatsSample>> {
        self.samples.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub fn record(&self, at_ms: i64, stats: Vec<ContainerStat>) {
        self.lock()
            .extend(stats.into_iter().map(|stat| StatsSample { at_ms, stat }));
    }

    pub fn samples(&self) -> Vec<StatsSample> {
        self.lock().clone()
    }

    /// Mean and peak CPU and memory per container, by name.
    pub fn summary(&self) -> Vec<ContainerSummary> {
        let mut by: BTreeMap<String, Vec<ContainerStat>> = BTreeMap::new();
        for s in self.lock().iter() {
            by.entry(s.stat.name.clone())
                .or_default()
                .push(s.stat.clone());
        }
        by.into_iter()
            .map(|(name, v)| {
                let n = v.len() as u64;
                ContainerSummary {
                    name,
                    samples: n,
                    cpu_mean_percent: v.iter().map(|s| s.cpu_percent).sum::<f64>() / n as f64,
                    cpu_peak_percent: v.iter().map(|s| s.cpu_percent).fold(0.0, f64::max),
                    mem_mean_bytes: v.iter().map(|s| s.mem_bytes).sum::<u64>() / n,
                    mem_peak_bytes: v.iter().map(|s| s.mem_bytes).max().unwrap_or(0),
                }
            })
            .collect()
    }
}

/// `docker stats` every `every` ([`STATS_EVERY`] in a run) while `open()` says the window is
/// open, until `stop`.
pub async fn run_stats(
    source: Arc<dyn StatsSource>,
    sampler: Arc<StatsSampler>,
    every: Duration,
    open: impl Fn() -> bool + Send,
    mut stop: watch::Receiver<bool>,
) {
    let mut tick = tokio::time::interval(every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = stop.changed() => {}
        }
        if *stop.borrow() {
            return;
        }
        if !open() {
            continue;
        }
        // bounded, and given up at once on stop (final review B, I2): dropping the call kills
        // its `docker stats` process (`kill_on_drop`)
        let r = tokio::select! {
            r = tokio::time::timeout(STATS_TIMEOUT, source.stats()) => r,
            _ = stop.changed() => return,
        };
        match r {
            Ok(Ok(s)) => sampler.record(now_ms(), s),
            Ok(Err(e)) => tracing::warn!("the docker stats sampler: {e}"),
            Err(_) => tracing::warn!(
                "the docker stats sampler: no answer within {} s, given up",
                STATS_TIMEOUT.as_secs()
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(name: &str, state: &str, wait: Option<(&str, &str)>) -> WaitKey {
        WaitKey {
            name: name.into(),
            state: Some(state.into()),
            wait_event_type: wait.map(|w| w.0.into()),
            wait_event: wait.map(|w| w.1.into()),
        }
    }

    fn share_of(w: &[DbWait], k: &WaitKey) -> f64 {
        w.iter()
            .find(|d| {
                d.name == k.name
                    && d.state == k.state
                    && d.wait_event_type == k.wait_event_type
                    && d.wait_event == k.wait_event
            })
            .map_or(0.0, |d| d.share)
    }

    /// From fake rows: each key's count, and its share of its name's samples.
    #[test]
    fn the_waits_are_counted_and_shared_by_name() {
        let s = WaitSampler::default();
        let cpu = key("worker-h-1", "active", None);
        let lock = key("worker-h-1", "active", Some(("Lock", "transactionid")));
        let idle = key("api-h-1", "idle", Some(("Client", "ClientRead")));
        s.record(1_000, vec![cpu.clone(), idle.clone()]);
        s.record(1_100, vec![cpu.clone(), idle.clone()]);
        s.record(1_200, vec![cpu.clone(), idle.clone()]);
        s.record(1_300, vec![lock.clone(), idle.clone()]);
        let t = s.totals();
        assert_eq!(t.samples, 4);
        assert_eq!((t.first_ms, t.last_ms), (Some(1_000), Some(1_300)));
        let count = |k: &WaitKey| {
            t.counts
                .iter()
                .find(|c| c.name == k.name && c.wait_event == k.wait_event)
                .map(|c| (c.count, c.share))
                .unwrap()
        };
        assert_eq!(count(&cpu), (3, 0.75));
        assert_eq!(count(&lock), (1, 0.25));
        assert_eq!(count(&idle), (4, 1.0));
        let live = s.last_30s(1_300);
        assert_eq!(share_of(&live, &cpu), 0.75);
        assert_eq!(share_of(&live, &lock), 0.25);
        assert_eq!(share_of(&live, &idle), 1.0);
        // each name's shares add up to 1
        for name in ["worker-h-1", "api-h-1"] {
            let sum: f64 = live
                .iter()
                .filter(|d| d.name == name)
                .map(|d| d.share)
                .sum();
            assert!((sum - 1.0).abs() < 1e-9, "{name}: {sum}");
        }
    }

    /// The live view holds the last 30 s only; the totals keep everything.
    #[test]
    fn the_live_view_is_the_last_30_seconds() {
        let s = WaitSampler::default();
        let old = key("sweep", "idle in transaction", None);
        let new = key("sweep", "active", None);
        s.record(0, vec![old.clone()]);
        s.record(10_000, vec![old.clone()]);
        s.record(35_000, vec![new.clone()]);
        // at 35 s the sample at 0 has left; the one at 10 s is kept
        let live = s.last_30s(35_000);
        assert_eq!(share_of(&live, &old), 0.5);
        assert_eq!(share_of(&live, &new), 0.5);
        // later, with no new sample: the window's edge moves on its own
        let live = s.last_30s(41_000);
        assert_eq!(share_of(&live, &old), 0.0);
        assert_eq!(share_of(&live, &new), 1.0);
        assert_eq!(s.totals().samples, 3);
        assert_eq!(
            s.totals()
                .counts
                .iter()
                .find(|c| c.state.as_deref() == Some("idle in transaction"))
                .unwrap()
                .count,
            2
        );
    }

    /// Off outside the window: nothing before the first sample, nothing once it closed.
    #[test]
    fn the_live_view_is_empty_outside_the_window() {
        let s = WaitSampler::default();
        assert!(!s.is_open());
        assert_eq!(s.last_30s(1_000), vec![]);
        s.record(1_000, vec![key("gl", "active", None)]);
        assert!(s.is_open());
        assert_eq!(s.last_30s(1_000).len(), 1);
        s.close();
        assert!(!s.is_open());
        assert_eq!(s.last_30s(1_000), vec![]);
        // the window's counts outlive it
        assert_eq!(s.totals().samples, 1);
    }

    /// The sampler's own backend is left out in SQL, as are other databases and PostgreSQL's
    /// own processes.
    #[test]
    fn the_samplers_own_backend_is_not_counted() {
        assert!(ACTIVITY_SQL.contains("pid <> pg_backend_pid()"));
        assert!(ACTIVITY_SQL.contains("datname = current_database()"));
        assert!(ACTIVITY_SQL.contains("backend_type = 'client backend'"));
    }

    #[test]
    fn docker_stats_are_read() {
        let text = r#"{"BlockIO":"0B / 0B","CPUPerc":"152.31%","Container":"a1","ID":"a1","MemPerc":"1.2%","MemUsage":"95.5MiB / 7.654GiB","Name":"hptp-prof-api-1","NetIO":"1kB / 2kB","PIDs":"12"}
{"CPUPerc":"0.00%","MemUsage":"1.5GiB / 7.654GiB","Name":"hptp-prof-postgres-1"}
"#;
        assert_eq!(
            parse_docker_stats(text).unwrap(),
            vec![
                ContainerStat {
                    name: "hptp-prof-api-1".into(),
                    cpu_percent: 152.31,
                    mem_bytes: (95.5 * 1024.0 * 1024.0) as u64,
                },
                ContainerStat {
                    name: "hptp-prof-postgres-1".into(),
                    cpu_percent: 0.0,
                    mem_bytes: 1_610_612_736,
                },
            ]
        );
        assert_eq!(parse_docker_stats("").unwrap(), vec![]);
        assert!(parse_docker_stats("nope").is_err());
        assert_eq!(parse_bytes("512kB"), Some(512_000));
        assert_eq!(parse_bytes("3B"), Some(3));
        assert_eq!(parse_bytes("2KiB"), Some(2048));
        assert_eq!(parse_bytes("x"), None);
    }

    #[test]
    fn docker_stats_are_summarised_per_container() {
        let s = StatsSampler::default();
        let stat = |name: &str, cpu: f64, mem: u64| ContainerStat {
            name: name.into(),
            cpu_percent: cpu,
            mem_bytes: mem,
        };
        s.record(0, vec![stat("api", 100.0, 10), stat("pg", 300.0, 1_000)]);
        s.record(5_000, vec![stat("api", 50.0, 30)]);
        assert_eq!(s.samples().len(), 3);
        assert_eq!(
            s.summary(),
            vec![
                ContainerSummary {
                    name: "api".into(),
                    samples: 2,
                    cpu_mean_percent: 75.0,
                    cpu_peak_percent: 100.0,
                    mem_mean_bytes: 20,
                    mem_peak_bytes: 30,
                },
                ContainerSummary {
                    name: "pg".into(),
                    samples: 1,
                    cpu_mean_percent: 300.0,
                    cpu_peak_percent: 300.0,
                    mem_mean_bytes: 1_000,
                    mem_peak_bytes: 1_000,
                },
            ]
        );
    }

    struct FakeStats(Mutex<u32>);

    impl StatsSource for FakeStats {
        fn stats(&self) -> BoxFuture<'_, Result<Vec<ContainerStat>, String>> {
            *self.0.lock().unwrap() += 1;
            Box::pin(async {
                Ok(vec![ContainerStat {
                    name: "api".into(),
                    cpu_percent: 1.0,
                    mem_bytes: 1,
                }])
            })
        }
    }

    /// At each tick while the window is open (every 5 s in a run; 50 ms here); not at all
    /// while it is closed.
    #[tokio::test]
    async fn docker_stats_are_taken_at_each_tick_in_the_window() {
        let source = Arc::new(FakeStats(Mutex::new(0)));
        let sampler = Arc::new(StatsSampler::default());
        let open = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let (stop, stopped) = watch::channel(false);
        let o = open.clone();
        let task = tokio::spawn(run_stats(
            source.clone(),
            sampler.clone(),
            Duration::from_millis(50),
            move || o.load(std::sync::atomic::Ordering::SeqCst),
            stopped,
        ));
        tokio::time::sleep(Duration::from_millis(275)).await;
        let taken = *source.0.lock().unwrap();
        assert!((3..=7).contains(&taken), "{taken}");
        open.store(false, std::sync::atomic::Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let closed = *source.0.lock().unwrap();
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(*source.0.lock().unwrap(), closed);
        let _ = stop.send(true);
        task.await.unwrap();
        assert_eq!(sampler.summary()[0].samples, u64::from(closed));
    }

    /// Final review B, I2: a source whose first call never returns, then answers at once.
    struct HangsOnce(Mutex<u32>);

    impl HangsOnce {
        fn first(&self) -> bool {
            let mut n = self.0.lock().unwrap();
            *n += 1;
            *n == 1
        }
    }

    impl ActivitySource for HangsOnce {
        fn sample(&self) -> BoxFuture<'_, Result<Vec<WaitKey>, String>> {
            if self.first() {
                return Box::pin(std::future::pending());
            }
            Box::pin(async { Ok(vec![key("worker-h-1", "active", None)]) })
        }
    }

    impl StatsSource for HangsOnce {
        fn stats(&self) -> BoxFuture<'_, Result<Vec<ContainerStat>, String>> {
            if self.first() {
                return Box::pin(std::future::pending());
            }
            Box::pin(async {
                Ok(vec![ContainerStat {
                    name: "api".into(),
                    cpu_percent: 1.0,
                    mem_bytes: 1,
                }])
            })
        }
    }

    /// A sample that hangs (a stalled Docker, a half-open connection) is given up after its
    /// timeout, and the next tick samples again.
    #[tokio::test(start_paused = true)]
    async fn a_hung_sample_times_out_and_the_next_tick_samples() {
        let (stop, stopped) = watch::channel(false);
        let waits = Arc::new(WaitSampler::default());
        let w = tokio::spawn(run_waits(
            Arc::new(HangsOnce(Mutex::new(0))),
            1,
            waits.clone(),
            || true,
            stopped.clone(),
        ));
        let stats = Arc::new(StatsSampler::default());
        let s = tokio::spawn(run_stats(
            Arc::new(HangsOnce(Mutex::new(0))),
            stats.clone(),
            Duration::from_secs(1),
            || true,
            stopped,
        ));
        tokio::time::sleep(WAIT_SAMPLE_TIMEOUT * 2 + Duration::from_secs(2)).await;
        assert!(waits.totals().samples >= 1, "{:?}", waits.totals());
        tokio::time::sleep(STATS_TIMEOUT + Duration::from_secs(2)).await;
        assert!(!stats.samples().is_empty());
        let _ = stop.send(true);
        w.await.unwrap();
        s.await.unwrap();
    }

    /// A source that never answers.
    struct Hangs;

    impl ActivitySource for Hangs {
        fn sample(&self) -> BoxFuture<'_, Result<Vec<WaitKey>, String>> {
            Box::pin(std::future::pending())
        }
    }

    impl StatsSource for Hangs {
        fn stats(&self) -> BoxFuture<'_, Result<Vec<ContainerStat>, String>> {
            Box::pin(std::future::pending())
        }
    }

    /// `stop` ends a sampler at once, even while its sample hangs (well within the sample's
    /// own timeout).
    #[tokio::test(start_paused = true)]
    async fn a_hung_sampler_stops_at_once() {
        let (stop, stopped) = watch::channel(false);
        let w = tokio::spawn(run_waits(
            Arc::new(Hangs),
            10,
            Arc::new(WaitSampler::default()),
            || true,
            stopped.clone(),
        ));
        let s = tokio::spawn(run_stats(
            Arc::new(Hangs),
            Arc::new(StatsSampler::default()),
            Duration::from_secs(5),
            || true,
            stopped,
        ));
        tokio::time::sleep(Duration::from_millis(10)).await;
        let _ = stop.send(true);
        let limit = Duration::from_millis(500);
        tokio::time::timeout(limit, w)
            .await
            .expect("waits stopped")
            .unwrap();
        tokio::time::timeout(limit, s)
            .await
            .expect("stats stopped")
            .unwrap();
    }
}
