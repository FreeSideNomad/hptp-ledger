//! The report from recorded Prometheus answers (`harness/tests/fixtures/prom`, each in the
//! shape of Prometheus's query API), a fed run and a fed profiler.

use std::collections::BTreeMap;
use std::time::Duration;

use futures::future::BoxFuture;
use serde_json::{Value, json};

use super::*;
use crate::control::Run;
use crate::measure::Queue;
use crate::profiling::prom::Canned;
use crate::profiling::sampler::{ContainerStat, WaitKey};

/// The window: 100 s of a full-volume day's intake.
const FROM_MS: i64 = 1_798_797_600_000;
const TO_MS: i64 = 1_798_797_700_000;

fn fixture(name: &str) -> Value {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/prom")
        .join(name);
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path:?}: {e}"));
    serde_json::from_str(&text).unwrap()
}

/// Which recorded answer each query gets: the longest needle it contains.
fn canned() -> Canned {
    let instant = [
        ("hptp_worker_stage_seconds_count[", "worker_count.json"),
        ("hptp_worker_stage_seconds_sum[", "worker_sum.json"),
        ("hptp_worker_stage_seconds_bucket[", "worker_bucket.json"),
        ("hptp_api_stage_seconds_count[", "api_count.json"),
        ("hptp_api_stage_seconds_sum[", "api_sum.json"),
        ("hptp_intake_requests_total[", "intake_requests.json"),
        ("hptp_event_stage_seconds_count[", "event_count.json"),
        ("hptp_event_stage_seconds_sum[", "event_sum.json"),
        ("hptp_event_stage_seconds_bucket[", "event_bucket.json"),
        ("avg_over_time(debezium", "debezium_avg.json"),
        ("max_over_time(debezium", "debezium_max.json"),
        ("hptp_gl_stage_seconds_count[", "gl_count.json"),
        ("hptp_gl_stage_seconds_sum[", "gl_sum.json"),
        (
            "hptp_readstore_stage_seconds_count[",
            "readstore_count.json",
        ),
        ("hptp_readstore_stage_seconds_sum[", "readstore_sum.json"),
        ("hptp_readstore_mongo_calls_total[", "mongo_calls.json"),
        ("hptp_readstore_events_total[", "readstore_events.json"),
        (
            "hptp_readstore_document_bytes_count[",
            "document_bytes_count.json",
        ),
        (
            "hptp_readstore_document_bytes_sum[",
            "document_bytes_sum.json",
        ),
        (
            "max_over_time(hptp_recon_days_pending",
            "recon_days_pending.json",
        ),
        (
            "max_over_time(hptp_recon_held_accounts",
            "recon_held_accounts.json",
        ),
        ("hptp_recon_pass_seconds_sum[", "recon_pass_sum.json"),
        ("hptp_recon_pass_seconds_count[", "recon_pass_count.json"),
        ("count({__name__=~\"hptp_.+\"})", "series_hptp.json"),
        ("count({__name__=~\".+\"})", "series_all.json"),
        ("_events_total\"}[", "events_total.json"),
        (
            "hptp_worker_stage_seconds_count{stage=\"handle\"}",
            "handles.json",
        ),
        (
            "hptp_sweep_stage_seconds_count{stage=\"roll\"}",
            "sweep_rolls.json",
        ),
        (
            "hptp_sweep_stage_seconds_count{stage=\"catch_up\"}",
            "sweep_catch_ups.json",
        ),
    ];
    let range = [
        (
            "hptp_worker_stage_seconds_sum{worker!=\"\"}",
            "worker_range_outer_sum.json",
        ),
        (
            "hptp_worker_stage_seconds_count{worker!=\"\"}",
            "worker_range_outer_count.json",
        ),
        (
            "hptp_worker_stage_seconds_sum{worker=\"\"}",
            "worker_range_inner_sum.json",
        ),
        (
            "hptp_worker_stage_seconds_count{worker=\"\"}",
            "worker_range_inner_count.json",
        ),
        (
            "hptp_readstore_stage_seconds_sum{stage=~\"load|apply|write|repair|store_offset\"}",
            "readstore_range_busy_sum.json",
        ),
        (
            "hptp_readstore_events_total[10s]",
            "readstore_range_events.json",
        ),
        (
            "hptp_readstore_mongo_calls_total[10s]",
            "readstore_range_calls.json",
        ),
        (
            "hptp_readstore_document_bytes_sum[10s]",
            "readstore_range_bytes_sum.json",
        ),
        (
            "hptp_readstore_document_bytes_count[10s]",
            "readstore_range_bytes_count.json",
        ),
    ];
    let mut c = Canned::new();
    for (needle, file) in instant {
        c = c.instant(needle, fixture(file));
    }
    for (needle, file) in range {
        c = c.range(needle, fixture(file));
    }
    c
}

/// Prometheus not answering.
struct Down;

impl Prom for Down {
    fn instant<'a>(&'a self, _: &'a str, _: i64) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async { Err("connection refused".to_string()) })
    }

    fn range<'a>(
        &'a self,
        _: &'a str,
        _: i64,
        _: i64,
        _: i64,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async { Err("connection refused".to_string()) })
    }
}

/// A recorded top 20 of `pg_stat_statements` (`harness/tests/fixtures`).
fn top20() -> Vec<db::Statement> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/pg_stat_statements_top20.json");
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

const PLAN_LOG: &str = "\
2027-01-01T10:00:10.000000000Z 2027-01-01 10:00:10.000 UTC [91] LOG:  duration: 7.500 ms  plan:
2027-01-01T10:00:10.000000000Z \tQuery Text: SELECT * FROM pgmq.read_grouped_head($1, $2, $3)
2027-01-01T10:00:10.000000000Z \tFunction Scan on read_grouped_head  (cost=0.25..10.25 rows=1000 width=8) (actual rows=1 loops=1)
";

/// A run as a deployed P3 run leaves it: its measurements and its profiler fed.
fn run() -> Run {
    let run = Run::new();
    let m = run.measure();
    let day: jiff::civil::Date = "2027-01-01".parse().unwrap();
    m.intake(day, FROM_MS, TO_MS);
    for (at, depth) in [(FROM_MS + 10_000, 1_000), (FROM_MS + 20_000, 78_000)] {
        m.queue(
            at,
            Queue {
                depth: Some(depth),
                ..Queue::default()
            },
        );
    }
    // before the window (a setup day's fast accepts) and within it
    m.decided(
        FROM_MS - 60_000,
        Duration::from_millis(20),
        "deposit",
        "accepted",
    );
    m.decided(FROM_MS, Duration::from_millis(320), "deposit", "accepted");
    let p = run.profiler();
    p.set_statements(top20());
    let key = |name: &str, state: &str, wait: Option<(&str, &str)>| WaitKey {
        name: name.into(),
        state: Some(state.into()),
        wait_event_type: wait.map(|w| w.0.into()),
        wait_event: wait.map(|w| w.1.into()),
    };
    for i in 0..10 {
        let lock = i < 4;
        p.waits.record(
            FROM_MS + i * 100,
            vec![
                key(
                    "worker-abc123-1",
                    "active",
                    lock.then_some(("Lock", "tuple")),
                ),
                key("worker-abc123-2", "active", None),
                key("api-def456-0", if i < 7 { "active" } else { "idle" }, None),
            ],
        );
    }
    p.stats.record(
        FROM_MS,
        vec![ContainerStat {
            name: "hptp-prof-api-1".into(),
            cpu_percent: 150.0,
            mem_bytes: 64 * 1024 * 1024,
        }],
    );
    // the worker container moved after a restart: both its addresses are kept
    p.add_hosts(BTreeMap::from([
        ("abc123".to_string(), ["10.0.0.4".to_string()].into()),
        ("def456".to_string(), ["10.0.0.7".to_string()].into()),
    ]));
    p.add_hosts(BTreeMap::from([(
        "abc123".to_string(),
        ["10.0.0.5".to_string()].into(),
    )]));
    p.add_flame(flame::Flame {
        role: "api".into(),
        host: Some("def456".into()),
        outcome: flame::Outcome::Taken,
        svg: b"<svg/>".to_vec(),
    });
    p.add_flame(flame::Flame::off(
        "worker",
        Some("abc123".into()),
        "404: no profile route",
    ));
    p.set_plans(Ok(plans::entries(PLAN_LOG)));
    let mut legs = ObserverLegs::default();
    for (qw, l2k, k2c) in [(40, 150, 5), (60, 150, 5)] {
        legs.queue_wait.record(Duration::from_millis(qw));
        legs.ledger_to_kafka.record(Duration::from_millis(l2k));
        legs.kafka_to_consumer.record(Duration::from_millis(k2c));
        legs.accept_to_applied
            .record(Duration::from_millis(qw + l2k + k2c));
    }
    p.set_legs(Some(legs));
    run
}

fn results(state: &str, error: Value) -> Value {
    let profiling = Profiling {
        enabled: true,
        cpu_roles: vec!["api".into(), "worker".into()],
        ..Profiling::default()
    };
    json!({
        "run_id": "20270101T100000Z-baseline",
        "status": {
            "state": state,
            "started_at": "2027-01-01T09:59:00Z",
            "ended_at": "2027-01-01T10:03:00Z",
        },
        "params": {
            "profile": "baseline", "seed": 1, "workers": 4, "worker_containers": 4,
            "workers_total": 16, "accounts": 100, "commands_per_day": 10,
            "shape": { "closed": { "c": 256 } },
            "api_replicas": 3, "api_db_connections": 1, "prepared_statements": false,
            "profiling": profiling,
        },
        "figures": { "latency_ms": { "accept": {
            "p50": 300.0, "p95": 400.0, "p99": 500.0, "max": 600.0, "count": 1
        } } },
        "drain": {
            "timeline": [
                { "event": "queue_empty", "at_ms": TO_MS },
                { "event": "gl_complete", "at_ms": TO_MS + 20_000 },
                { "event": "drain_end", "at_ms": TO_MS + 60_000 },
            ],
            "per_consumer": {
                "gl": TO_MS + 20_000, "readstore": TO_MS + 5_000, "archiver": null,
                "recon": { "completed_ms": TO_MS + 50_000, "checks": {
                    "gl": { "completed_ms": TO_MS + 25_000, "after_source_ms": 5_000 } } },
                "last": ["recon"],
            },
        },
        "profile": {
            "taken": ["auto_explain", "track_planning", "pg_stat_statements", "db_waits",
                      "docker_stats"],
            "off": [],
        },
        "error": error,
    })
}

async fn report() -> Report {
    build(
        Sources { prom: &canned() },
        &run(),
        &results("passed", Value::Null),
    )
    .await
}

/// Writes the UI's fixture `profile.json` from this report's serialisation:
/// `WRITE_UI_FIXTURE=1 cargo test -p hptp-harness ui_fixture`.
#[tokio::test]
async fn ui_fixture_is_this_reports_serialisation() {
    let json = serde_json::to_string_pretty(&report().await).unwrap();
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ui/test/fixtures/profile.json"
    );
    if std::env::var("WRITE_UI_FIXTURE").is_ok() {
        std::fs::write(path, json + "\n").unwrap();
    } else if let Ok(have) = std::fs::read_to_string(path) {
        assert_eq!(have.trim_end(), json, "regenerate with WRITE_UI_FIXTURE=1");
    }
}

fn stage<'a>(rows: &'a [StageRow], s: &str) -> &'a StageRow {
    rows.iter()
        .find(|r| r.stage == s)
        .unwrap_or_else(|| panic!("no {s} in {rows:?}"))
}

fn close(a: f64, b: f64) -> bool {
    (a - b).abs() < 1e-6
}

#[tokio::test]
async fn the_window_and_settings_and_series_are_stated() {
    let r = report().await;
    assert_eq!(
        (r.window.from_ms, r.window.to_ms, r.window.seconds),
        (FROM_MS, TO_MS, 100)
    );
    assert!(r.prometheus.on);
    let s = r.prometheus.series.unwrap();
    assert_eq!((s.hptp, s.all), (Some(2600.0), Some(5000.0)));
    assert!(r.settings.sampler.on);
    assert_eq!(r.settings.sampler.hz, 10);
    assert_eq!(r.settings.sampler.samples, 10);
    assert!(r.settings.auto_explain.on);
    assert_eq!(r.settings.auto_explain.log_min_duration_ms, 5);
    assert_eq!(r.settings.auto_explain.sample_rate, 0.01);
    assert!(r.settings.track_planning);
    assert_eq!(r.stage_names.len(), stages::STAGES.len());
    let md = markdown::render(&r);
    assert!(md.contains("2,600 hptp_*, 5,000 in all"), "{md}");
    assert!(md.contains("wait sampler: on at 10 Hz"), "{md}");
    assert!(
        md.contains("log_min_duration 5 ms, sample_rate 0.01"),
        "{md}"
    );
}

#[tokio::test]
async fn the_workers_split_shares_means_quantiles_and_unaccounted() {
    let r = report().await;
    let cs = r.workers.taken().expect("workers");
    assert_eq!(cs.len(), 1);
    let c = &cs[0];
    assert_eq!(c.host.as_deref(), Some("abc123"));
    let w1 = &c.workers[0];
    assert_eq!(w1.worker, "1");
    let read = stage(&w1.stages, "read");
    assert!(close(read.share.unwrap(), 0.3));
    assert!(close(read.mean_s.unwrap(), 0.05));
    assert_eq!(read.p50_s, Some(Quantile::Value(0.05)));
    let Some(Quantile::Value(p99)) = read.p99_s else {
        panic!("{:?}", read.p99_s)
    };
    assert!(close(p99, 0.099), "{p99}");
    // 99.5 of 100 s: 0.5% unaccounted; worker 2's 96 s: 4%, over the 100 s window's 3%
    assert!(close(w1.unaccounted, 0.005), "{}", w1.unaccounted);
    assert!(close(c.workers[1].unaccounted, 0.04));
    // queue_wait is not wall time, and its p99 is past the top bucket
    assert!(!w1.stages.iter().any(|s| s.stage == "queue_wait"));
    let qw = w1.queue_wait.as_ref().unwrap();
    assert_eq!(qw.p99_s, Some(Quantile::Above { above: 3600.0 }));
    assert_eq!(qw.p50_s, Some(Quantile::Value(3600.0)));
    // inner stages: 102 of 110 s of handle
    assert!(close(c.handle_s, 110.0));
    assert!(close(c.inner_coverage.unwrap(), 102.0 / 110.0));
    assert!(close(
        stage(&c.inner, "lock_account").share.unwrap(),
        40.0 / 110.0
    ));
    // against depth, in 10 s steps: shares over the two workers' 20 s
    let d = &c.over_depth;
    assert_eq!(d.len(), 2);
    assert_eq!((d[0].depth, d[1].depth), (Some(1_000), Some(78_000)));
    assert!(close(d[0].outer[0].share.unwrap(), 0.2));
    assert!(close(d[1].outer[0].mean_s.unwrap(), 0.1));
    assert!(close(d[1].inner[0].mean_s.unwrap(), 0.05));

    let check = |n: &str| r.checks.iter().find(|c| c.name == n).unwrap().clone();
    let u = check("workers_unaccounted");
    assert_eq!(u.ok, Some(false));
    assert!(u.detail.contains("worker 2: 4.0%"), "{}", u.detail);
    assert!(
        u.detail.contains("3.00% (2% + 1 s scrape / 100 s window)"),
        "{}",
        u.detail
    );
    assert_eq!(check("inner_stages").ok, Some(true));
    let q = check("quantiles");
    assert!(q.detail.contains("worker 1 queue_wait p99"), "{}", q.detail);

    let md = markdown::render(&r);
    assert!(md.contains("> 3,600 s"), "{md}");
    assert!(md.contains("| workers_unaccounted | FAIL |"), "{md}");
}

#[tokio::test]
async fn the_legs_sum_check_and_the_split() {
    let r = report().await;
    let cs = r.legs.consumers.taken().unwrap();
    let gl = cs.iter().find(|c| c.consumer == "gl").unwrap();
    assert!(close(gl.sum_of_means_s.unwrap(), 0.23));
    assert!(close(gl.gap.unwrap(), 0.0));
    let rs = cs.iter().find(|c| c.consumer == "readstore").unwrap();
    assert!(rs.gap.unwrap() > 0.01);
    let legs = r.checks.iter().find(|c| c.name == "legs_sum").unwrap();
    assert_eq!(legs.ok, Some(false));
    assert!(
        legs.detail.contains("readstore") && !legs.detail.contains("gl:"),
        "{}",
        legs.detail
    );
    // gl's accept_to_applied p99 is past the top bucket
    let a2a = stage(&gl.legs, "accept_to_applied");
    assert_eq!(a2a.p99_s, Some(Quantile::Above { above: 3600.0 }));
    // the observer's means add up
    let o = r.legs.observer.taken().unwrap();
    assert!(o.gap.unwrap() < 0.01, "{o:?}");
    // the split: 0.15 s = 0.102 s in the ledger + 0.048 s Debezium and produce, an estimate
    let s = r.legs.split.taken().unwrap();
    assert!(s.estimate);
    assert!(close(s.ledger_to_kafka_mean_s, 0.15));
    assert!(close(s.ledger_part_s, 0.102));
    assert!(close(s.debezium_and_produce_s, 0.048));
    assert_eq!(s.debezium_behind_ms_mean, Some(45.0));
    assert_eq!(s.debezium_behind_ms_max, Some(120.0));
    let md = markdown::render(&r);
    assert!(md.contains("split (an estimate)"), "{md}");
    assert!(
        md.contains("MilliSecondsBehindSource mean 45 ms, max 120"),
        "{md}"
    );
}

#[tokio::test]
async fn the_api_residual_accept_and_spread() {
    let r = report().await;
    let st = r.api.stages.taken().unwrap();
    assert_eq!(st.replicas.len(), 3);
    // (3000 prepares + 3000 executes + 2 × 800 sends) over 800 submissions
    assert!(close(st.round_trips_per_command.unwrap(), 9.5));
    assert!(close(stage(&st.all, "prepare").share.unwrap(), 0.2));
    // client 60 ms a statement, server 0.5 ms
    let res = &r.api.residual;
    assert!(close(res.client_ms_per_statement.unwrap(), 60.0));
    assert!(close(res.server_ms_per_statement.unwrap(), 0.5));
    assert!(close(res.residual_ms.unwrap(), 59.5));
    for part in [
        "wait behind other submissions on the connection",
        "the server's parse and analysis",
        "the network",
        "tokio scheduling",
    ] {
        assert!(res.label.contains(part), "{part}");
    }
    assert_eq!(r.api.statements.taken().unwrap().len(), 3);
    // the harness's 320 ms within the window less the api's 300 ms request; over the whole
    // run (a 20 ms accept before the window) the mean would be 170 ms
    let a = &r.api.accept;
    assert!(close(a.request_mean_ms.unwrap(), 300.0));
    assert!((a.harness_mean_ms.unwrap() - 320.0).abs() < 0.5, "{a:?}");
    assert!(
        (a.harness_run_mean_ms.unwrap() - 170.0).abs() < 0.5,
        "{a:?}"
    );
    assert!((a.minus_request_ms.unwrap() - 20.0).abs() < 0.5, "{a:?}");
    assert!(
        r.api
            .notes
            .iter()
            .any(|n| n.contains("whole run and leaves the clock out"))
    );
    // 500, 400 and 100 requests: the third replica's 10% is under 25%
    let sp = r.api.spread.taken().unwrap();
    assert!(close(sp.shares["10.0.0.9:9100"], 0.1));
    assert!(close(sp.least.unwrap(), 0.25));
    assert!(!sp.valid_for_q2);
    assert!(sp.why_invalid.as_ref().unwrap().contains("10.0.0.9:9100"));
    assert!(close(
        r.api.backend_active_share.taken().unwrap()["api-def456-0"],
        0.7
    ));
    let md = markdown::render(&r);
    assert!(md.contains("**Invalid for Q2**"), "{md}");
    assert!(md.contains(RESIDUAL_LABEL), "{md}");
}

#[test]
fn the_spread_rule() {
    let even = BTreeMap::from([
        ("a".to_string(), 340.0),
        ("b".to_string(), 330.0),
        ("c".to_string(), 330.0),
    ]);
    assert!(spread(3, &even).valid_for_q2);
    // a replica that took nothing is missing from the counters
    let two = BTreeMap::from([("a".to_string(), 500.0), ("b".to_string(), 500.0)]);
    assert!(!spread(3, &two).valid_for_q2);
    // one replica: no rule
    let one = BTreeMap::from([("a".to_string(), 1.0)]);
    let s = spread(1, &one);
    assert!(s.valid_for_q2 && s.least.is_none());
}

#[tokio::test]
async fn the_read_store_over_the_run_and_the_consumers() {
    let r = report().await;
    let steps = r.readstore_over_run.taken().unwrap();
    // the step without events is left out
    assert_eq!(steps.len(), 2);
    // the batch stages but `wait` and `gather`, over the events handled
    assert!(close(steps[0].cost_per_event_s.unwrap(), 0.01));
    assert!(close(steps[1].cost_per_event_s.unwrap(), 0.03));
    assert!(close(steps[0].mongo_calls_per_event.unwrap(), 3.0));
    assert!(close(steps[0].document_bytes_mean.unwrap(), 8_000.0));
    assert!(close(steps[1].document_bytes_mean.unwrap(), 40_000.0));
    let cs = r.consumers.taken().unwrap();
    let rs = cs.iter().find(|c| c.consumer == "readstore").unwrap();
    // round trips over `hptp_readstore_events_total`
    assert!(close(rs.mongo_calls_per_event.unwrap(), 3.0));
    let mut names: Vec<&str> = rs.stages.iter().map(|r| r.stage.as_str()).collect();
    names.sort();
    assert_eq!(
        names,
        [
            "apply",
            "gather",
            "load",
            "repair",
            "store_offset",
            "wait",
            "write"
        ]
    );
    assert!(close(stage(&rs.stages, "write").share.unwrap(), 0.06));
    assert!(close(rs.document_bytes_mean.unwrap(), 8_000.0));
    let recon = cs.iter().find(|c| c.consumer == "recon").unwrap();
    assert!(recon.stages.is_empty(), "recon reads no stream: no stages");
    assert_eq!(recon.gauges["hptp_recon_days_pending"], 12.0);
    assert_eq!(recon.gauges["hptp_recon_held_accounts"], 3.0);
    // the mean pass: 50 s over 100 passes
    assert!(close(recon.gauges["hptp_recon_pass_seconds"], 0.5));
    assert_eq!(recon.gauges.len(), 3);
    let gl = cs.iter().find(|c| c.consumer == "gl").unwrap();
    assert!(close(stage(&gl.stages, "store").share.unwrap(), 0.2));
    // the drain: rates over its 60 s
    let rates = r.drain.rates.taken().unwrap();
    let gl = rates.iter().find(|c| c.consumer == "gl").unwrap();
    assert!(close(gl.per_s, 2000.0 / 60.0));
    assert!(r.drain.stages.taken().is_some());
}

#[tokio::test]
async fn the_database_harness_and_flame_parts() {
    let r = report().await;
    let w = r.db_waits.taken().unwrap();
    let all = w
        .iter()
        .find(|g| g.name == "worker-abc123 (all workers)")
        .unwrap();
    assert_eq!(all.instances, ["10.0.0.4:9100", "10.0.0.5:9100"]);
    assert_eq!(all.samples, 20);
    let lock = all
        .rows
        .iter()
        .find(|r| r.wait_event.as_deref() == Some("tuple"))
        .unwrap();
    assert!(close(lock.share, 0.2));
    let one = w.iter().find(|g| g.name == "worker-abc123-1").unwrap();
    assert_eq!(one.instances.len(), 2);
    assert_eq!(r.statements.taken().unwrap().len(), 14);
    let p = r.slow_plans.taken().unwrap();
    assert_eq!(p[0].depth_min, Some(1_000));
    assert_eq!(r.containers.taken().unwrap()[0].name, "hptp-prof-api-1");
    let f = r.flames.taken().unwrap();
    assert_eq!(f[0].file.as_deref(), Some("flame-api-def456.svg"));
    assert!(matches!(&f[1].outcome, flame::Outcome::Off(w) if w.starts_with("404")));
}

#[tokio::test]
async fn with_prometheus_off_the_database_harness_and_observer_parts_stay() {
    let r = build(
        Sources { prom: &Down },
        &run(),
        &results("passed", Value::Null),
    )
    .await;
    assert!(!r.prometheus.on);
    assert!(matches!(&r.workers, Section::Off(w) if w.contains("Prometheus was off")));
    assert!(r.api.stages.taken().is_none());
    assert!(r.db_waits.taken().is_some());
    assert!(r.statements.taken().is_some());
    assert!(r.slow_plans.taken().is_some());
    assert!(r.containers.taken().is_some());
    assert!(r.legs.observer.taken().is_some());
    assert!(r.harness.accept_mean_ms.is_some());
    let md = markdown::render(&r);
    assert!(
        md.contains("**Prometheus was off** (connection refused)"),
        "{md}"
    );
    for kept in [
        "## Database waits",
        "## Top statements",
        "## Harness",
        "### The observer's legs",
    ] {
        let at = md.find(kept).unwrap();
        let first = md[at..].lines().skip(1).find(|l| !l.is_empty()).unwrap();
        assert!(!first.starts_with("_Off"), "{kept}: {md}");
    }
    assert!(md.contains("- gl_complete at"), "{md}");
}

/// Final review B, Minor 5: a consumer complete before the drain's first poll says so in
/// `profile.md`, and a last that is a tie at the first poll is not known.
#[tokio::test]
async fn a_completion_before_the_drain_is_marked_in_the_markdown() {
    let mut r = report().await;
    r.drain.per_consumer["before_drain_start"] = json!(["readstore"]);
    let md = markdown::render(&r);
    assert!(md.contains("- readstore: before drain start"), "{md}");
    assert!(md.contains("- gl: 20"), "{md}");
    r.drain.per_consumer["before_drain_start"] = json!(["gl", "readstore", "archiver", "recon"]);
    r.drain.per_consumer["last"] = json!([]);
    let md = markdown::render(&r);
    assert!(
        md.contains("every consumer was complete before the drain started"),
        "{md}"
    );
}

#[tokio::test]
async fn a_failed_run_with_nothing_profiled_still_writes_the_report() {
    let run = Run::new();
    let results = json!({
        "run_id": "failed-run",
        "status": { "state": "failed", "started_at": "2027-01-01T09:59:00Z",
                    "ended_at": "2027-01-01T10:00:00Z" },
        "error": "the run's database setup: permission denied",
        "drain": null,
        "profile": { "taken": [], "off": ["auto_explain"] },
    });
    let r = build(Sources { prom: &Down }, &run, &results).await;
    assert!(r.window.note.as_ref().unwrap().contains("never ran"));
    let dir = std::env::temp_dir().join(format!("hptp-report-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    assert_eq!(write(&dir, &r, &run.profiler()), Vec::<String>::new());
    let md = std::fs::read_to_string(dir.join("profile.md")).unwrap();
    assert!(
        md.contains("State: failed (error: the run's database setup"),
        "{md}"
    );
    let json: Value =
        serde_json::from_slice(&std::fs::read(dir.join("profile.json")).unwrap()).unwrap();
    assert_eq!(json["run_id"], "failed-run");
    // every section says why it is off; none is empty
    for heading in md.split("\n## ").skip(1) {
        let body: Vec<&str> = heading.lines().skip(1).filter(|l| !l.is_empty()).collect();
        assert!(!body.is_empty(), "an empty section: {heading}");
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn the_files_are_written_with_the_flames_and_plans() {
    let run = run();
    let r = build(
        Sources { prom: &canned() },
        &run,
        &results("passed", Value::Null),
    )
    .await;
    let dir = std::env::temp_dir().join(format!("hptp-report-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    assert!(write(&dir, &r, &run.profiler()).is_empty());
    for f in [
        "profile.json",
        "profile.md",
        "flame-api-def456.svg",
        "auto_explain.log",
    ] {
        assert!(dir.join(f).is_file(), "{f}");
    }
    assert_eq!(
        std::fs::read(dir.join("flame-api-def456.svg")).unwrap(),
        b"<svg/>"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// Final review B, I1: the intake's statements are matched on their full text, so the
/// workers' `lock_account` (`... FROM account a JOIN transit t ... FOR UPDATE OF a`, with its
/// row-lock waits, above the api's lookup in total time) and `open_account`'s
/// `SELECT time_zone FROM transit WHERE id = $1` are never taken for the api's.
#[test]
fn the_api_statements_are_the_intakes_not_the_workers() {
    let top = top20();
    // the fixture holds both worker statements, ahead of the api's in total-time order
    assert!(top.iter().any(|s| s.query.contains("FOR UPDATE OF a")));
    assert!(
        top.iter()
            .any(|s| s.query == "SELECT time_zone FROM transit WHERE id = $1")
    );
    let s = api_statements(&top);
    let by = |n: &str| {
        s.iter()
            .find(|a| a.name == n)
            .unwrap_or_else(|| panic!("no {n} in {s:?}"))
    };
    assert_eq!(
        by("transit lookup").query,
        "SELECT 1 FROM transit WHERE id = $1"
    );
    assert_eq!(by("transit lookup").calls, 200);
    assert!(
        by("account lookup")
            .query
            .starts_with("SELECT t.time_zone FROM account a")
    );
    assert_eq!(by("account lookup").calls, 1000);
    assert_eq!(
        by("outcome lookup").query,
        "SELECT outcome, command FROM command_outcome WHERE txn_id = $1"
    );
    assert_eq!(s.len(), 3);
    for a in &s {
        assert!(!a.query.contains("FOR UPDATE"), "{a:?}");
        assert!(!a.query.starts_with("SELECT time_zone"), "{a:?}");
    }
}

#[tokio::test]
async fn the_workers_round_trips_per_command_from_the_top_statements() {
    let r = report().await;
    let w = r.worker_round_trips.taken().expect("worker round trips");
    assert!(close(w.commands, 1000.0));
    // worker-only: the lock, the outcome lookup and the worker's history read (500), over
    // 1000 commands; the consumers' repair read (700 calls) is not the history read
    assert_eq!(w.workers.calls, 2500);
    assert_eq!(w.workers.found["history"], 500);
    assert!(close(w.workers.per_command.unwrap(), 2.5));
    assert!(close(w.total_per_command, 6.5));
    assert!(w.workers.missing.contains(&"record_outcome".to_string()));
    // workers + sweep: `lock_account`, the ledger, account and outbox writes, the sweep's
    // calls included
    assert_eq!(w.with_sweep.calls, 4000);
    assert!(close(w.with_sweep.per_command.unwrap(), 4.0));
    assert_eq!(w.with_sweep.found["lock_account"], 1000);
    assert!(w.with_sweep.missing.contains(&"delete_outbox".to_string()));
    assert_eq!(
        (w.sweep_rolls, w.sweep_catch_ups),
        (Some(200.0), Some(10.0))
    );
    // the api's lookups and BEGIN are in neither
    assert!(!w.workers.found.contains_key("lock_account"));
    let md = markdown::render(&r);
    assert!(
        md.contains(
            "api 9.50 per submission; worker-only statements per command (4 of the posting \
             transaction's 9) 2.50"
        ),
        "{md}"
    );
    assert!(
        md.contains(
            "workers + sweep (statements the sweep's catch-up also runs, nothing \
             subtracted) 4.00"
        ),
        "{md}"
    );
    assert!(md.contains("all 9 together 6.50 per command"), "{md}");
    assert!(md.contains("the sweep's 200 rolls in 10 passes"), "{md}");
    // none found, or no command: not known
    // (the queue read and the api's two lookups: no posting statement)
    let none: Vec<_> = top20()
        .into_iter()
        .filter(|s| matches!(s.queryid, Some(1..=3)))
        .collect();
    assert!(worker_round_trips(&none, Some(1000.0), (None, None)).is_err());
    assert!(worker_round_trips(&top20(), Some(0.0), (None, None)).is_err());
}

#[tokio::test]
async fn the_drain_names_each_consumers_completion_and_the_last() {
    let md = markdown::render(&report().await);
    assert!(md.contains("**Finished last:** recon"), "{md}");
    assert!(md.contains("- archiver: not complete"), "{md}");
    assert!(
        md.contains("recon's gl checks: 5.0 s after gl completed"),
        "{md}"
    );
    assert!(md.contains("- gl: 2027-01-01T10:02:00Z (+20.0 s)"), "{md}");
}

#[tokio::test]
async fn an_unmarked_quantile_past_the_top_fails_the_check() {
    let mut r = report().await;
    let q = |r: &Report| {
        r.checks
            .iter()
            .find(|c| c.name == "quantiles")
            .unwrap()
            .clone()
    };
    assert_eq!(q(&r).ok, Some(true));
    if let Section::Taken(a) = &mut r.api.stages {
        a.replicas[0].stages[0].p99_s = Some(Quantile::Value(5000.0));
    }
    let c = checks(&r);
    let c = c.iter().find(|c| c.name == "quantiles").unwrap();
    assert_eq!(c.ok, Some(false));
    assert!(c.detail.contains("api 10.0.0.7:9100"), "{}", c.detail);
}

/// A Prometheus that never answers, or panics.
struct Stuck(bool);

impl Prom for Stuck {
    fn instant<'a>(&'a self, _: &'a str, _: i64) -> BoxFuture<'a, Result<Value, String>> {
        let panics = self.0;
        Box::pin(async move {
            if panics {
                panic!("a bug in the report");
            }
            futures::future::pending::<()>().await;
            unreachable!()
        })
    }

    fn range<'a>(
        &'a self,
        q: &'a str,
        _: i64,
        _: i64,
        _: i64,
    ) -> BoxFuture<'a, Result<Value, String>> {
        self.instant(q, 0)
    }
}

#[tokio::test]
async fn a_build_that_hangs_or_panics_still_ends_with_a_report_saying_so() {
    let res = results("passed", Value::Null);
    let limit = Duration::from_millis(200);
    let err = build_guarded(
        std::sync::Arc::new(Stuck(false)),
        std::sync::Arc::new(run()),
        res.clone(),
        limit,
    )
    .await
    .unwrap_err();
    assert!(err.contains("took over"), "{err}");
    let err = build_guarded(
        std::sync::Arc::new(Stuck(true)),
        std::sync::Arc::new(run()),
        res.clone(),
        limit,
    )
    .await
    .unwrap_err();
    assert!(err.contains("failed"), "{err}");
    let dir = std::env::temp_dir().join(format!("hptp-report-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    assert!(write_failed(&dir, &res, &err).is_empty());
    let json: Value =
        serde_json::from_slice(&std::fs::read(dir.join("profile.json")).unwrap()).unwrap();
    assert_eq!(json["run_id"], "20270101T100000Z-baseline");
    assert!(json["report_failed"].as_str().unwrap().contains("failed"));
    let md = std::fs::read_to_string(dir.join("profile.md")).unwrap();
    assert!(md.contains("could not be built"), "{md}");
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn the_fallback_keeps_the_database_harness_and_observer_parts() {
    let r = build_with_fallback(
        std::sync::Arc::new(Stuck(false)),
        std::sync::Arc::new(run()),
        results("passed", Value::Null),
        Duration::from_millis(200),
    )
    .await
    .unwrap();
    assert!(r.build_failed.as_ref().unwrap().contains("took over"));
    assert!(!r.prometheus.on);
    assert!(r.workers.taken().is_none());
    assert!(r.db_waits.taken().is_some());
    assert!(r.statements.taken().is_some());
    assert!(r.slow_plans.taken().is_some());
    assert!(r.containers.taken().is_some());
    assert!(r.legs.observer.taken().is_some());
    assert!(r.harness.accept_mean_ms.is_some());
    let md = markdown::render(&r);
    assert!(
        md.contains("**The full report could not be built**"),
        "{md}"
    );
    // a build that panics falls back the same way
    let r = build_with_fallback(
        std::sync::Arc::new(Stuck(true)),
        std::sync::Arc::new(run()),
        results("passed", Value::Null),
        Duration::from_millis(200),
    )
    .await
    .unwrap();
    assert!(r.build_failed.unwrap().contains("failed"));
    assert!(r.db_waits.taken().is_some());
}

/// `workers_unaccounted` and `legs_sum` allow their base plus one scrape interval over the
/// window: a 41 s window adds 1/41 = 2.44%, a 600 s one about nothing.
#[test]
fn the_window_limits_scale_with_the_scrape_over_the_window() {
    assert!(close(scrape_slack(41), 1.0 / 41.0));
    assert!(close(window_limit(UNACCOUNTED_BASE, 41), 0.02 + 1.0 / 41.0));
    assert!(0.041 <= window_limit(UNACCOUNTED_BASE, 41));
    assert!(0.05 > window_limit(UNACCOUNTED_BASE, 41));
    assert!(0.0108 <= window_limit(LEGS_BASE, 41));
    let long = window_limit(LEGS_BASE, 600);
    assert!(long > 0.01 && long < 0.0117, "{long}");
    // an empty window adds nothing
    assert_eq!(window_limit(LEGS_BASE, 0), LEGS_BASE);
}

/// The checks over a 41 s window: 4.1% unaccounted passes (2% + 2.44%), 5% fails; legs 1.08%
/// off pass; over 600 s, legs 1.08% still pass and 1.2% fail (about the old 1%).
#[tokio::test]
async fn the_checks_use_the_windows_limits() {
    let mut r = report().await;
    let set_unaccounted = |r: &mut Report, v: f64| {
        let Section::Taken(cs) = &mut r.workers else {
            panic!("no workers")
        };
        for w in cs.iter_mut().flat_map(|c| c.workers.iter_mut()) {
            w.unaccounted = v;
        }
    };
    let set_gaps = |r: &mut Report, v: f64| {
        if let Section::Taken(cs) = &mut r.legs.consumers {
            for c in cs.iter_mut() {
                c.gap = Some(v);
            }
        }
        if let Section::Taken(o) = &mut r.legs.observer {
            o.gap = Some(v);
        }
    };
    let check = |r: &Report, n: &str| checks(r).into_iter().find(|c| c.name == n).unwrap();
    r.window.seconds = 41;

    set_unaccounted(&mut r, 0.041);
    let u = check(&r, "workers_unaccounted");
    assert_eq!(u.ok, Some(true), "{}", u.detail);
    assert!(
        u.detail
            .contains("within 4.44% (2% + 1 s scrape / 41 s window)"),
        "{}",
        u.detail
    );
    set_unaccounted(&mut r, 0.05);
    let u = check(&r, "workers_unaccounted");
    assert_eq!(u.ok, Some(false), "{}", u.detail);
    assert!(u.detail.contains("over 4.44%"), "{}", u.detail);

    set_gaps(&mut r, 0.0108);
    let l = check(&r, "legs_sum");
    assert_eq!(l.ok, Some(true), "{}", l.detail);
    assert!(
        l.detail
            .contains("within 3.44% (1% + 1 s scrape / 41 s window)"),
        "{}",
        l.detail
    );

    r.window.seconds = 600;
    let l = check(&r, "legs_sum");
    assert_eq!(l.ok, Some(true), "{}", l.detail);
    assert!(
        l.detail.contains("1.17% (1% + 1 s scrape / 600 s window)"),
        "{}",
        l.detail
    );
    set_gaps(&mut r, 0.012);
    let l = check(&r, "legs_sum");
    assert_eq!(l.ok, Some(false), "{}", l.detail);
}

/// Sync-posting, "What is measured": the `LWLock:WALWrite` share is read over the ledger's
/// backends together, `api-*` (A's pool) and `worker-*`, and not over the stack's other
/// connections. Neither name need exist.
#[test]
fn the_ledger_backends_aggregate_counts_api_and_workers() {
    use crate::profiling::sampler::{WaitCount, WaitTotals};
    let c = |name: &str, wait: Option<(&str, &str)>, count: u64| WaitCount {
        name: name.into(),
        state: Some("active".into()),
        wait_event_type: wait.map(|w| w.0.into()),
        wait_event: wait.map(|w| w.1.into()),
        count,
        share: 0.0,
    };
    let walwrite = Some(("LWLock", "WALWrite"));
    let t = WaitTotals {
        samples: 100,
        counts: vec![
            c("api-h-1", walwrite, 10),
            c("api-h-1", None, 10),
            c("worker-h-1", walwrite, 20),
            c("worker-h-1", None, 20),
            // 40 samples of the sweep, none of them WALWrite: it must not dilute the share
            c("sweep", Some(("Client", "ClientRead")), 40),
        ],
        ..WaitTotals::default()
    };
    let groups = wait_groups(&t, &sections::Hosts::new());
    let g = groups
        .iter()
        .find(|g| g.name == LEDGER_BACKENDS)
        .expect("the aggregate row");
    assert_eq!(g.samples, 60);
    let wal = g
        .rows
        .iter()
        .find(|r| r.wait_event.as_deref() == Some("WALWrite"))
        .unwrap();
    assert!(close(wal.share, 0.5), "{}", wal.share);
    assert!(
        g.rows
            .iter()
            .all(|r| r.wait_event.as_deref() != Some("ClientRead"))
    );
    // the sweep keeps its own row
    assert!(groups.iter().any(|g| g.name == "sweep"));
    // the workers alone give the aggregate too; no ledger backend, no row
    let only = WaitTotals {
        samples: 1,
        counts: vec![c("worker-h-1", walwrite, 1)],
        ..WaitTotals::default()
    };
    assert!(
        wait_groups(&only, &sections::Hosts::new())
            .iter()
            .any(|g| g.name == LEDGER_BACKENDS)
    );
    let none = WaitTotals {
        samples: 1,
        counts: vec![c("sweep", None, 1)],
        ..WaitTotals::default()
    };
    assert!(
        wait_groups(&none, &sections::Hosts::new())
            .iter()
            .all(|g| g.name != LEDGER_BACKENDS)
    );
}

/// Only the series without a `worker` label: what a run with no live worker records (sync-posting
/// A: the ledger's inner stages come from the api, and no worker runs).
fn without_workers(name: &str) -> Value {
    let mut v = fixture(name);
    let result = v["data"]["result"].as_array_mut().unwrap();
    result.retain(|r| r["metric"]["worker"].as_str().unwrap_or("").is_empty());
    v
}

/// Final review A, Minor 18: with no worker, the ledger's inner stages (recorded by the api
/// without a `worker` label) are still the workers' section's `inner` rows, and the
/// `inner_stages` check still sees them.
#[tokio::test]
async fn a_run_with_no_live_worker_keeps_the_apis_inner_stages() {
    let mut prom = canned();
    for (needle, file) in [
        ("hptp_worker_stage_seconds_count[", "worker_count.json"),
        ("hptp_worker_stage_seconds_sum[", "worker_sum.json"),
        ("hptp_worker_stage_seconds_bucket[", "worker_bucket.json"),
    ] {
        prom = prom.instant(needle, without_workers(file));
    }
    let r = build(
        Sources { prom: &prom },
        &run(),
        &results("passed", Value::Null),
    )
    .await;
    let cs = r
        .workers
        .taken()
        .unwrap_or_else(|| panic!("{:?}", r.workers));
    assert_eq!(cs.len(), 1, "{cs:?}");
    let c = &cs[0];
    assert!(c.workers.is_empty(), "{:?}", c.workers);
    let stages: Vec<&str> = c.inner.iter().map(|s| s.stage.as_str()).collect();
    for s in ["lock_command", "decide", "write", "commit"] {
        assert!(stages.contains(&s), "{s} in {stages:?}");
    }
    let decide = c.inner.iter().find(|s| s.stage == "decide").unwrap();
    assert_eq!(decide.count, 1000.0);
    assert!(decide.mean_s.is_some_and(|m| m > 0.0), "{decide:?}");
    let inner = r.checks.iter().find(|c| c.name == "inner_stages").unwrap();
    assert!(!inner.detail.contains("section is off"), "{}", inner.detail);
    assert!(inner.detail.contains("api"), "{}", inner.detail);
    let md = markdown::render(&r);
    let workers = &md[md.find("## Workers").unwrap()..md.find("## api").unwrap()];
    assert!(
        workers.contains("no workers on this mechanism"),
        "{workers}"
    );
    assert!(workers.contains("| decide |"), "{workers}");
}
