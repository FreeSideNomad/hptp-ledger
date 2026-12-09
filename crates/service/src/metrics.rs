//! Prometheus metrics: the recorder with the histogram's buckets, and `GET /metrics` on its own
//! listener. Installed from the binary's `main` only, so in-process users of the library (tests,
//! the harness) run without a recorder and the counters do nothing.
use axum::Router;
use axum::routing::get;
use metrics_exporter_prometheus::{
    Matcher, PrometheusBuilder, PrometheusHandle, PrometheusRecorder,
};
use std::net::SocketAddr;

pub const INTAKE_REQUESTS: &str = "hptp_intake_requests_total";
pub const WORKER_COMMANDS: &str = "hptp_worker_commands_total";
pub const WORKER_HANDLE_SECONDS: &str = "hptp_worker_handle_seconds";
pub const ROLLS: &str = "hptp_rolls_total";

/// The only label names any metric may carry: no id (account, transit, transaction) is ever one.
pub const LABELS: [&str; 5] = ["worker", "status", "outcome", "collection", "by"];

/// The handle-time histogram's upper bounds, in seconds: 0.5 ms to 5 s.
pub const BUCKETS: [f64; 13] = [
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
];

/// How often the recorder's upkeep runs.
pub const UPKEEP_EVERY: std::time::Duration = std::time::Duration::from_secs(5);

/// A recorder (not installed) and the handle that renders it.
pub fn recorder() -> (PrometheusRecorder, PrometheusHandle) {
    let recorder = PrometheusBuilder::new()
        .set_buckets_for_metric(Matcher::Full(WORKER_HANDLE_SECONDS.into()), &BUCKETS)
        .expect("the buckets are not empty")
        .build_recorder();
    let handle = recorder.handle();
    (recorder, handle)
}

/// With `addr`, install the global recorder and serve `GET /metrics` there, on a task of the
/// current runtime; `None` installs nothing. An address that cannot be bound is an error.
pub async fn install(addr: Option<SocketAddr>) -> Result<(), String> {
    let Some(addr) = addr else { return Ok(()) };
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| format!("bind METRICS_ADDR {addr}: {e}"))?;
    let (recorder, handle) = recorder();
    ::metrics::set_global_recorder(recorder).map_err(|e| format!("metrics recorder: {e}"))?;
    // The recorder's histograms keep their samples until drained: with nothing scraping, they
    // would grow without bound.
    let upkeep = handle.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(UPKEEP_EVERY);
        loop {
            tick.tick().await;
            upkeep.run_upkeep();
        }
    });
    let app = Router::new().route("/metrics", get(move || async move { handle.render() }));
    tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, app).await {
            tracing::error!("metrics: {e}");
        }
    });
    Ok(())
}

/// The label names in rendered Prometheus text that are not in [`LABELS`] (`le` and `quantile`,
/// which the format itself adds, are allowed).
pub fn unexpected_label_names(text: &str) -> Vec<String> {
    let mut bad = Vec::new();
    for line in text.lines().filter(|l| !l.starts_with('#')) {
        let (Some(open), Some(close)) = (line.find('{'), line.rfind('}')) else {
            continue;
        };
        for pair in line[open + 1..close].split(',') {
            let name = pair.split('=').next().unwrap_or("").trim();
            if !name.is_empty()
                && name != "le"
                && name != "quantile"
                && !LABELS.contains(&name)
                && !bad.iter().any(|b| b == name)
            {
                bad.push(name.to_string());
            }
        }
    }
    bad
}

/// The label values in rendered Prometheus text that are outside their lists: `outcome` one of
/// ok, rejected, transient, permanent; `by` command or catch_up; `status` a three-digit code;
/// `worker` a positive integer. Each is `name=value`.
pub fn unexpected_label_values(text: &str) -> Vec<String> {
    let mut bad = Vec::new();
    for line in text.lines().filter(|l| !l.starts_with('#')) {
        let (Some(open), Some(close)) = (line.find('{'), line.rfind('}')) else {
            continue;
        };
        for pair in line[open + 1..close].split(',') {
            let Some((name, value)) = pair.split_once('=') else {
                continue;
            };
            let value = value.trim_matches('"');
            let fine = match name.trim() {
                "outcome" => ["ok", "rejected", "transient", "permanent"].contains(&value),
                "by" => ["command", "catch_up"].contains(&value),
                "status" => value.len() == 3 && value.bytes().all(|b| b.is_ascii_digit()),
                "worker" => value.parse::<u32>().is_ok_and(|n| n > 0),
                _ => true,
            };
            if !fine {
                bad.push(format!("{}={value}", name.trim()));
            }
        }
    }
    bad
}
