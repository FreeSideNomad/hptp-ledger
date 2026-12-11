//! Prometheus metrics for the binaries: the recorder, and `GET /metrics` on its own listener.
//! Installed from a binary's `main` only, so in-process users of a library (tests, the harness)
//! run without a recorder and the counters do nothing. `ledger` and `intake` use the `metrics`
//! facade alone; the consumer configs (archiver, gl, readstore, recon) call `addr_from`, so they
//! depend on this crate. With the `pprof` feature, `GET /debug/pprof/profile` (a CPU flame graph)
//! is also served when `PPROF=1`: diagnostic-only and opt-in (see [`pprof`]).
#[cfg(feature = "pprof")]
pub mod pprof;

use axum::Router;
use axum::routing::get;
use metrics_exporter_prometheus::{
    Matcher, PrometheusBuilder, PrometheusHandle, PrometheusRecorder,
};
use std::net::SocketAddr;

/// The only label names any metric may carry: no id (account, transit, transaction) is ever one.
/// Recon's are bounded enums too: `cause` (what holds a day), `object` (which of its objects),
/// `store` (which store a query read), `source` and `kind` (a discrepancy's check and kind).
/// So are batch intake's: `reason` (why a line failed), `cause` (why a pass ended abnormally)
/// and `state` (a batch's).
pub const LABELS: [&str; 13] = [
    "worker",
    "status",
    "outcome",
    "collection",
    "by",
    "stage",
    "cause",
    "object",
    "store",
    "source",
    "kind",
    "reason",
    "state",
];

/// A batch line's `status` (`hptp_batch_lines_total`).
pub const LINE_STATUSES: [&str; 5] = [
    "accepted",
    "rejected",
    "txn_id_conflict",
    "not_found",
    "failed",
];

/// A failed batch line's `reason` (`hptp_batch_failed_lines_total`).
pub const FAIL_REASONS: [&str; 6] = [
    "account_under_repair",
    "lock_contention",
    "engine",
    "time_zone",
    "db",
    "earlier_line_failed",
];

/// Why a batch pass ended abnormally: `cause` on `hptp_batch_pass_restarts_total`.
pub const PASS_CAUSES: [&str; 2] = ["global", "panic"];

/// A batch's `state` (`hptp_batches`).
pub const BATCH_STATES: [&str; 3] = ["queued", "finished", "expired"];

/// The values `kind` may take: the command, in `hptp_api_commands_total`.
pub const KINDS: [&str; 3] = ["open", "deposit", "withdrawal"];

/// The words `status` may take besides a three-digit HTTP code: the `status` of an api answer
/// (docs/design/sync-posting.md, "Answers"), in `hptp_api_commands_total`; `invalid` for a
/// `400`; and `queued`, which only the base's queueing path answers.
pub const ANSWER_STATUSES: [&str; 9] = [
    "opened",
    "accepted",
    "rejected",
    "txn_id_conflict",
    "not_found",
    "account_under_repair",
    "unknown",
    "invalid",
    "queued",
];

/// The values `collection` may take.
pub const COLLECTIONS: [&str; 4] = ["accounts", "postings", "rejections", "position_history"];

/// The values recon's `cause` may take: what holds a day.
pub const CAUSES: [&str; 4] = [
    "ledger_day_end",
    "readstore_pending",
    "gl_manifest",
    "error",
];

/// The values recon's `object` may take: which of a day's objects.
pub const OBJECTS: [&str; 3] = ["day-end", "checks-readstore", "checks-gl"];

/// The values recon's `store` may take: which store a query read.
pub const STORES: [&str; 3] = ["ledger", "readstore", "gl"];

/// The values recon's `source` may take: which check found a discrepancy.
pub const SOURCES: [&str; 2] = ["readstore", "gl"];

/// The values recon's `kind` may take: what the discrepancy is.
pub const RECON_KINDS: [&str; 7] = [
    "position",
    "posting",
    "unknown_account",
    "gl",
    "missing_account",
    "damaged",
    "rules",
];

/// How often the recorder's upkeep runs.
pub const UPKEEP_EVERY: std::time::Duration = std::time::Duration::from_secs(5);

/// Which histograms get which upper bounds.
pub type Buckets<'a> = (Matcher, &'a [f64]);

/// A recorder (not installed) and the handle that renders it. Every recorder gives each
/// `*_stage_seconds` histogram the stage buckets and each `*_bytes` histogram the byte buckets
/// (without them a histogram renders as a summary); each of `buckets` adds its own.
pub fn recorder(buckets: &[Buckets]) -> (PrometheusRecorder, PrometheusHandle) {
    let mut builder = PrometheusBuilder::new()
        .set_buckets_for_metric(
            Matcher::Suffix("_stage_seconds".into()),
            stages::STAGE_BUCKETS,
        )
        .expect("the buckets are not empty")
        .set_buckets_for_metric(Matcher::Suffix("_bytes".into()), stages::BYTES_BUCKETS)
        .expect("the buckets are not empty");
    for (matcher, bounds) in buckets {
        builder = builder
            .set_buckets_for_metric(matcher.clone(), bounds)
            .expect("the buckets are not empty");
    }
    let recorder = builder.build_recorder();
    let handle = recorder.handle();
    (recorder, handle)
}

/// With `addr`, install the global recorder and serve `GET /metrics` there, on a task of the
/// current runtime; `None` installs nothing. An address that cannot be bound is an error.
pub async fn install(addr: Option<SocketAddr>, buckets: &[Buckets<'_>]) -> Result<(), String> {
    let Some(addr) = addr else { return Ok(()) };
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| format!("bind METRICS_ADDR {addr}: {e}"))?;
    install_on(listener, buckets)
}

/// As [`install`], on a listener the caller has bound.
pub fn install_on(
    listener: tokio::net::TcpListener,
    buckets: &[Buckets<'_>],
) -> Result<(), String> {
    let (recorder, handle) = recorder(buckets);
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
    // Diagnostic-only and opt-in: `PPROF=1` is read once, here; with the feature off the route
    // does not exist.
    #[cfg(feature = "pprof")]
    let app = app.merge(pprof::router(pprof::pprof_enabled(
        std::env::var("PPROF").ok().as_deref(),
    )));
    tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, app).await {
            tracing::error!("metrics: {e}");
        }
    });
    Ok(())
}

/// `METRICS_ADDR` as the binaries read it: unset or empty is no endpoint, a bad value is an
/// error naming the variable.
pub fn addr_from(value: Option<String>) -> Result<Option<SocketAddr>, String> {
    match value.filter(|v| !v.is_empty()) {
        None => Ok(None),
        Some(v) => v
            .parse()
            .map(Some)
            .map_err(|e| format!("METRICS_ADDR={v:?}: {e}")),
    }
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
/// ok, rejected, transient, permanent; `by` command or catch_up; `stage` one of
/// [`stages::STAGES`]; `status` a three-digit code or one of [`ANSWER_STATUSES`]; `kind` one of
/// [`RECON_KINDS`] on a metric named `hptp_recon_*` (recon's discrepancies), else one of
/// [`KINDS`] (the api's commands);
/// `worker` a positive integer; `collection` one of [`COLLECTIONS`]; recon's `cause`, `object`,
/// `store` and `source` one of [`CAUSES`], [`OBJECTS`], [`STORES`] and [`SOURCES`]. On a metric
/// named `hptp_batch*` (batch intake's), `status` is one of [`LINE_STATUSES`] and `cause` one of
/// [`PASS_CAUSES`]; `reason` is one of [`FAIL_REASONS`] and `state` one of [`BATCH_STATES`].
/// Each is `name=value`.
pub fn unexpected_label_values(text: &str) -> Vec<String> {
    let mut bad = Vec::new();
    for line in text.lines().filter(|l| !l.starts_with('#')) {
        let (Some(open), Some(close)) = (line.find('{'), line.rfind('}')) else {
            continue;
        };
        let kinds: &[&str] = if line[..open].starts_with("hptp_recon_") {
            &RECON_KINDS
        } else {
            &KINDS
        };
        let batch = line[..open].starts_with("hptp_batch");
        let causes: &[&str] = if batch { &PASS_CAUSES } else { &CAUSES };
        for pair in line[open + 1..close].split(',') {
            let Some((name, value)) = pair.split_once('=') else {
                continue;
            };
            let value = value.trim_matches('"');
            let fine = match name.trim() {
                "outcome" => ["ok", "rejected", "transient", "permanent"].contains(&value),
                "by" => ["command", "catch_up"].contains(&value),
                "stage" => stages::STAGES.contains(&value),
                "collection" => COLLECTIONS.contains(&value),
                "status" if batch => LINE_STATUSES.contains(&value),
                "status" => {
                    (value.len() == 3 && value.bytes().all(|b| b.is_ascii_digit()))
                        || ANSWER_STATUSES.contains(&value)
                }
                "kind" => kinds.contains(&value),
                "worker" => value.parse::<u32>().is_ok_and(|n| n > 0),
                "cause" => causes.contains(&value),
                "reason" => FAIL_REASONS.contains(&value),
                "state" => BATCH_STATES.contains(&value),
                "object" => OBJECTS.contains(&value),
                "store" => STORES.contains(&value),
                "source" => SOURCES.contains(&value),
                _ => true,
            };
            if !fine {
                bad.push(format!("{}={value}", name.trim()));
            }
        }
    }
    bad
}
