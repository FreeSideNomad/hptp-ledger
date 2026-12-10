//! Prometheus metrics: the recorder with the histogram's buckets, and `GET /metrics` on its own
//! listener (both in the `telemetry` crate, shared with the consumers). Installed from the
//! binary's `main` only, so in-process users of the library (tests, the harness) run without a
//! recorder and the counters do nothing.
use metrics_exporter_prometheus::{Matcher, PrometheusHandle, PrometheusRecorder};
use std::net::SocketAddr;
use tokio::net::TcpListener;

pub use telemetry::{LABELS, UPKEEP_EVERY, unexpected_label_names, unexpected_label_values};

pub const INTAKE_REQUESTS: &str = "hptp_intake_requests_total";
pub const WORKER_COMMANDS: &str = "hptp_worker_commands_total";
pub const WORKER_HANDLE_SECONDS: &str = "hptp_worker_handle_seconds";
pub const ROLLS: &str = "hptp_rolls_total";

/// The handle-time histogram's upper bounds, in seconds: 0.5 ms to 5 s.
pub const BUCKETS: [f64; 13] = [
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
];

/// A recorder (not installed) and the handle that renders it.
pub fn recorder() -> (PrometheusRecorder, PrometheusHandle) {
    telemetry::recorder(&[(Matcher::Full(WORKER_HANDLE_SECONDS.into()), &BUCKETS)])
}

/// With `addr`, install the global recorder and serve `GET /metrics` there; `None` installs
/// nothing. An address that cannot be bound is an error.
pub async fn install(addr: Option<SocketAddr>) -> Result<(), String> {
    telemetry::install(
        addr,
        &[(Matcher::Full(WORKER_HANDLE_SECONDS.into()), &BUCKETS)],
    )
    .await
}

/// As [`install`], on a listener the caller has bound (the binary, to print its address).
pub fn install_on(listener: TcpListener) -> Result<(), String> {
    telemetry::install_on(
        listener,
        &[(Matcher::Full(WORKER_HANDLE_SECONDS.into()), &BUCKETS)],
    )
}
