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

/// `hptp_batch_group_commands`'s upper bounds: lines per group (`BATCH_GROUP` is at most 50).
pub const GROUP_COMMANDS_BUCKETS: [f64; 6] = [1.0, 2.0, 5.0, 10.0, 20.0, 50.0];

/// `hptp_batch_partition_seconds`'s upper bounds, in seconds: 1 s to 2 h.
pub const PARTITION_SECONDS_BUCKETS: [f64; 9] =
    [1.0, 5.0, 15.0, 60.0, 300.0, 900.0, 1800.0, 3600.0, 7200.0];

/// Every histogram's buckets: the handle time, and the batch group and partition histograms.
fn buckets() -> [(Matcher, &'static [f64]); 4] {
    use intake::batch::metrics as b;
    [
        (Matcher::Full(WORKER_HANDLE_SECONDS.into()), &BUCKETS),
        (
            Matcher::Full(b::GROUP_COMMANDS.into()),
            &GROUP_COMMANDS_BUCKETS,
        ),
        (Matcher::Full(b::GROUP_SECONDS.into()), &BUCKETS),
        (
            Matcher::Full(b::PARTITION_SECONDS.into()),
            &PARTITION_SECONDS_BUCKETS,
        ),
    ]
}

/// A recorder (not installed) and the handle that renders it.
pub fn recorder() -> (PrometheusRecorder, PrometheusHandle) {
    telemetry::recorder(&buckets())
}

/// With `addr`, install the global recorder and serve `GET /metrics` there; `None` installs
/// nothing. An address that cannot be bound is an error.
pub async fn install(addr: Option<SocketAddr>) -> Result<(), String> {
    telemetry::install(addr, &buckets()).await
}

/// As [`install`], on a listener the caller has bound (the binary, to print its address).
pub fn install_on(listener: TcpListener) -> Result<(), String> {
    telemetry::install_on(listener, &buckets())
}
