//! The batch metrics' names (spec, "Metrics"). No ids in labels: `status`, `reason`, `cause`
//! and `state` take the closed lists in `telemetry`.
pub const LINES: &str = "hptp_batch_lines_total";
pub const FAILED_LINES: &str = "hptp_batch_failed_lines_total";
pub const GROUP_COMMANDS: &str = "hptp_batch_group_commands";
pub const GROUP_SECONDS: &str = "hptp_batch_group_seconds";
pub const LOCK_RETRIES: &str = "hptp_batch_lock_retries_total";
pub const PARTITION_SECONDS: &str = "hptp_batch_partition_seconds";
pub const PASS_RESTARTS: &str = "hptp_batch_pass_restarts_total";
pub const WORKER_RESTARTS: &str = "hptp_batch_worker_restarts_total";
pub const PARTITION_STALLED: &str = "hptp_batch_partition_stalled_seconds";
pub const BATCHES: &str = "hptp_batches";
pub const PARTITIONS_OPEN: &str = "hptp_batch_partitions_open";
pub const PARTITIONS_PARKED: &str = "hptp_batch_partitions_parked";

/// Count one decided line.
pub fn line(status: &'static str, reason: Option<&'static str>) {
    metrics::counter!(LINES, "status" => status).increment(1);
    if let Some(r) = reason {
        metrics::counter!(FAILED_LINES, "reason" => r).increment(1);
    }
}
