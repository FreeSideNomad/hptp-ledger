//! The batch metrics' names (spec, "Metrics"). No ids in labels: `status`, `reason`, `cause`
//! and `state` take the closed lists in `telemetry`.
pub const LINES: &str = "hptp_batch_lines_total";
/// Lines loaded by a new upload (counted once its load commits; a resend's 200 loads nothing).
pub const LINES_UPLOADED: &str = "hptp_batch_lines_uploaded_total";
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
/// The process's batch workers (`BATCH_WORKERS`): the UI's busy share divides by it.
pub const WORKERS: &str = "hptp_batch_workers";
/// The batch rate cap (`BATCH_MAX_LINES_PER_S`), 0 when off.
pub const MAX_LINES_PER_S: &str = "hptp_batch_max_lines_per_s";

/// Count one decided line.
pub fn line(status: &'static str, reason: Option<&'static str>) {
    metrics::counter!(LINES, "status" => status).increment(1);
    if let Some(r) = reason {
        metrics::counter!(FAILED_LINES, "reason" => r).increment(1);
    }
}

/// Count a new upload's lines, after its load commits.
pub fn uploaded(lines: i64) {
    metrics::counter!(LINES_UPLOADED).increment(u64::try_from(lines).unwrap_or(0));
}
