//! Stage names, histogram buckets, recording helpers and event stamps for the profiling
//! metrics. Dependency-light on purpose (`metrics` and `jiff` only), so `ledger`, `intake` and
//! the consumers can all use it.
use std::time::Duration;

mod event;
#[cfg(feature = "kafka")]
pub mod kafka;
pub use event::record_durable;

/// Every stage value any `*_stage_seconds` histogram may carry (the closed list; the union of
/// the profiling spec's tables, once each).
pub const STAGES: &[&str] = &[
    // api
    "request",
    "prepare",
    "execute",
    "send",
    // worker, outer
    "read",
    "handle",
    "ack",
    "tsq_unread",
    "read_empty",
    "idle",
    "reconnect",
    "queue_wait",
    // worker, inner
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
    // sweep (`roll` above)
    "catch_up",
    // event legs (`queue_wait` above)
    "ledger_to_kafka",
    "kafka_to_consumer",
    "receive_to_durable",
    "accept_to_applied",
    // GL (`commit` above)
    "wait",
    "gather",
    "apply",
    "store",
    "write_days",
    // read store (`apply`, `write` above)
    "mongo",
    "event",
    "load",
    "repair",
    "store_offset",
    // archiver
    "batch_open",
    "put",
    // recon (`handle`, `write` above)
    "ledger_read",
    "check",
    "audit",
    "checkpoint",
    "settle",
    "day",
];

pub const API_STAGE: &str = "hptp_api_stage_seconds";
pub const WORKER_STAGE: &str = "hptp_worker_stage_seconds";
pub const SWEEP_STAGE: &str = "hptp_sweep_stage_seconds";
pub const EVENT_STAGE: &str = "hptp_event_stage_seconds";
pub const GL_STAGE: &str = "hptp_gl_stage_seconds";
pub const READSTORE_STAGE: &str = "hptp_readstore_stage_seconds";
pub const ARCHIVER_STAGE: &str = "hptp_archiver_stage_seconds";
pub const RECON_STAGE: &str = "hptp_recon_stage_seconds";
pub const READSTORE_DOCUMENT_BYTES: &str = "hptp_readstore_document_bytes";

/// Upper bounds, in seconds, of every `*_stage_seconds` histogram: 0.1 ms to 3,600 s.
pub const STAGE_BUCKETS: &[f64] = &[
    0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5,
    5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1200.0, 1800.0, 3600.0,
];

/// Upper bounds, in bytes, of every `*_bytes` histogram: 1 KiB to 4 MiB.
pub const BYTES_BUCKETS: &[f64] = &[
    1024.0, 4096.0, 16384.0, 65536.0, 262144.0, 1048576.0, 4194304.0,
];

/// Record `d` seconds under `stage` in the histogram `name`.
pub fn record(name: &'static str, stage: &'static str, d: Duration) {
    metrics::histogram!(name, "stage" => stage).record(d.as_secs_f64());
}

/// As [`record`], for a worker's histogram: adds the `worker` label.
pub fn record_worker(name: &'static str, worker: u32, stage: &'static str, d: Duration) {
    metrics::histogram!(name, "worker" => worker.to_string(), "stage" => stage)
        .record(d.as_secs_f64());
}

/// The header carrying `accepted_at`.
pub const ACCEPTED_AT_HEADER: &str = "hptp-accepted-at";
/// The header carrying `handled_at`.
pub const HANDLED_AT_HEADER: &str = "hptp-handled-at";

/// An event's stamps, in microseconds since the epoch. A missing stamp is `None`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct EventStamps {
    pub accepted_us: Option<i64>,
    pub handled_us: Option<i64>,
    pub log_append_us: Option<i64>,
}

/// The five legs of an event, in microseconds. The first four add up to `accept_to_applied`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Legs {
    pub queue_wait: i64,
    pub ledger_to_kafka: i64,
    pub kafka_to_consumer: i64,
    pub receive_to_durable: i64,
    pub accept_to_applied: i64,
}

impl Legs {
    /// `(stage, microseconds)` for each leg.
    pub fn all(&self) -> [(&'static str, i64); 5] {
        [
            ("queue_wait", self.queue_wait),
            ("ledger_to_kafka", self.ledger_to_kafka),
            ("kafka_to_consumer", self.kafka_to_consumer),
            ("receive_to_durable", self.receive_to_durable),
            ("accept_to_applied", self.accept_to_applied),
        ]
    }

    /// Record the five legs in `hptp_event_stage_seconds` (a negative leg, from clock skew,
    /// records as zero).
    pub fn record(&self) {
        for (stage, us) in self.all() {
            record(EVENT_STAGE, stage, Duration::from_micros(us.max(0) as u64));
        }
    }
}

/// A stamp header's value: an RFC 3339 timestamp (Debezium's `ZonedTimestamp`) or a decimal
/// integer of microseconds since the epoch. Empty, `null`, unparseable or 0 is no stamp.
fn parse_stamp(raw: &[u8]) -> Option<i64> {
    let s = std::str::from_utf8(raw).ok()?.trim().trim_matches('"');
    if s.is_empty() || s.eq_ignore_ascii_case("null") {
        return None;
    }
    let us = if s.bytes().all(|b| b.is_ascii_digit()) {
        s.parse::<i64>().ok()?
    } else {
        let ts: jiff::Timestamp = s.parse().ok()?;
        ts.as_microsecond()
    };
    (us != 0).then_some(us)
}

impl EventStamps {
    /// Read the stamps from a record's headers and its `LogAppendTime` in milliseconds.
    pub fn from_headers(headers: &[(&str, Option<&[u8]>)], log_append_ms: i64) -> Self {
        let find = |name: &str| {
            headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .and_then(|(_, v)| v.and_then(parse_stamp))
        };
        EventStamps {
            accepted_us: find(ACCEPTED_AT_HEADER),
            handled_us: find(HANDLED_AT_HEADER),
            log_append_us: (log_append_ms > 0).then(|| log_append_ms.saturating_mul(1000)),
        }
    }

    /// The five legs, in integer microseconds, when all three stamps are present.
    /// `received` and `durable` are microseconds since the epoch.
    pub fn legs(&self, received: i64, durable: i64) -> Option<Legs> {
        let (a, h, l) = (self.accepted_us?, self.handled_us?, self.log_append_us?);
        Some(Legs {
            queue_wait: h - a,
            ledger_to_kafka: l - h,
            kafka_to_consumer: received - l,
            receive_to_durable: durable - received,
            accept_to_applied: durable - a,
        })
    }
}
