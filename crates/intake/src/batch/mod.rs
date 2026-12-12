//! Batch intake (docs/design/batch-intake.md): files of postings, uploaded, stored in
//! `batch_line`, and decided in groups in the background by the batch workers.
pub mod http;
pub mod line;
pub mod load;
pub mod metrics;
pub mod monitor;
pub mod pace;
pub mod park;
pub mod pass;
pub mod read;
pub mod retention;
pub mod spool;
pub mod worker;

use ledger::LedgerError;
use ledger::commands::Outcome;
use serde_json::{Value, json};

/// The partitions of a batch: an account always maps to the same one.
pub const PARTITIONS: i16 = 64;

/// `crc32c(account_id as 8 little-endian bytes) mod 64`.
pub fn partition(account_id: i64) -> i16 {
    (crc32c::crc32c(&account_id.to_le_bytes()) % PARTITIONS as u32) as i16
}

/// A partition's FIFO group in the `batch` queue: its messages run one at a time, in order.
pub fn fifo_group(partition: i16) -> String {
    format!("batch:{partition}")
}

/// An upload's limits (`BATCH_MAX_LINES`, `BATCH_MAX_BYTES`, `BATCH_MAX_LINE_BYTES`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub max_lines: u64,
    pub max_bytes: u64,
    /// A line's bytes, without its newline.
    pub max_line_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            max_lines: 1_000_000,
            max_bytes: 256 * 1024 * 1024,
            max_line_bytes: 4 * 1024,
        }
    }
}

/// Why a line was not decided under its batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FailReason {
    AccountUnderRepair,
    LockContention,
    Engine,
    TimeZone,
    Db,
    EarlierLineFailed,
}

impl FailReason {
    pub const ALL: [FailReason; 6] = [
        FailReason::AccountUnderRepair,
        FailReason::LockContention,
        FailReason::Engine,
        FailReason::TimeZone,
        FailReason::Db,
        FailReason::EarlierLineFailed,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            FailReason::AccountUnderRepair => "account_under_repair",
            FailReason::LockContention => "lock_contention",
            FailReason::Engine => "engine",
            FailReason::TimeZone => "time_zone",
            FailReason::Db => "db",
            FailReason::EarlierLineFailed => "earlier_line_failed",
        }
    }
}

/// A line's `status` values.
pub const STATUSES: [&str; 5] = [
    "accepted",
    "rejected",
    "txn_id_conflict",
    "not_found",
    "failed",
];

/// A line's result: its `status` column and its `result` column.
#[derive(Debug, Clone, PartialEq)]
pub enum LineResult {
    Accepted {
        booking_date: jiff::civil::Date,
        value_date: jiff::civil::Date,
        version: i64,
    },
    Rejected {
        reason: String,
        rule: String,
        version: i64,
    },
    TxnIdConflict,
    NotFound,
    Failed(FailReason),
}

impl LineResult {
    /// A ledger outcome; an account under repair is `failed (account_under_repair)`.
    pub fn from_outcome(o: Outcome) -> LineResult {
        match o {
            Outcome::Accepted {
                booking_date,
                value_date,
                version,
            } => LineResult::Accepted {
                booking_date,
                value_date,
                version,
            },
            Outcome::Rejected {
                reason,
                rule,
                version,
            } => LineResult::Rejected {
                reason,
                rule,
                version,
            },
            Outcome::UnderRepair { .. } => LineResult::Failed(FailReason::AccountUnderRepair),
        }
    }

    pub fn status(&self) -> &'static str {
        match self {
            LineResult::Accepted { .. } => "accepted",
            LineResult::Rejected { .. } => "rejected",
            LineResult::TxnIdConflict => "txn_id_conflict",
            LineResult::NotFound => "not_found",
            LineResult::Failed(_) => "failed",
        }
    }

    /// The `result` column: the status's fields, without the status.
    pub fn result_json(&self) -> Value {
        match self {
            LineResult::Accepted {
                booking_date,
                value_date,
                version,
            } => json!({
                "booking_date": booking_date.to_string(),
                "value_date": value_date.to_string(),
                "version": version,
            }),
            LineResult::Rejected {
                reason,
                rule,
                version,
            } => json!({"reason": reason, "rule": rule, "version": version}),
            LineResult::TxnIdConflict | LineResult::NotFound => json!({}),
            LineResult::Failed(r) => json!({"reason": r.as_str()}),
        }
    }
}

/// What an error inside a line's savepoint means (spec, step 4's table).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    /// Retried, with the lock budget.
    Lock,
    /// The line fails, and its account's later lines with it.
    Line(FailReason),
    /// The group is lost and the pass ends abnormally: one failed pass for the partition.
    Global,
}

/// The class of a ledger error. `Conflict` and `NotFound` are results, never passed here. A
/// lost connection (`is_closed()`: every request on a dead connection gets `Error::closed()`)
/// is global; any other `Db` error goes by its SQLSTATE.
pub fn class(e: &LedgerError) -> Class {
    match e {
        LedgerError::Engine(_) => Class::Line(FailReason::Engine),
        LedgerError::TimeZone(_) => Class::Line(FailReason::TimeZone),
        LedgerError::Clock(_) => Class::Global,
        LedgerError::Db(e) if e.is_closed() => Class::Global,
        LedgerError::Db(e) => class_of_code(e.code().map(|c| c.code())),
        LedgerError::NotFound(_) | LedgerError::Conflict(_) => Class::Line(FailReason::Db),
    }
}

/// The class of a SQLSTATE. None (a client-side error on a live connection: a row count, a
/// conversion) is a line error, "any `Db` error not in another class"; `class` has already
/// taken a lost connection as global.
pub fn class_of_code(code: Option<&str>) -> Class {
    let Some(code) = code else {
        return Class::Line(FailReason::Db);
    };
    match code {
        "55P03" | "40P01" | "40001" => Class::Lock,
        _ if code.starts_with("08")
            || code.starts_with("53")
            || code.starts_with("57P")
            || code == "57014"
            || code.starts_with("58") =>
        {
            Class::Global
        }
        _ => Class::Line(FailReason::Db),
    }
}
