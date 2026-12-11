//! The answer contract (docs/design/sync-posting.md, Part 1): given a command and the ledger's
//! result, or a deadline that passed, the one function that says what the client is told.
//! Every mechanism that runs a command answers through [`answer`], so the status, the body and
//! the retry advice are the same whichever mechanism decided it.
use crate::command::Command;
use axum::Json;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use ledger::LedgerError;
use ledger::commands::{self, Outcome};
use ledger::open::Opened;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

/// `Retry-After` for an account under repair: a repair is an operator's job, so retries stay slow.
pub const REPAIR_RETRY_AFTER: u32 = 60;
/// `Retry-After` for an `unknown` the client can resend at once.
pub const UNKNOWN_RETRY_AFTER: u32 = 1;

/// The `status` values of the contract (and `invalid`, for a `400`, which has none in its body):
/// the closed list [`WireAnswer`] maps back from, and the label of `hptp_api_commands_total`.
pub const LABELS: [&str; 8] = [
    "opened",
    "accepted",
    "rejected",
    "txn_id_conflict",
    "not_found",
    "account_under_repair",
    "unknown",
    "invalid",
];

/// What the ledger decided: an opening's result or a posting's outcome. Both are what
/// `command_outcome` stores, so an identical resend decides the same value.
#[derive(Debug, Clone, PartialEq)]
pub enum Decided {
    Opened(Opened),
    Posting(Outcome),
}

/// The status, the body and the headers of an answer. Not serde (`StatusCode` has none, and a
/// `&'static str` cannot be read from a borrowed payload): [`WireAnswer`] is its wire form.
#[derive(Debug, Clone, PartialEq)]
pub struct Answer {
    pub status: StatusCode,
    pub body: Value,
    /// `Retry-After`, in seconds.
    pub retry_after: Option<u32>,
    /// The contract's `status` value, or `invalid`: one of [`LABELS`].
    pub label: &'static str,
}

impl IntoResponse for Answer {
    fn into_response(self) -> Response {
        let problems: Vec<String> = self.body["problems"]
            .as_array()
            .map(|p| {
                p.iter()
                    .filter_map(|s| s.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();
        let location = (self.status == StatusCode::CREATED)
            .then(|| self.body["account_id"].as_i64())
            .flatten()
            .and_then(|id| HeaderValue::from_str(&format!("/accounts/{id}")).ok());
        let mut r = (self.status, Json(self.body)).into_response();
        if let Some(l) = location {
            r.headers_mut().insert(header::LOCATION, l);
        }
        if let Some(secs) = self.retry_after {
            r.headers_mut().insert(header::RETRY_AFTER, secs.into());
        }
        // for the request log's line (`http::count_statuses`)
        r.extensions_mut().insert(crate::http::Problems(problems));
        r
    }
}

fn with_problems(
    cmd: &Command,
    status: StatusCode,
    label: &'static str,
    retry_after: Option<u32>,
    problem: String,
) -> Answer {
    Answer {
        status,
        body: json!({ "txn_id": cmd.txn_id(), "status": label, "problems": [problem] }),
        retry_after,
        label,
    }
}

fn unknown(cmd: &Command, retry: bool, problem: &str) -> Answer {
    let (status, retry_after) = if retry {
        (StatusCode::SERVICE_UNAVAILABLE, Some(UNKNOWN_RETRY_AFTER))
    } else {
        (StatusCode::INTERNAL_SERVER_ERROR, None)
    };
    with_problems(cmd, status, "unknown", retry_after, problem.into())
}

/// The answer for `cmd` given the ledger's `result`.
pub fn answer(cmd: &Command, result: Result<Decided, LedgerError>) -> Answer {
    let txn_id = cmd.txn_id();
    match result {
        Ok(Decided::Opened(o)) => Answer {
            status: StatusCode::CREATED,
            body: json!({
                "txn_id": txn_id, "status": "opened",
                "account_id": o.account_id, "opened_on": o.opened_on,
            }),
            retry_after: None,
            label: "opened",
        },
        Ok(Decided::Posting(Outcome::Accepted {
            booking_date,
            value_date,
            version,
        })) => Answer {
            status: StatusCode::OK,
            body: json!({
                "txn_id": txn_id, "status": "accepted",
                "booking_date": booking_date, "value_date": value_date, "version": version,
            }),
            retry_after: None,
            label: "accepted",
        },
        Ok(Decided::Posting(Outcome::Rejected {
            reason,
            rule,
            version,
        })) => Answer {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            body: json!({
                "txn_id": txn_id, "status": "rejected",
                "reason": reason, "rule": rule, "version": version,
            }),
            retry_after: None,
            label: "rejected",
        },
        Ok(Decided::Posting(Outcome::UnderRepair { day })) => Answer {
            status: StatusCode::SERVICE_UNAVAILABLE,
            body: json!({ "txn_id": txn_id, "status": "account_under_repair", "day": day }),
            retry_after: Some(REPAIR_RETRY_AFTER),
            label: "account_under_repair",
        },
        Err(LedgerError::Conflict(_)) => with_problems(
            cmd,
            StatusCode::CONFLICT,
            "txn_id_conflict",
            None,
            format!("txn_id {txn_id} was used for a different command"),
        ),
        Err(LedgerError::NotFound(what)) => with_problems(
            cmd,
            StatusCode::NOT_FOUND,
            "not_found",
            None,
            format!("no {what}"),
        ),
        Err(LedgerError::Db(e)) => {
            tracing::error!("database: {e}");
            unknown(cmd, reliable_command::is_transient(&e), "database error")
        }
        Err(e @ LedgerError::Clock(_)) => {
            tracing::error!("{e}");
            unknown(cmd, true, "clock error")
        }
        Err(e @ LedgerError::TimeZone(_)) => {
            tracing::error!("{e}");
            unknown(cmd, false, "time zone error")
        }
        Err(e @ LedgerError::Engine(_)) => {
            tracing::error!("{e}");
            unknown(cmd, false, "engine error")
        }
    }
}

/// The answer when the deadline passed before the command's answer: it may or may not have
/// run, and the client sends it again.
pub fn deadline_passed(cmd: &Command) -> Answer {
    unknown(
        cmd,
        true,
        "the deadline passed before the command was answered; it may or may not have run, send it again with the same txn_id",
    )
}

/// `400`: the request is not a valid command. Nothing is recorded. `txn_id` is there when the
/// body was read far enough to have one.
pub fn invalid(txn_id: Option<Uuid>, problems: Vec<String>) -> Answer {
    let mut body = json!({ "problems": problems });
    if let Some(t) = txn_id {
        body["txn_id"] = json!(t);
    }
    Answer {
        status: StatusCode::BAD_REQUEST,
        body,
        retry_after: None,
        label: "invalid",
    }
}

/// An [`Answer`] as it travels (B's notification): the label is a string, the status a number.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireAnswer {
    pub status: u16,
    pub label: String,
    pub retry_after: Option<u32>,
    pub body: Value,
}

impl From<&Answer> for WireAnswer {
    fn from(a: &Answer) -> Self {
        WireAnswer {
            status: a.status.as_u16(),
            label: a.label.to_string(),
            retry_after: a.retry_after,
            body: a.body.clone(),
        }
    }
}

/// Why a [`WireAnswer`] is not an answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireError {
    /// The label is not one of [`LABELS`].
    UnknownLabel(String),
    /// The status is not an HTTP status.
    BadStatus(u16),
}

impl std::fmt::Display for WireError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WireError::UnknownLabel(l) => write!(f, "unknown answer label {l:?}"),
            WireError::BadStatus(s) => write!(f, "{s} is not an HTTP status"),
        }
    }
}

impl std::error::Error for WireError {}

impl TryFrom<WireAnswer> for Answer {
    type Error = WireError;

    fn try_from(w: WireAnswer) -> Result<Self, WireError> {
        let label = LABELS
            .iter()
            .copied()
            .find(|l| *l == w.label)
            .ok_or_else(|| WireError::UnknownLabel(w.label.clone()))?;
        let status = StatusCode::from_u16(w.status).map_err(|_| WireError::BadStatus(w.status))?;
        Ok(Answer {
            status,
            body: w.body,
            retry_after: w.retry_after,
            label,
        })
    }
}

/// SHA-256 of the command's canonical JSON, with its object keys sorted at every level, so the
/// bytes do not depend on serde_json's `preserve_order` feature. The canonical form is the
/// ledger's (`commands::canonical` for a posting: the amount normalised, no `accepted_on`; the
/// opening itself for an opening), so the same command has the same key however it was sent.
/// Notifications carry it as hex.
pub fn command_key(cmd: &Command) -> [u8; 32] {
    let canonical = match cmd {
        Command::Open(o) => serde_json::to_value(o).expect("a command serialises"),
        Command::Post(p) => commands::canonical(p),
    };
    let mut text = String::new();
    write_sorted(&canonical, &mut text);
    Sha256::digest(text.as_bytes())
        .as_slice()
        .try_into()
        .expect("sha256 is 32 bytes")
}

/// `v` as compact JSON with the keys of every object in order.
fn write_sorted(v: &Value, out: &mut String) {
    match v {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            out.push('{');
            for (i, k) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(k).expect("a string serialises"));
                out.push(':');
                write_sorted(&map[k.as_str()], out);
            }
            out.push('}');
        }
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_sorted(item, out);
            }
            out.push(']');
        }
        scalar => out.push_str(&scalar.to_string()),
    }
}
