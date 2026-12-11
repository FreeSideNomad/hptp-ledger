//! The answer contract (docs/design/sync-posting.md, Part 1): given a command and the ledger's
//! result, or a deadline that passed, the one function that says what the client is told.
//! Every mechanism that runs a command answers through [`answer`], so the status, the body and
//! the retry advice are the same whichever mechanism decided it.
use crate::command::Command;
use axum::Json;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use ledger::LedgerError;
use ledger::commands::Outcome;
use ledger::open::Opened;
use serde_json::{Value, json};
use uuid::Uuid;

/// `Retry-After` for an account under repair: a repair is an operator's job, so retries stay slow.
pub const REPAIR_RETRY_AFTER: u32 = 60;
/// `Retry-After` for an `unknown` the client can resend at once.
pub const UNKNOWN_RETRY_AFTER: u32 = 1;

/// The `status` values of the contract (and `invalid`, for a `400`, which has none in its body):
/// the label of `hptp_api_commands_total`.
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

/// The status, the body and the headers of an answer.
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
