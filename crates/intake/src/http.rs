//! The command API: parse and check a command, run it through the [`DirectPath`] under a
//! deadline, and answer what it decided (`crate::answer`).
use crate::answer::{Answer, deadline_passed, invalid};
use crate::command::Command;
use crate::direct::{DirectPath, Pool};
use crate::handler::LedgerHandler;
use axum::extract::rejection::{JsonRejection, PathRejection};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use jiff::civil::Date;
use ledger::commands::{Kind, Posting};
use ledger::open::OpenAccount;
use rust_decimal::Decimal;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio_postgres::Client;
use uuid::Uuid;

/// What the service's routes share.
#[derive(Clone)]
pub struct Api {
    /// For commands: `API_DB_CONNECTIONS` exclusive connections, each with its statement cache
    /// (`PREPARED_STATEMENTS`), one request at a time on each (mechanism A).
    pub pool: Pool,
    /// For the operator endpoints, which need transactions: one connection, one at a time.
    pub operator: Arc<Mutex<Client>>,
    /// Decides the commands.
    pub handler: Arc<LedgerHandler>,
}

impl Api {
    /// The routes' state: `pool` for commands; `operator` for the operator endpoints.
    pub fn new(pool: Pool, operator: Client, handler: Arc<LedgerHandler>) -> Api {
        Api {
            pool,
            operator: Arc::new(Mutex::new(operator)),
            handler,
        }
    }
}

/// What the command routes share: the path, and the deadline for each request.
struct CommandState {
    path: Arc<DirectPath>,
    deadline: Duration,
}

/// The command API, for clients: open an account, deposit, withdraw. Every answer is JSON,
/// including the fallbacks for an unknown path and a wrong method. `path` runs each command
/// that passes the checks, and must answer within `deadline` or the client is told `unknown`
/// (`503`).
pub fn command_router(path: Arc<DirectPath>, deadline: Duration) -> Router {
    let router = Router::new()
        .route("/accounts", post(open))
        .route("/accounts/{id}/deposits", post(deposit))
        .route("/accounts/{id}/withdrawals", post(withdrawal))
        .fallback(no_route)
        .method_not_allowed_fallback(wrong_method)
        .with_state(Arc::new(CommandState { path, deadline }));
    time_requests(count_statuses(router))
}

async fn no_route() -> Response {
    problems(StatusCode::NOT_FOUND, vec!["no such route".into()])
}

async fn wrong_method() -> Response {
    problems(
        StatusCode::METHOD_NOT_ALLOWED,
        vec!["method not allowed".into()],
    )
}

/// Count every answer under `hptp_intake_requests_total{status}`, by its HTTP status code
/// (without a recorder installed this does nothing), and log every answer other than `200`,
/// `201`, `202` and `422` with its reasons: a `4xx` as a warning, a `5xx` as an error.
pub fn count_statuses(router: Router) -> Router {
    router.layer(axum::middleware::from_fn(
        async |req: axum::extract::Request, next: axum::middleware::Next| {
            let (method, path) = (req.method().clone(), req.uri().path().to_owned());
            let response = next.run(req).await;
            let status = response.status();
            if let Some(line) =
                answer_line(status, method.as_str(), &path, response.extensions().get())
            {
                if status.is_server_error() {
                    tracing::error!("{line}");
                } else {
                    tracing::warn!("{line}");
                }
            }
            metrics::counter!(
                "hptp_intake_requests_total",
                "status" => response.status().as_u16().to_string()
            )
            .increment(1);
            response
        },
    ))
}

/// Record every request's time, from the request in to the response out, under
/// `hptp_api_stage_seconds{stage="request"}` (without a recorder installed this does nothing).
pub fn time_requests(router: Router) -> Router {
    router.layer(axum::middleware::from_fn(
        async |req: axum::extract::Request, next: axum::middleware::Next| {
            let t0 = std::time::Instant::now();
            let response = next.run(req).await;
            stages::record(stages::API_STAGE, "request", t0.elapsed());
            response
        },
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OpenBody {
    txn_id: Uuid,
    transit_id: i32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PostBody {
    pub(crate) txn_id: Uuid,
    /// A decimal string only: a JSON number would pass through a binary float.
    #[serde(deserialize_with = "strict_amount")]
    pub(crate) amount: Decimal,
    pub(crate) value_date: Date,
}

/// An amount as digits, with at most 2 decimals after a point: `"10"`, `"10.5"`, `"10.50"`.
/// Not what `Decimal` would also take and round (`"1e2"`, `"1_000"`, `".5"`, 30 decimals,
/// more than 28 significant digits).
pub(crate) fn strict_amount<'de, D: Deserializer<'de>>(d: D) -> Result<Decimal, D::Error> {
    let s = String::deserialize(d)?;
    let (int, frac) = match s.split_once('.') {
        Some((i, f)) => (i, Some(f)),
        None => (s.as_str(), None),
    };
    let digits = |x: &str| !x.is_empty() && x.bytes().all(|b| b.is_ascii_digit());
    let significant = int.trim_start_matches('0').len() + frac.map_or(0, str::len);
    if !digits(int) || frac.is_some_and(|f| !digits(f) || f.len() > 2) || significant > 28 {
        return Err(D::Error::custom(format!(
            "amount {s:?}: digits, with at most 2 decimals after a point and at most 28 significant digits"
        )));
    }
    s.parse().map_err(D::Error::custom)
}

/// The reasons an answer gives, kept on the response for [`count_statuses`]'s log line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Problems(pub(crate) Vec<String>);

fn problems(status: StatusCode, problems: Vec<String>) -> Response {
    let mut r = (status, Json(json!({ "problems": problems }))).into_response();
    r.extensions_mut().insert(Problems(problems));
    r
}

/// The log line for an answer other than `200`, `201`, `202` and `422` (the answers that need no
/// attention): the request, the status and the reasons the answer gave, if any.
fn answer_line(
    status: StatusCode,
    method: &str,
    path: &str,
    problems: Option<&Problems>,
) -> Option<String> {
    if matches!(status.as_u16(), 200 | 201 | 202 | 422) {
        return None;
    }
    let mut line = format!("{method} {path} answered {}", status.as_u16());
    if let Some(Problems(p)) = problems.filter(|p| !p.0.is_empty()) {
        line.push_str(": ");
        line.push_str(&p.join("; "));
    }
    Some(line)
}

fn bad_json(e: JsonRejection) -> Answer {
    invalid(None, vec![e.body_text()])
}

fn bad_path(e: PathRejection) -> Answer {
    invalid(None, vec![e.body_text()])
}

/// Run a parsed command to its answer, and count it under `hptp_api_commands_total{kind,
/// status}` (`status` is the answer's label; the `400`s are counted too). A command with
/// problems is answered `400` without calling the path; one the path does not answer within the
/// deadline is answered `unknown`.
async fn run(
    state: &CommandState,
    kind: &'static str,
    parsed: Result<Command, Answer>,
) -> Response {
    let answer = match parsed {
        Err(a) => a,
        Ok(cmd) => {
            let problems = cmd.problems();
            if !problems.is_empty() {
                invalid(Some(cmd.txn_id()), problems)
            } else {
                match tokio::time::timeout(state.deadline, state.path.run(cmd.clone())).await {
                    Ok(a) => a,
                    Err(_) => deadline_passed(&cmd),
                }
            }
        }
    };
    metrics::counter!("hptp_api_commands_total", "kind" => kind, "status" => answer.label)
        .increment(1);
    answer.into_response()
}

async fn open(
    State(state): State<Arc<CommandState>>,
    body: Result<Json<OpenBody>, JsonRejection>,
) -> Response {
    let parsed = match body {
        Ok(Json(b)) => Ok(Command::Open(OpenAccount {
            txn_id: b.txn_id,
            transit_id: b.transit_id,
        })),
        Err(e) => Err(bad_json(e)),
    };
    run(&state, "open", parsed).await
}

async fn posting(
    state: &CommandState,
    id: Result<Path<i64>, PathRejection>,
    kind: Kind,
    body: Result<Json<PostBody>, JsonRejection>,
) -> Response {
    let name = kind.posting_type();
    let parsed = match (id, body) {
        (Err(e), _) => Err(bad_path(e)),
        (_, Err(e)) => Err(bad_json(e)),
        (Ok(Path(account_id)), Ok(Json(b))) => Ok(Command::Post(Posting {
            txn_id: b.txn_id,
            account_id,
            kind,
            amount: b.amount,
            value_date: b.value_date,
            // the day it is decided, not the day it arrived: the ledger sets it
            accepted_on: None,
        })),
    };
    run(state, name, parsed).await
}

async fn deposit(
    State(state): State<Arc<CommandState>>,
    id: Result<Path<i64>, PathRejection>,
    body: Result<Json<PostBody>, JsonRejection>,
) -> Response {
    posting(&state, id, Kind::Deposit, body).await
}

async fn withdrawal(
    State(state): State<Arc<CommandState>>,
    id: Result<Path<i64>, PathRejection>,
    body: Result<Json<PostBody>, JsonRejection>,
) -> Response {
    posting(&state, id, Kind::Withdrawal, body).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_answer_other_than_200_201_202_and_422_is_described_with_its_reasons() {
        for ok in [200, 201, 202, 422] {
            assert_eq!(
                answer_line(
                    StatusCode::from_u16(ok).unwrap(),
                    "POST",
                    "/accounts/1/deposits",
                    None
                ),
                None,
                "{ok}"
            );
        }
        assert_eq!(
            answer_line(
                StatusCode::CONFLICT,
                "POST",
                "/accounts/7/deposits",
                Some(&Problems(vec![
                    "txn_id x was used for a different command".into()
                ]))
            ),
            Some(
                "POST /accounts/7/deposits answered 409: txn_id x was used for a different command"
                    .into()
            )
        );
        for (status, line) in [
            (StatusCode::METHOD_NOT_ALLOWED, "GET /accounts answered 405"),
            (StatusCode::BAD_REQUEST, "GET /accounts answered 400"),
            (StatusCode::NOT_FOUND, "GET /accounts answered 404"),
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "GET /accounts answered 503",
            ),
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "GET /accounts answered 500",
            ),
        ] {
            assert_eq!(
                answer_line(status, "GET", "/accounts", None),
                Some(line.into())
            );
        }
    }
}
