//! The HTTP API: validate a command, queue it, answer `202 Accepted`. The account's event is
//! the result; nothing waits for it. The TSQ's operator endpoints are a separate router, so
//! they are never served to the clients that send commands.
use crate::command::Command;
use crate::db;
use crate::handler::LedgerHandler;
use crate::submit::{self, SubmitError};
use axum::extract::rejection::{JsonRejection, PathRejection};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use jiff::civil::Date;
use ledger::commands::{Kind, Posting};
use ledger::open::OpenAccount;
use ledger::prepared::Prepared;
use reliable_command::tsq::{self, CancelError};
use rust_decimal::Decimal;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Mutex;
use tokio_postgres::Client;
use uuid::Uuid;

/// What the routes share.
#[derive(Clone)]
pub struct Api {
    /// For submissions: `API_DB_CONNECTIONS` connections (8 by default), each of which
    /// tokio-postgres pipelines concurrent queries on, handed out round-robin by [`Api::next`].
    pub dbs: Arc<[Client]>,
    /// Each of `dbs`'s statement cache (`PREPARED_STATEMENTS`), by the same index.
    pub prepared: Arc<[Prepared]>,
    /// The round-robin's counter.
    next: Arc<AtomicUsize>,
    /// For the operator endpoints, which need transactions: one connection, one at a time.
    pub operator: Arc<Mutex<Client>>,
    /// Records what a cancel means.
    pub handler: Arc<LedgerHandler>,
}

impl Api {
    /// The routes' state: `dbs` for submissions (at least one), each with a new statement
    /// cache that is on when `prepared_statements` is; `operator` for the operator endpoints.
    pub fn new(
        dbs: Vec<Client>,
        prepared_statements: bool,
        operator: Client,
        handler: Arc<LedgerHandler>,
    ) -> Api {
        assert!(
            !dbs.is_empty(),
            "the api needs a connection for submissions"
        );
        let prepared = dbs
            .iter()
            .map(|_| Prepared::new(prepared_statements))
            .collect();
        Api {
            dbs: dbs.into(),
            prepared,
            next: Arc::default(),
            operator: Arc::new(Mutex::new(operator)),
            handler,
        }
    }

    /// The connection for the next submission, with its statement cache: each in turn.
    pub fn next(&self) -> (&Client, &Prepared) {
        let i = round_robin(&self.next, self.dbs.len());
        (&self.dbs[i], &self.prepared[i])
    }
}

/// The next of `n` in turn: 0, 1, .., n - 1, 0, ..; `next` counts the calls.
pub fn round_robin(next: &AtomicUsize, n: usize) -> usize {
    next.fetch_add(1, Ordering::Relaxed) % n
}

/// The command API, for clients: open an account, deposit, withdraw.
pub fn command_router(api: Api) -> Router {
    let router = Router::new()
        .route("/accounts", post(open))
        .route("/accounts/{id}/deposits", post(deposit))
        .route("/accounts/{id}/withdrawals", post(withdrawal))
        .with_state(api);
    time_requests(count_statuses(router))
}

/// Count every answer under `hptp_intake_requests_total{status}`, by its HTTP status code
/// (without a recorder installed this does nothing), and log every answer other than `202`
/// with its reasons: a `4xx` as a warning, a `5xx` as an error.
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

/// The operator API: list, retry and cancel TSQ entries. A cancel publishes a rejection for
/// a customer's command, so this is served only to operators: on its own listener or behind
/// authentication (plan 4), never next to [`command_router`].
pub fn operator_router(api: Api) -> Router {
    Router::new()
        .route("/tsq", get(tsq_list))
        .route("/tsq/{id}/retry", post(tsq_retry))
        .route("/tsq/{id}/cancel", post(tsq_cancel))
        .with_state(api)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OpenBody {
    txn_id: Uuid,
    transit_id: i32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PostBody {
    txn_id: Uuid,
    /// A decimal string only: a JSON number would pass through a binary float.
    #[serde(deserialize_with = "strict_amount")]
    amount: Decimal,
    value_date: Date,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CancelBody {
    note: String,
}

/// An amount as digits, with at most 2 decimals after a point: `"10"`, `"10.5"`, `"10.50"`.
/// Not what `Decimal` would also take and round (`"1e2"`, `"1_000"`, `".5"`, 30 decimals,
/// more than 28 significant digits).
fn strict_amount<'de, D: Deserializer<'de>>(d: D) -> Result<Decimal, D::Error> {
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
struct Problems(Vec<String>);

fn problems(status: StatusCode, problems: Vec<String>) -> Response {
    let mut r = (status, Json(json!({ "problems": problems }))).into_response();
    r.extensions_mut().insert(Problems(problems));
    r
}

/// The log line for an answer other than `202`: the request, the status and the reasons the
/// answer gave, if any. `None` for a `202`.
fn answer_line(
    status: StatusCode,
    method: &str,
    path: &str,
    problems: Option<&Problems>,
) -> Option<String> {
    if status == StatusCode::ACCEPTED {
        return None;
    }
    let mut line = format!("{method} {path} answered {}", status.as_u16());
    if let Some(Problems(p)) = problems.filter(|p| !p.0.is_empty()) {
        line.push_str(": ");
        line.push_str(&p.join("; "));
    }
    Some(line)
}

fn bad_json(e: JsonRejection) -> Response {
    problems(StatusCode::BAD_REQUEST, vec![e.body_text()])
}

fn bad_path(e: PathRejection) -> Response {
    problems(StatusCode::BAD_REQUEST, vec![e.body_text()])
}

fn internal(e: impl std::fmt::Display) -> Response {
    tracing::error!("database: {e}");
    problems(
        StatusCode::INTERNAL_SERVER_ERROR,
        vec!["database error".into()],
    )
}

async fn submit(api: &Api, cmd: Command) -> Response {
    let (db, prepared) = api.next();
    match submit::submit_with(db, prepared, api.handler.clock, &cmd).await {
        Ok(_) => (
            StatusCode::ACCEPTED,
            Json(json!({ "txn_id": cmd.txn_id() })),
        )
            .into_response(),
        Err(SubmitError::Invalid(p)) => problems(StatusCode::BAD_REQUEST, p),
        Err(SubmitError::UnknownAccount(id)) => {
            problems(StatusCode::NOT_FOUND, vec![format!("no account {id}")])
        }
        Err(SubmitError::UnknownTransit(id)) => {
            problems(StatusCode::NOT_FOUND, vec![format!("no transit {id}")])
        }
        Err(SubmitError::Conflict(txn_id)) => problems(
            StatusCode::CONFLICT,
            vec![format!("txn_id {txn_id} was used for a different command")],
        ),
        Err(SubmitError::Db(e)) => internal(e),
        Err(SubmitError::Clock(e)) => {
            tracing::error!("clock or time zone: {e}");
            problems(
                StatusCode::INTERNAL_SERVER_ERROR,
                vec!["clock or time zone error".into()],
            )
        }
    }
}

async fn open(State(api): State<Api>, body: Result<Json<OpenBody>, JsonRejection>) -> Response {
    match body {
        Ok(Json(b)) => {
            let cmd = Command::Open(OpenAccount {
                txn_id: b.txn_id,
                transit_id: b.transit_id,
            });
            submit(&api, cmd).await
        }
        Err(e) => bad_json(e),
    }
}

async fn posting(
    api: &Api,
    id: Result<Path<i64>, PathRejection>,
    kind: Kind,
    body: Result<Json<PostBody>, JsonRejection>,
) -> Response {
    let account_id = match id {
        Ok(Path(id)) => id,
        Err(e) => return bad_path(e),
    };
    match body {
        Ok(Json(b)) => {
            let cmd = Command::Post(Posting {
                txn_id: b.txn_id,
                account_id,
                kind,
                amount: b.amount,
                value_date: b.value_date,
                // the intake sets the day it was accepted
                accepted_on: None,
            });
            submit(api, cmd).await
        }
        Err(e) => bad_json(e),
    }
}

async fn deposit(
    State(api): State<Api>,
    id: Result<Path<i64>, PathRejection>,
    body: Result<Json<PostBody>, JsonRejection>,
) -> Response {
    posting(&api, id, Kind::Deposit, body).await
}

async fn withdrawal(
    State(api): State<Api>,
    id: Result<Path<i64>, PathRejection>,
    body: Result<Json<PostBody>, JsonRejection>,
) -> Response {
    posting(&api, id, Kind::Withdrawal, body).await
}

/// On the operator connection, so a long list never delays submissions.
async fn tsq_list(State(api): State<Api>) -> Response {
    let c = api.operator.lock().await;
    match tsq::list(&*c, &db::queue()).await {
        Ok(items) => Json(items).into_response(),
        Err(e) => internal(e),
    }
}

fn no_entry(id: i64) -> Response {
    problems(
        StatusCode::NOT_FOUND,
        vec![format!("no open TSQ entry {id}")],
    )
}

async fn tsq_retry(State(api): State<Api>, id: Result<Path<i64>, PathRejection>) -> Response {
    let id = match id {
        Ok(Path(id)) => id,
        Err(e) => return bad_path(e),
    };
    let mut c = api.operator.lock().await;
    match tsq::retry(&mut c, &db::queue(), id).await {
        Ok(true) => StatusCode::ACCEPTED.into_response(),
        Ok(false) => no_entry(id),
        Err(e) => internal(e),
    }
}

async fn tsq_cancel(
    State(api): State<Api>,
    id: Result<Path<i64>, PathRejection>,
    body: Result<Json<CancelBody>, JsonRejection>,
) -> Response {
    let id = match id {
        Ok(Path(id)) => id,
        Err(e) => return bad_path(e),
    };
    let note = match body {
        Ok(Json(b)) => b.note,
        Err(e) => return bad_json(e),
    };
    let mut c = api.operator.lock().await;
    match tsq::cancel(&mut c, &db::queue(), id, &note, &*api.handler).await {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => no_entry(id),
        Err(CancelError::Handler(m)) => {
            problems(StatusCode::CONFLICT, vec![format!("could not cancel: {m}")])
        }
        Err(CancelError::Db(e)) => internal(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_answer_other_than_202_is_described_with_its_reasons() {
        assert_eq!(
            answer_line(StatusCode::ACCEPTED, "POST", "/accounts/1/deposits", None),
            None
        );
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
        // an answer axum gives itself (no route, wrong method) has no reasons
        assert_eq!(
            answer_line(StatusCode::METHOD_NOT_ALLOWED, "GET", "/accounts", None),
            Some("GET /accounts answered 405".into())
        );
    }
}
