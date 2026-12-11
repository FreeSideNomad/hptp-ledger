//! The HTTP API: parse and check a command, hand it to a [`CommandPath`] under a deadline, and
//! answer what the path says (`crate::answer`). The base's path, [`QueuePath`], queues the
//! command and answers `202 Accepted`, or answers a stored outcome; the account's event is the
//! result. The TSQ's operator endpoints are a separate router, so they are never served to the
//! clients that send commands.
use crate::answer::{Answer, answer, deadline_passed, invalid};
use crate::command::Command;
use crate::db;
use crate::handler::LedgerHandler;
use crate::submit::{self, Checked, SubmitError};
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
use std::time::Duration;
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

/// How a command is run to its answer. The handlers parse and check the command, call `run`
/// under the deadline and count the answer; the path does the rest, through
/// [`crate::answer::answer`] for every ledger result. The base's path is [`QueuePath`].
pub trait CommandPath: Send + Sync + 'static {
    fn run(&self, cmd: Command) -> impl Future<Output = Answer> + Send;
}

/// The base's path: check the command, then queue it and answer `202`, or answer the stored
/// outcome of an identical command that ran. The mechanism branches replace it.
pub struct QueuePath {
    api: Api,
}

impl QueuePath {
    pub fn new(api: Api) -> QueuePath {
        QueuePath { api }
    }
}

/// The base's answer to a command it queued. Not part of the contract's closed list of
/// statuses: only the base answers it, and the mechanism branches never do.
pub const QUEUED: &str = "queued";

impl CommandPath for QueuePath {
    async fn run(&self, cmd: Command) -> Answer {
        let (db, prepared) = self.api.next();
        let result = match submit::check_with(db, prepared, &cmd).await {
            Ok(Checked::Stored(decided)) => Ok(decided),
            Ok(Checked::New) => match submit::send_with(db, &cmd).await {
                Ok(_) => {
                    return Answer {
                        status: StatusCode::ACCEPTED,
                        body: json!({ "txn_id": cmd.txn_id() }),
                        retry_after: None,
                        label: QUEUED,
                    };
                }
                Err(e) => Err(e.into_ledger()),
            },
            Err(SubmitError::Invalid(p)) => return invalid(Some(cmd.txn_id()), p),
            Err(e) => Err(e.into_ledger()),
        };
        answer(&cmd, result)
    }
}

/// What the command routes share: the path, and the deadline for each request.
struct CommandState<P> {
    path: Arc<P>,
    deadline: Duration,
}

/// The command API, for clients: open an account, deposit, withdraw. Every answer is JSON,
/// including the fallbacks for an unknown path and a wrong method. `path` runs each command
/// that passes the checks, and must answer within `deadline` or the client is told `unknown`
/// (`503`). `api` is the candidates' paths' state (the base's [`QueuePath`] holds its own).
pub fn command_router<P: CommandPath>(_api: Api, path: Arc<P>, deadline: Duration) -> Router {
    let router = Router::new()
        .route("/accounts", post(open::<P>))
        .route("/accounts/{id}/deposits", post(deposit::<P>))
        .route("/accounts/{id}/withdrawals", post(withdrawal::<P>))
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

fn internal(e: impl std::fmt::Display) -> Response {
    tracing::error!("database: {e}");
    problems(
        StatusCode::INTERNAL_SERVER_ERROR,
        vec!["database error".into()],
    )
}

/// Run a parsed command to its answer, and count it under `hptp_api_commands_total{kind,
/// status}` (`status` is the answer's label; the `400`s are counted too). A command with
/// problems is answered `400` without calling the path; one the path does not answer within the
/// deadline is answered `unknown`.
async fn run<P: CommandPath>(
    state: &CommandState<P>,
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

async fn open<P: CommandPath>(
    State(state): State<Arc<CommandState<P>>>,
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

async fn posting<P: CommandPath>(
    state: &CommandState<P>,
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

async fn deposit<P: CommandPath>(
    State(state): State<Arc<CommandState<P>>>,
    id: Result<Path<i64>, PathRejection>,
    body: Result<Json<PostBody>, JsonRejection>,
) -> Response {
    posting(&state, id, Kind::Deposit, body).await
}

async fn withdrawal<P: CommandPath>(
    State(state): State<Arc<CommandState<P>>>,
    id: Result<Path<i64>, PathRejection>,
    body: Result<Json<PostBody>, JsonRejection>,
) -> Response {
    posting(&state, id, Kind::Withdrawal, body).await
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
        Err(e) => return bad_path(e).into_response(),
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
        Err(e) => return bad_path(e).into_response(),
    };
    let note = match body {
        Ok(Json(b)) => b.note,
        Err(e) => return bad_json(e).into_response(),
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
