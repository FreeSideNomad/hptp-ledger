//! The query API (account UI spec, D1): the account views and the dry-runs, on a listener of
//! their own (`QUERY_ADDR`), never beside the command API. Every request reads in one
//! `REPEATABLE READ READ ONLY` transaction on the api's one query connection, which is opened
//! read-only, and rolls it back; the engine work of a dry-run runs afterwards, off the
//! connection, at most [`DRY_RUNS`] at a time. Nothing here writes or takes a lock.
use crate::command::Command;
use crate::handler::LedgerHandler;
use crate::http::PostBody;
use axum::extract::rejection::{JsonRejection, PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use jiff::civil::Date;
use ledger::LedgerError;
use ledger::commands::{Kind, Posting, REQUEST_WINDOW_DAYS};
use ledger::forecast::{self, FORECAST_MAX_DAYS};
use ledger::preview;
use ledger::query::{self, Filter, Status};
use ledger::view::ViewError;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, Semaphore};
use tokio_postgres::{Client, IsolationLevel, Transaction};

/// How many previews and forecasts compute at once, per api.
pub const DRY_RUNS: usize = 2;

/// How long a dry-run waits for its turn before it is answered `503`.
pub const DRY_RUN_WAIT: Duration = Duration::from_secs(5);

/// Opens the query connection: read-only, with a statement timeout.
pub type ConnectQuery =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<Client, String>> + Send>> + Send + Sync>;

/// What the query routes share.
#[derive(Clone)]
pub struct QueryApi {
    handler: Arc<LedgerHandler>,
    connect: ConnectQuery,
    /// The query connection, opened on first use and again after it is lost.
    conn: Arc<Mutex<Option<Client>>>,
    dry_runs: Arc<Semaphore>,
    /// The permits `dry_runs` started with, for the busy answer.
    dry_runs_total: usize,
    scan: i64,
}

impl QueryApi {
    pub fn new(handler: Arc<LedgerHandler>, connect: ConnectQuery) -> QueryApi {
        QueryApi::with(handler, connect, DRY_RUNS, query::SCAN)
    }

    /// [`QueryApi::new`] with `dry_runs` permits and pages of `scan` ids (tests).
    pub fn with(
        handler: Arc<LedgerHandler>,
        connect: ConnectQuery,
        dry_runs: usize,
        scan: i64,
    ) -> QueryApi {
        QueryApi {
            handler,
            connect,
            conn: Arc::new(Mutex::new(None)),
            dry_runs: Arc::new(Semaphore::new(dry_runs)),
            dry_runs_total: dry_runs,
            scan,
        }
    }

    /// Run `f` in a read-only transaction on the query connection, then roll it back. A
    /// connection found closed is replaced first; one lost during `f` is dropped, so the next
    /// request opens another.
    async fn read<T>(
        &self,
        f: impl AsyncFnOnce(&Transaction<'_>) -> Result<T, ViewError>,
    ) -> Result<T, ViewError> {
        let mut guard = self.conn.lock().await;
        if guard.as_ref().is_none_or(|c| c.is_closed()) {
            *guard = None;
            let c = (self.connect)()
                .await
                .map_err(|e| ViewError::Unavailable(format!("database: {e}")))?;
            *guard = Some(c);
        }
        let c = guard.as_mut().expect("opened above");
        let result = async {
            let tx = c
                .build_transaction()
                .isolation_level(IsolationLevel::RepeatableRead)
                .read_only(true)
                .start()
                .await?;
            let r = f(&tx).await;
            // nothing was written; a failed rollback is a lost connection, handled below
            let _ = tx.rollback().await;
            r
        }
        .await;
        if c.is_closed() {
            *guard = None;
        }
        result
    }

    /// Run `f`, the engine work of a dry-run, on the blocking pool once a permit is free.
    async fn compute<T: Send + 'static>(
        &self,
        permit: tokio::sync::OwnedSemaphorePermit,
        f: impl FnOnce(&LedgerHandler) -> Result<T, ViewError> + Send + 'static,
    ) -> Result<T, ViewError> {
        let handler = self.handler.clone();
        let joined = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            f(&handler)
        })
        .await;
        joined.map_err(|e| ViewError::Ledger(LedgerError::Engine(format!("dry-run: {e}"))))?
    }

    async fn permit(&self) -> Result<tokio::sync::OwnedSemaphorePermit, Response> {
        let n = self.dry_runs_total;
        match tokio::time::timeout(DRY_RUN_WAIT, self.dry_runs.clone().acquire_owned()).await {
            Ok(Ok(p)) => Ok(p),
            _ => Err(problems(
                StatusCode::SERVICE_UNAVAILABLE,
                vec![format!(
                    "{n} previews or forecasts are running; try again shortly"
                )],
            )),
        }
    }
}

/// The query API's routes. Every answer is JSON; errors are `{"problems": [...]}`.
pub fn query_router(api: QueryApi) -> Router {
    Router::new()
        .route("/accounts", get(list))
        .route("/accounts/{id}", get(detail))
        .route("/accounts/{id}/postings", get(postings))
        .route("/accounts/{id}/deposits/preview", post(preview_deposit))
        .route(
            "/accounts/{id}/withdrawals/preview",
            post(preview_withdrawal),
        )
        .route("/accounts/{id}/forecast", get(forecast))
        .route("/product", get(product))
        .fallback(async || problems(StatusCode::NOT_FOUND, vec!["no such route".into()]))
        .method_not_allowed_fallback(async || {
            problems(
                StatusCode::METHOD_NOT_ALLOWED,
                vec!["method not allowed".into()],
            )
        })
        .with_state(api)
}

fn problems(status: StatusCode, problems: Vec<String>) -> Response {
    (status, Json(json!({ "problems": problems }))).into_response()
}

fn bad(e: impl std::fmt::Display) -> Response {
    problems(StatusCode::BAD_REQUEST, vec![e.to_string()])
}

fn answer<T: Serialize>(r: Result<T, ViewError>) -> Response {
    match r {
        Ok(v) => Json(v).into_response(),
        Err(e) => error(e),
    }
}

fn error(e: ViewError) -> Response {
    let status = match &e {
        ViewError::NotFound(_) => StatusCode::NOT_FOUND,
        ViewError::Conflict(_) => StatusCode::CONFLICT,
        ViewError::Invalid(_) => StatusCode::BAD_REQUEST,
        ViewError::Unavailable(_) | ViewError::Ledger(LedgerError::Clock(_)) => {
            StatusCode::SERVICE_UNAVAILABLE
        }
        ViewError::Ledger(_) => {
            tracing::error!("query: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    };
    problems(status, vec![e.to_string()])
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListParams {
    after: Option<i64>,
    from: Option<i64>,
    version: Option<i32>,
    status: Option<Status>,
    limit: Option<i64>,
}

async fn list(
    State(api): State<QueryApi>,
    q: Result<Query<ListParams>, QueryRejection>,
) -> Response {
    let Query(q) = match q {
        Ok(q) => q,
        Err(e) => return bad(e.body_text()),
    };
    let f = Filter {
        after: q.after,
        from: q.from,
        version: q.version,
        status: q.status,
        limit: q.limit.unwrap_or(50),
    };
    let rt = &api.handler.rt;
    let scan = api.scan;
    answer(
        api.read(async |tx| query::list(tx, rt, &f, scan).await)
            .await,
    )
}

fn account_id(id: Result<Path<i64>, PathRejection>) -> Result<i64, Response> {
    match id {
        Ok(Path(id)) if id > 0 => Ok(id),
        Ok(Path(id)) => Err(bad(format!("account {id}: must be positive"))),
        Err(e) => Err(bad(e.body_text())),
    }
}

async fn detail(State(api): State<QueryApi>, id: Result<Path<i64>, PathRejection>) -> Response {
    let id = match account_id(id) {
        Ok(id) => id,
        Err(r) => return r,
    };
    let h = &api.handler;
    answer(
        api.read(async |tx| query::detail(tx, &h.rt, h.clock, id).await)
            .await,
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PostingsParams {
    before: Option<i64>,
    limit: Option<i64>,
}

async fn postings(
    State(api): State<QueryApi>,
    id: Result<Path<i64>, PathRejection>,
    q: Result<Query<PostingsParams>, QueryRejection>,
) -> Response {
    let id = match account_id(id) {
        Ok(id) => id,
        Err(r) => return r,
    };
    let Query(q) = match q {
        Ok(q) => q,
        Err(e) => return bad(e.body_text()),
    };
    let rt = &api.handler.rt;
    let limit = q.limit.unwrap_or(50);
    answer(
        api.read(async |tx| query::postings(tx, rt, id, q.before, limit).await)
            .await,
    )
}

async fn preview_deposit(
    State(api): State<QueryApi>,
    id: Result<Path<i64>, PathRejection>,
    body: Result<Json<PostBody>, JsonRejection>,
) -> Response {
    preview_posting(api, id, Kind::Deposit, body).await
}

async fn preview_withdrawal(
    State(api): State<QueryApi>,
    id: Result<Path<i64>, PathRejection>,
    body: Result<Json<PostBody>, JsonRejection>,
) -> Response {
    preview_posting(api, id, Kind::Withdrawal, body).await
}

/// The commit's own parsing and checks, then the preview: a request the commit would answer
/// `400` is answered `400` here too.
async fn preview_posting(
    api: QueryApi,
    id: Result<Path<i64>, PathRejection>,
    kind: Kind,
    body: Result<Json<PostBody>, JsonRejection>,
) -> Response {
    let account_id = match id {
        Ok(Path(id)) => id,
        Err(e) => return bad(e.body_text()),
    };
    let b = match body {
        Ok(Json(b)) => b,
        Err(e) => return bad(e.body_text()),
    };
    let cmd = Posting {
        txn_id: b.txn_id,
        account_id,
        kind,
        amount: b.amount,
        value_date: b.value_date,
        accepted_on: None,
    };
    let p = Command::Post(cmd.clone()).problems();
    if !p.is_empty() {
        return problems(StatusCode::BAD_REQUEST, p);
    }
    let permit = match api.permit().await {
        Ok(p) => p,
        Err(r) => return r,
    };
    let h = &api.handler;
    let read = match api
        .read(async |tx| preview::read(tx, &h.rt, h.clock, &cmd).await)
        .await
    {
        Ok(r) => r,
        Err(e) => return error(e),
    };
    answer(
        api.compute(permit, move |h| preview::compute(&h.rt, read, &cmd))
            .await,
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ForecastParams {
    to: Date,
}

async fn forecast(
    State(api): State<QueryApi>,
    id: Result<Path<i64>, PathRejection>,
    q: Result<Query<ForecastParams>, QueryRejection>,
) -> Response {
    let id = match account_id(id) {
        Ok(id) => id,
        Err(r) => return r,
    };
    let Query(q) = match q {
        Ok(q) => q,
        Err(e) => return bad(e.body_text()),
    };
    let permit = match api.permit().await {
        Ok(p) => p,
        Err(r) => return r,
    };
    let rt = &api.handler.rt;
    let read = match api
        .read(async |tx| forecast::read(tx, rt, id, q.to).await)
        .await
    {
        Ok(r) => r,
        Err(e) => return error(e),
    };
    answer(
        api.compute(permit, move |h| forecast::compute(&h.rt, read))
            .await,
    )
}

/// The deployed product, as the engine reads it, with the ledger's own limits.
async fn product(State(api): State<QueryApi>) -> Response {
    let rt = &api.handler.rt;
    match ledger::product::fingerprint(rt) {
        Ok(fingerprint) => Json(json!({
            "product": rt.product(),
            "fingerprint": fingerprint,
            "request_window_days": REQUEST_WINDOW_DAYS,
            "forecast_max_days": FORECAST_MAX_DAYS,
        }))
        .into_response(),
        Err(e) => error(e.into()),
    }
}
