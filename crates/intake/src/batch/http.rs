//! The batch API (spec, "The API"): `PUT /batches/{batch_id}`, `GET /batches/{batch_id}` and
//! `/results` on the command listener; the operator's list and resume on the operator listener.
use crate::batch::load::{self, Committed, Loaded};
use crate::batch::park::{self, Resume};
use crate::batch::spool::{self, Spooler, UploadError};
use crate::batch::{Limits, PARTITIONS, metrics, read};
use crate::direct::{Lease, Pool};
use axum::body::Body;
use axum::extract::rejection::PathRejection;
use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use ledger::clock::Clock;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use uuid::Uuid;

/// `Retry-After` while `BATCH_MAX_UPLOADS` uploads run.
pub const BUSY_RETRY_AFTER: u32 = 5;

/// The longest an upload waits for a connection; past it, `503` with `Retry-After`
/// [`BUSY_RETRY_AFTER`].
pub const CONNECTION_WAIT: Duration = Duration::from_secs(5);

/// What the batch routes share.
#[derive(Clone)]
pub struct BatchApi {
    /// `BATCH_UPLOAD_CONNECTIONS` connections, never mechanism A's pool.
    pub pool: Pool,
    /// The reads' and the resume's own connections: an upload holds an upload connection for
    /// its whole load (a long `COPY`), and a read must not wait behind it.
    pub reads: Pool,
    spooler: Arc<Spooler>,
    limits: Limits,
    uploads: Arc<Semaphore>,
    max_uploads: usize,
    deadline: Duration,
    clock: Clock,
}

impl BatchApi {
    pub fn new(
        pool: Pool,
        reads: Pool,
        spooler: Arc<Spooler>,
        limits: Limits,
        max_uploads: usize,
        deadline: Duration,
        clock: Clock,
    ) -> BatchApi {
        BatchApi {
            pool,
            reads,
            spooler,
            limits,
            uploads: Arc::new(Semaphore::new(max_uploads)),
            max_uploads,
            deadline,
            clock,
        }
    }

    pub fn spool_dir(&self) -> &std::path::Path {
        self.spooler.dir()
    }
}

/// The batch routes of the command API.
pub fn router(api: BatchApi) -> Router {
    Router::new()
        .route("/batches/{batch_id}", put(upload).get(get_status))
        .route("/batches/{batch_id}/results", get(get_results))
        .with_state(api)
}

/// The operator's list and resume (behind the operator token, `service::operator`).
pub fn operator_router(api: BatchApi) -> Router {
    Router::new()
        .route("/batches", get(get_list))
        .route(
            "/batches/{batch_id}/partitions/{partition}/resume",
            post(post_resume),
        )
        .with_state(api)
}

fn problems(status: StatusCode, problems: Vec<String>) -> Response {
    (status, Json(json!({ "problems": problems }))).into_response()
}

fn committed_body(c: &Committed) -> serde_json::Value {
    json!({"batch_id": c.batch_id, "lines": c.lines, "uploaded_at": c.uploaded_at.to_string()})
}

/// `200` for the same file, `409` for another.
fn already(c: &Committed, sha256: [u8; 32]) -> Response {
    if c.sha256 == sha256 {
        (StatusCode::OK, Json(committed_body(c))).into_response()
    } else {
        (
            StatusCode::CONFLICT,
            Json(json!({"batch_id": c.batch_id, "status": "batch_id_conflict"})),
        )
            .into_response()
    }
}

fn upload_error(e: UploadError) -> Response {
    match e {
        UploadError::Invalid(p) => problems(StatusCode::BAD_REQUEST, p),
        UploadError::TooLarge(m) => problems(StatusCode::PAYLOAD_TOO_LARGE, vec![m]),
        UploadError::Body(m) => problems(StatusCode::BAD_REQUEST, vec![format!("the body: {m}")]),
        UploadError::Io(e) => {
            tracing::error!("batch spool: {e}");
            problems(
                StatusCode::INTERNAL_SERVER_ERROR,
                vec!["spool error".into()],
            )
        }
    }
}

fn busy(problem: String) -> Response {
    let mut r = problems(StatusCode::SERVICE_UNAVAILABLE, vec![problem]);
    r.headers_mut()
        .insert(header::RETRY_AFTER, BUSY_RETRY_AFTER.into());
    r
}

/// A connection within [`CONNECTION_WAIT`], or `503`.
async fn connection(pool: &Pool) -> Result<Lease, Response> {
    tokio::time::timeout(CONNECTION_WAIT, pool.get(None))
        .await
        .map_err(|_| {
            busy(format!(
                "no database connection within {} s; try again later",
                CONNECTION_WAIT.as_secs()
            ))
        })
}

fn internal(e: impl std::fmt::Display) -> Response {
    tracing::error!("batch api: {e}");
    problems(
        StatusCode::INTERNAL_SERVER_ERROR,
        vec!["database error".into()],
    )
}

async fn upload(
    State(api): State<BatchApi>,
    id: Result<Path<Uuid>, PathRejection>,
    body: Body,
) -> Response {
    let batch_id = match id {
        Ok(Path(id)) => id,
        Err(e) => return problems(StatusCode::BAD_REQUEST, vec![e.body_text()]),
    };
    let Ok(_permit) = api.uploads.clone().try_acquire_owned() else {
        return busy(format!(
            "{} uploads are running; try again later",
            api.max_uploads
        ));
    };
    let stream = body.into_data_stream();
    // step 1, no transaction
    let existing = {
        let mut lease = match connection(&api.pool).await {
            Ok(l) => l,
            Err(r) => return r,
        };
        let r = load::committed(lease.client(), batch_id).await;
        lease.ended();
        match r {
            Ok(c) => c,
            Err(e) => return internal(e),
        }
    };
    let too_slow = || {
        problems(
            StatusCode::REQUEST_TIMEOUT,
            vec![format!(
                "the upload took longer than {} s",
                api.deadline.as_secs()
            )],
        )
    };
    if let Some(c) = existing {
        return match tokio::time::timeout(api.deadline, spool::hash_only(stream, &api.limits)).await
        {
            Err(_) => too_slow(),
            Ok(Err(e)) => upload_error(e),
            Ok(Ok(sha)) => already(&c, sha),
        };
    }
    // step 2, under the deadline, no transaction
    let spooled = match tokio::time::timeout(
        api.deadline,
        spool::spool(&api.spooler, batch_id, stream, &api.limits),
    )
    .await
    {
        Err(_) => return too_slow(),
        Ok(Err(e)) => return upload_error(e),
        Ok(Ok(s)) => s,
    };
    // step 3, one short transaction; a connection timeout drops (unlinks) the spool
    let mut lease = match connection(&api.pool).await {
        Ok(l) => l,
        Err(r) => return r,
    };
    let (c, _) = lease.parts();
    let loaded = load::load(c, api.clock, batch_id, &spooled).await;
    let ended = loaded.is_ok() || c.batch_execute("ROLLBACK").await.is_ok();
    if ended {
        lease.ended();
    }
    drop(lease);
    let sha = spooled.sha256;
    drop(spooled);
    match loaded {
        Ok(Loaded::New(c)) => {
            metrics::uploaded(c.lines);
            (StatusCode::ACCEPTED, Json(committed_body(&c))).into_response()
        }
        Ok(Loaded::Existing(c)) => already(&c, sha),
        Err(e) => internal(format!("{e:?}")),
    }
}

fn word(status: StatusCode, batch_id: Uuid, word: &str) -> Response {
    (status, Json(json!({"batch_id": batch_id, "status": word}))).into_response()
}

async fn get_status(
    State(api): State<BatchApi>,
    id: Result<Path<Uuid>, PathRejection>,
) -> Response {
    let Ok(Path(batch_id)) = id else {
        return problems(StatusCode::BAD_REQUEST, vec!["bad batch id".into()]);
    };
    let mut lease = match connection(&api.reads).await {
        Ok(l) => l,
        Err(r) => return r,
    };
    let r = read::status(lease.client(), batch_id).await;
    lease.ended();
    match r {
        Ok(Some(s)) => (StatusCode::OK, Json(s)).into_response(),
        Ok(None) => word(StatusCode::NOT_FOUND, batch_id, "not_found"),
        Err(e) => internal(e),
    }
}

async fn get_results(
    State(api): State<BatchApi>,
    id: Result<Path<Uuid>, PathRejection>,
) -> Response {
    let Ok(Path(batch_id)) = id else {
        return problems(StatusCode::BAD_REQUEST, vec!["bad batch id".into()]);
    };
    let state = {
        let mut lease = match connection(&api.reads).await {
            Ok(l) => l,
            Err(r) => return r,
        };
        let r = lease
            .client()
            .query_opt(
                "SELECT state, lines FROM batches WHERE batch_id = $1",
                &[&batch_id],
            )
            .await;
        lease.ended();
        match r {
            Ok(row) => row.map(|r| (r.get::<_, String>(0), r.get::<_, i64>(1))),
            Err(e) => return internal(e),
        }
    };
    let total = match state {
        None => return word(StatusCode::NOT_FOUND, batch_id, "not_found"),
        Some((s, _)) if s == "queued" => {
            return word(StatusCode::CONFLICT, batch_id, "batch_not_finished");
        }
        Some((s, _)) if s == "expired" => {
            return word(StatusCode::GONE, batch_id, "results_expired");
        }
        Some((_, lines)) => lines,
    };
    // one page per lease: the stream holds no connection while the client reads. Retention may
    // delete the lines meanwhile (in ctid slices, not line order): every page must continue the
    // lines from 1 without a gap, and the stream ends only at the batch's last line; otherwise
    // the body breaks, so a client never takes a short body for a complete 200.
    let pool = api.reads.clone();
    let pages = futures::stream::unfold(Some(0i64), move |after| {
        let pool = pool.clone();
        async move {
            let after = after?;
            let Ok(mut lease) = tokio::time::timeout(CONNECTION_WAIT, pool.get(None)).await else {
                let e = std::io::Error::other("no database connection for the next page");
                return Some((Err(e), None));
            };
            let page =
                read::results_page(lease.client(), batch_id, after, read::RESULTS_PAGE).await;
            lease.ended();
            match page {
                Err(e) => Some((Err(std::io::Error::other(e)), None)),
                Ok(rows) if rows.is_empty() && after == total => None,
                Ok(rows) if rows.is_empty() => {
                    let e = format!("results end at line {after} of {total}: lines deleted");
                    Some((Err(std::io::Error::other(e)), None))
                }
                Ok(rows) => {
                    let gap = rows
                        .iter()
                        .zip(after + 1..)
                        .find(|(r, want)| r["line"].as_i64() != Some(*want));
                    if let Some((_, want)) = gap {
                        let e = format!("results miss line {want} of {total}: lines deleted");
                        return Some((Err(std::io::Error::other(e)), None));
                    }
                    let last = rows.last().and_then(|r| r["line"].as_i64());
                    let mut buf = String::new();
                    for r in &rows {
                        buf.push_str(&r.to_string());
                        buf.push('\n');
                    }
                    Some((Ok(bytes::Bytes::from(buf)), last))
                }
            }
        }
    });
    let mut r = Response::new(Body::from_stream(pages));
    r.headers_mut().insert(
        header::CONTENT_TYPE,
        "application/x-ndjson".parse().expect("a header"),
    );
    r
}

#[derive(serde::Deserialize)]
struct ListQuery {
    state: Option<String>,
}

async fn get_list(State(api): State<BatchApi>, q: axum::extract::Query<ListQuery>) -> Response {
    let state = q.0.state;
    if let Some(s) = &state
        && !BATCH_STATES.contains(&s.as_str())
    {
        return problems(
            StatusCode::BAD_REQUEST,
            vec![format!("state {s:?}: queued, finished or expired")],
        );
    }
    let mut lease = match connection(&api.reads).await {
        Ok(l) => l,
        Err(r) => return r,
    };
    let r = read::list(lease.client(), state.as_deref(), read::LIST_PAGE).await;
    lease.ended();
    match r {
        Ok(v) => Json(v).into_response(),
        Err(e) => internal(e),
    }
}

/// A parked partition back to `open`, its message out of the TSQ (`park::resume`).
async fn post_resume(
    State(api): State<BatchApi>,
    path: Result<Path<(Uuid, i16)>, PathRejection>,
) -> Response {
    let Ok(Path((batch_id, partition))) = path else {
        return problems(
            StatusCode::BAD_REQUEST,
            vec!["bad batch id or partition".into()],
        );
    };
    if !(0..PARTITIONS).contains(&partition) {
        return problems(
            StatusCode::BAD_REQUEST,
            vec![format!("partition {partition}: 0 to 63")],
        );
    }
    let mut lease = match connection(&api.reads).await {
        Ok(l) => l,
        Err(r) => return r,
    };
    let (c, _) = lease.parts();
    let r = park::resume(c, batch_id, partition).await;
    if r.is_ok() {
        // each of resume's statements and transactions has ended
        lease.ended();
    }
    drop(lease);
    let body = |status| json!({"batch_id": batch_id, "partition": partition, "status": status});
    match r {
        Ok(Resume::Resumed) => {
            tracing::info!("batch {batch_id} partition {partition} resumed by the operator");
            (StatusCode::OK, Json(body("resumed"))).into_response()
        }
        Ok(Resume::NotParked) => (StatusCode::CONFLICT, Json(body("not_parked"))).into_response(),
        Ok(Resume::NotFound) => (StatusCode::NOT_FOUND, Json(body("not_found"))).into_response(),
        // the lease was not free within the lock timeout: still parked, consistent
        Err(e) if e.code() == Some(&tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE) => {
            busy("the partition's lease is held; try the resume again later".into())
        }
        Err(e) => internal(e),
    }
}

/// The batch states (`telemetry::BATCH_STATES`; `intake` does not depend on `telemetry`).
const BATCH_STATES: [&str; 3] = ["queued", "finished", "expired"];
