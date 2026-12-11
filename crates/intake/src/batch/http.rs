//! The batch API (spec, "The API"): `PUT /batches/{batch_id}`; the reads are added in Task 7.
use crate::batch::Limits;
use crate::batch::load::{self, Committed, Loaded};
use crate::batch::spool::{self, Spooler, UploadError};
use crate::direct::{Lease, Pool};
use axum::body::Body;
use axum::extract::rejection::PathRejection;
use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::put;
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
        spooler: Arc<Spooler>,
        limits: Limits,
        max_uploads: usize,
        deadline: Duration,
        clock: Clock,
    ) -> BatchApi {
        BatchApi {
            pool,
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
        .route("/batches/{batch_id}", put(upload))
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
    tracing::error!("batch upload: {e}");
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
        Ok(Loaded::New(c)) => (StatusCode::ACCEPTED, Json(committed_body(&c))).into_response(),
        Ok(Loaded::Existing(c)) => already(&c, sha),
        Err(e) => internal(format!("{e:?}")),
    }
}
