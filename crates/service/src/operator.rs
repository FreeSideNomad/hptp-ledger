//! The operator API: the TSQ (intake's `operator_router`), the batches' list and resume
//! (`intake::batch::http::operator_router`), the flagged accounts, and rolling an account after
//! a fix. Every request needs the operator token.
use axum::extract::rejection::{PathRejection, QueryRejection};
use axum::extract::{Path, Query, Request, State};
use axum::http::StatusCode;
use axum::http::header::{AUTHORIZATION, WWW_AUTHENTICATE};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use intake::batch::http::BatchApi;
use intake::http::{Api, operator_router};
use ledger::LedgerError;
use ledger::catch_up;
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;
use tokio_postgres::error::SqlState;

/// The most flagged accounts one `GET /accounts/flagged` answers.
pub const FLAGGED_PAGE: i64 = 500;

/// The operator router, behind the bearer token `token`.
pub fn router(api: Api, batch: BatchApi, token: Arc<str>) -> Router {
    operator_router(api.clone())
        .merge(intake::batch::http::operator_router(batch))
        .merge(
            Router::new()
                .route("/accounts/flagged", get(flagged))
                .route("/accounts/{id}/roll", post(roll))
                .with_state(api),
        )
        .layer(middleware::from_fn_with_state(token, authorize))
}

fn problems(status: StatusCode, problem: String) -> Response {
    (status, Json(json!({ "problems": [problem] }))).into_response()
}

/// Equal in time independent of where they differ.
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

async fn authorize(State(token): State<Arc<str>>, req: Request, next: Next) -> Response {
    let given = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map(|(_, t)| t);
    if given.is_some_and(|t| same(t.as_bytes(), token.as_bytes())) {
        next.run(req).await
    } else {
        let mut r = problems(StatusCode::UNAUTHORIZED, "operator token required".into());
        r.headers_mut()
            .insert(WWW_AUTHENTICATE, "Bearer".parse().expect("a header value"));
        r
    }
}

#[derive(Deserialize)]
struct After {
    after: Option<i64>,
}

/// Accounts whose day-end failed and is not fixed yet, by id, [`FLAGGED_PAGE`] at a time
/// after `?after=<id>`: the open day, the failed day, whether `day_end_failed` was published,
/// and the last day it announced (contract 4).
async fn flagged(State(api): State<Api>, after: Result<Query<After>, QueryRejection>) -> Response {
    let after = match after {
        Ok(Query(a)) => a.after.unwrap_or(0),
        Err(e) => return problems(StatusCode::BAD_REQUEST, e.body_text()),
    };
    let rows = api
        .operator
        .lock()
        .await
        .query(
            "SELECT id, transit_id, open_day::text, day_end_failed::text, failure_announced,
                    failed_through::text
             FROM account WHERE day_end_failed IS NOT NULL AND id > $1 ORDER BY id LIMIT $2",
            &[&after, &FLAGGED_PAGE],
        )
        .await;
    match rows {
        Ok(rows) => Json(
            rows.iter()
                .map(|r| {
                    json!({
                        "account_id": r.get::<_, i64>(0),
                        "transit_id": r.get::<_, i32>(1),
                        "open_day": r.get::<_, String>(2),
                        "day_end_failed": r.get::<_, String>(3),
                        "announced": r.get::<_, bool>(4),
                        "failed_through": r.get::<_, Option<String>>(5),
                    })
                })
                .collect::<Vec<_>>(),
        )
        .into_response(),
        Err(e) => {
            tracing::error!("flagged accounts: {e}");
            problems(StatusCode::INTERNAL_SERVER_ERROR, "database error".into())
        }
    }
}

/// Roll the account up to today now, as the sweep would: after a fix is deployed, its failed
/// day-end is retried, and every day it then rolls is booked late if the failure was
/// announced. `announced_now` says whether this roll published a `day_end_failed`. The
/// account's parked commands stay parked: retry them in the TSQ. An account a worker holds
/// past the operator connection's statement timeout answers `409`.
async fn roll(State(api): State<Api>, id: Result<Path<i64>, PathRejection>) -> Response {
    let id = match id {
        Ok(Path(id)) => id,
        Err(e) => return problems(StatusCode::BAD_REQUEST, e.body_text()),
    };
    let mut c = api.operator.lock().await;
    match catch_up::catch_up(&mut c, &api.handler.rt, api.handler.clock, id).await {
        Ok(r) => Json(json!({
            "rolled": r.rolled,
            "failed": r.failed,
            "announced_now": r.announced,
        }))
        .into_response(),
        Err(LedgerError::NotFound(_)) => {
            problems(StatusCode::NOT_FOUND, format!("no account {id}"))
        }
        Err(LedgerError::Db(e))
            if e.code() == Some(&SqlState::QUERY_CANCELED)
                || e.code() == Some(&SqlState::LOCK_NOT_AVAILABLE) =>
        {
            problems(
                StatusCode::CONFLICT,
                format!("account {id} is busy; try again"),
            )
        }
        Err(e) => {
            tracing::error!(account = id, "roll: {e}");
            problems(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("could not roll: {e}"),
            )
        }
    }
}
