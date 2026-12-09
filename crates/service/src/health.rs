//! `GET /health`: 200 while the role is ready, 503 otherwise.
use axum::Router;
use axum::http::StatusCode;
use axum::routing::get;

/// `/health` answering 200 when `ready()`, 503 otherwise.
pub fn router(ready: impl Fn() -> bool + Clone + Send + Sync + 'static) -> Router {
    Router::new().route(
        "/health",
        get(move || async move {
            if ready() {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            }
        }),
    )
}
