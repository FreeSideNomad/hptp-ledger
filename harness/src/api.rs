//! The control API (design, "The control API"): `hptp-load serve`'s routes over a
//! [`RunControl`]. Errors are `{"error": "<code>", "message": "<text>"}`.
//!
//! It has no authentication (a test tool on 127.0.0.1). Its own safety: a request whose `Host`
//! is not `127.0.0.1:<port>` or `localhost:<port>` is refused (`403 bad_host`, against DNS
//! rebinding); a request whose `Origin` is neither the API's own nor the UI's (`--ui-origin`)
//! is refused (`403 bad_origin`); a `POST` without `Content-Type: application/json` is refused
//! (`415 bad_content_type`, against cross-site form posts). The UI's origin is answered with
//! CORS headers, its preflight included, so a browser UI on another port can call the API.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures::Stream;
use serde_json::{Value, json};

use crate::control::{ControlError, Found, Overrides, Run, RunControl};

/// Who may call: the port the API listens on, and the UI's origin.
#[derive(Clone, Debug, Default)]
pub struct Access {
    pub port: u16,
    /// The UI's origin, e.g. `http://localhost:5173`.
    pub ui_origin: Option<String>,
}

impl Access {
    fn host_ok(&self, host: &str) -> bool {
        host == format!("127.0.0.1:{}", self.port) || host == format!("localhost:{}", self.port)
    }

    fn own_origin(&self, origin: &str) -> bool {
        origin == format!("http://127.0.0.1:{}", self.port)
            || origin == format!("http://localhost:{}", self.port)
    }

    fn ui(&self, origin: &str) -> bool {
        self.ui_origin.as_deref() == Some(origin)
    }
}

/// The routes of "The control API" over `control`, guarded by `access`.
pub fn router(control: RunControl, access: Access) -> Router {
    Router::new()
        .route("/profiles", get(profiles))
        .route("/runs", get(runs).post(start))
        .route("/runs/{id}", get(status))
        .route("/runs/{id}/stop", post(stop))
        .route("/runs/{id}/metrics", get(metrics))
        .route("/runs/{id}/metrics/stream", get(stream))
        .route("/runs/{id}/findings", get(findings))
        .route("/runs/{id}/results", get(results))
        .route("/stack", get(stack))
        .route("/stack/reset", post(reset))
        .with_state(control)
        .layer(middleware::from_fn_with_state(Arc::new(access), guard))
}

fn error(code: StatusCode, name: &str, message: impl Into<String>) -> Response {
    (
        code,
        axum::Json(json!({ "error": name, "message": message.into() })),
    )
        .into_response()
}

fn refuse(e: ControlError) -> Response {
    let (status, code) = e.code();
    let mut body = json!({ "error": code, "message": e.message() });
    // `run_active` names the run not ended
    if let ControlError::RunActive(id) = &e {
        body["run_id"] = json!(id);
    }
    (
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        axum::Json(body),
    )
        .into_response()
}

fn ok(status: StatusCode, v: impl serde::Serialize) -> Response {
    (status, axum::Json(v)).into_response()
}

fn header_str(h: &HeaderMap, name: header::HeaderName) -> Option<&str> {
    h.get(name).and_then(|v| v.to_str().ok())
}

async fn guard(State(access): State<Arc<Access>>, req: Request, next: Next) -> Response {
    let headers = req.headers();
    let host = header_str(headers, header::HOST).unwrap_or("");
    if !access.host_ok(host) {
        return error(
            StatusCode::FORBIDDEN,
            "bad_host",
            format!("Host {host:?} is not 127.0.0.1 or localhost on this port"),
        );
    }
    let origin = header_str(headers, header::ORIGIN).map(str::to_string);
    if let Some(o) = &origin {
        if !access.own_origin(o) && !access.ui(o) {
            return error(
                StatusCode::FORBIDDEN,
                "bad_origin",
                format!("Origin {o} is neither this API's nor the UI's"),
            );
        }
    }
    let ui = origin.filter(|o| access.ui(o));
    if req.method() == Method::OPTIONS {
        // the UI's preflight
        let mut r = StatusCode::NO_CONTENT.into_response();
        cors(&mut r, ui.as_deref());
        return r;
    }
    if req.method() == Method::POST {
        let json = header_str(req.headers(), header::CONTENT_TYPE).is_some_and(|c| {
            c.split(';')
                .next()
                .is_some_and(|m| m.trim().eq_ignore_ascii_case("application/json"))
        });
        if !json {
            let mut r = error(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "bad_content_type",
                "a POST needs Content-Type: application/json",
            );
            cors(&mut r, ui.as_deref());
            return r;
        }
    }
    let mut r = next.run(req).await;
    cors(&mut r, ui.as_deref());
    r
}

fn cors(r: &mut Response, ui: Option<&str>) {
    let Some(origin) = ui.and_then(|o| HeaderValue::from_str(o).ok()) else {
        return;
    };
    let h = r.headers_mut();
    h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
    h.insert(header::VARY, HeaderValue::from_static("origin"));
    h.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, POST"),
    );
    h.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("content-type"),
    );
    h.insert(
        header::ACCESS_CONTROL_MAX_AGE,
        HeaderValue::from_static("600"),
    );
}

async fn profiles(State(c): State<RunControl>) -> Response {
    match c.profiles() {
        Ok(list) => ok(
            StatusCode::OK,
            list.into_iter().map(|(i, _)| i).collect::<Vec<_>>(),
        ),
        Err(e) => refuse(ControlError::Internal(e)),
    }
}

async fn start(State(c): State<RunControl>, body: Bytes) -> Response {
    let v: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => return refuse(ControlError::BadRequest(format!("the body: {e}"))),
    };
    let Some(profile) = v["profile"].as_str() else {
        return refuse(ControlError::BadRequest(
            "profile: a profile's name is required".into(),
        ));
    };
    let seed = match &v["seed"] {
        Value::Null => None,
        s => match s.as_u64() {
            Some(s) => Some(s),
            None => return refuse(ControlError::BadRequest(format!("seed {s} is not a u64"))),
        },
    };
    let overrides = match &v["overrides"] {
        Value::Null => Overrides::default(),
        o => match serde_json::from_value::<Overrides>(o.clone()) {
            Ok(o) => o,
            Err(e) => return refuse(ControlError::BadOverride(format!("overrides: {e}"))),
        },
    };
    match c.start(profile, seed, overrides).await {
        Ok(run) => ok(StatusCode::CREATED, json!({ "run_id": run.id() })),
        Err(e) => refuse(e),
    }
}

async fn runs(State(c): State<RunControl>) -> Response {
    ok(StatusCode::OK, c.runs())
}

async fn status(State(c): State<RunControl>, Path(id): Path<String>) -> Response {
    match c.status(&id) {
        Ok(s) => ok(StatusCode::OK, s),
        Err(e) => refuse(e),
    }
}

async fn stop(State(c): State<RunControl>, Path(id): Path<String>) -> Response {
    match c.stop(&id) {
        Ok(s) => ok(StatusCode::ACCEPTED, s),
        Err(e) => refuse(e),
    }
}

async fn metrics(State(c): State<RunControl>, Path(id): Path<String>) -> Response {
    match c.snapshot(&id) {
        Ok(s) => ok(StatusCode::OK, s),
        Err(e) => refuse(e),
    }
}

async fn findings(State(c): State<RunControl>, Path(id): Path<String>) -> Response {
    match c.findings(&id) {
        Ok(f) => ok(StatusCode::OK, f),
        Err(e) => refuse(e),
    }
}

async fn results(State(c): State<RunControl>, Path(id): Path<String>) -> Response {
    match c.results(&id) {
        Ok(r) => ok(StatusCode::OK, r),
        Err(e) => refuse(e),
    }
}

async fn stack(State(c): State<RunControl>) -> Response {
    ok(StatusCode::OK, c.stack().await)
}

async fn reset(State(c): State<RunControl>) -> Response {
    match c.reset() {
        Ok(()) => StatusCode::ACCEPTED.into_response(),
        Err(e) => refuse(e),
    }
}

fn event(name: &str, v: &impl serde::Serialize) -> Event {
    Event::default()
        .event(name)
        .json_data(v)
        .unwrap_or_else(|e| Event::default().event(name).data(e.to_string()))
}

/// One `snapshot` a second while the run is not ended, then `ended` with its final status,
/// then the end of the stream.
fn live(run: Arc<Run>) -> impl Stream<Item = Result<Event, Infallible>> {
    futures::stream::unfold((run, true, false), |(run, first, done)| async move {
        if done {
            return None;
        }
        if !first {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        if run.state().ended() {
            let e = event("ended", &run.status());
            Some((Ok(e), (run, false, true)))
        } else {
            let e = event("snapshot", &run.snapshot());
            Some((Ok(e), (run, false, false)))
        }
    })
}

async fn stream(State(c): State<RunControl>, Path(id): Path<String>) -> Response {
    match c.find(&id) {
        Ok(Found::Live(run)) => Sse::new(live(run))
            .keep_alive(KeepAlive::default())
            .into_response(),
        Ok(Found::Past(v)) => {
            let e = event("ended", &v["status"]);
            Sse::new(futures::stream::iter([Ok::<_, Infallible>(e)])).into_response()
        }
        Err(e) => refuse(e),
    }
}
