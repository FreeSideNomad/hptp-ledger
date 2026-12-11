//! The control API (design, "The control API"): `hptp-load serve`'s routes over a
//! [`RunControl`]. Errors are `{"error": "<code>", "message": "<text>"}`.
//!
//! It has no authentication (a test tool on 127.0.0.1). Its own safety: a request whose `Host`
//! is not `127.0.0.1:<port>` or `localhost:<port>` is refused (`403 bad_host`, against DNS
//! rebinding); a request whose `Origin` is neither the API's own nor the UI's (`--ui-origin`)
//! is refused (`403 bad_origin`); a `POST` without `Content-Type: application/json` is refused
//! (`415 bad_content_type`, against cross-site form posts). The UI's origin is answered with
//! CORS headers, its preflight included, so a browser UI on another port can call the API.
//!
//! With a [`Ui`] ([`app`]) the same server also serves the web UI (`ui/dist`, plan 10b): its
//! files, with `index.html` for any other path that names no file; the API again under
//! `/harness` (the path the UI calls); `/prom/*` proxied to Prometheus; and, for the account
//! pages, `/ledger/*` proxied to the ledger's query API and `/ledger-commands/*` to its command
//! API. The same Host and Origin checks cover all of it, so the page's own origin passes and no
//! other does.

use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::body::Bytes;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures::Stream;
use serde_json::{Value, json};
use tower::ServiceExt;
use tower_http::services::ServeDir;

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

/// The web UI: its built files, and where Prometheus and the ledger answer.
#[derive(Clone, Debug)]
pub struct Ui {
    /// `ui/dist`: `index.html` and its assets.
    pub dir: PathBuf,
    /// Prometheus's base URL, e.g. `http://prometheus:9090`; `/prom/*` is proxied to it.
    pub prom_url: String,
    /// The ledger's query API (`QUERY_ADDR`), e.g. `http://api:8082`; `/ledger/*` is proxied
    /// to it.
    pub ledger_url: String,
    /// The ledger's command API, e.g. `http://api:8080`; `/ledger-commands/*` is proxied to it
    /// (the account pages' postings).
    pub ledger_commands_url: String,
}

/// Where `LEDGER_URL` and `LEDGER_COMMANDS_URL` point when unset: the root compose's ports.
pub const LEDGER_URL: &str = "http://127.0.0.1:8082";
pub const LEDGER_COMMANDS_URL: &str = "http://127.0.0.1:8080";

/// The routes of "The control API" over `control`, guarded by `access`.
pub fn router(control: RunControl, access: Access) -> Router {
    routes(control).layer(middleware::from_fn_with_state(Arc::new(access), guard))
}

/// [`router`], and with `ui` the web UI beside it: its files (any other path that names no file
/// is `index.html`), the API also under `/harness`, and `/prom/*` proxied to Prometheus. Without
/// `ui`, [`router`] alone.
pub fn app(control: RunControl, access: Access, ui: Option<Ui>) -> Router {
    let Some(ui) = ui else {
        return router(control, access);
    };
    let api = routes(control);
    // the UI's queries are instant ones (the run's stream is the API's, not here)
    let prom = Upstream::new("Prometheus", "/prom", &ui.prom_url, Duration::from_secs(10));
    // a dry-run waits up to 5 s for a permit and runs up to the statement timeout
    let ledger = Upstream::new("the ledger", "/ledger", &ui.ledger_url, LEDGER_TIMEOUT);
    let commands = Upstream::new(
        "the ledger's command API",
        "/ledger-commands",
        &ui.ledger_commands_url,
        LEDGER_TIMEOUT,
    );
    Router::new()
        .merge(api.clone())
        .nest("/harness", api.fallback(no_route))
        .merge(
            Router::new()
                .route("/prom/{*path}", get(proxy))
                .with_state(prom),
        )
        .merge(
            Router::new()
                .route("/ledger/{*path}", get(proxy).post(proxy))
                .with_state(ledger),
        )
        .merge(
            Router::new()
                // a deposit or a withdrawal only: the UI opens no account
                .route("/ledger-commands/accounts/{id}/deposits", post(proxy))
                .route("/ledger-commands/accounts/{id}/withdrawals", post(proxy))
                .with_state(commands),
        )
        .fallback({
            let dir = Arc::new(ui.dir);
            move |req: Request| files(dir.clone(), req)
        })
        .layer(middleware::from_fn_with_state(Arc::new(access), guard))
}

/// The control API's routes, unguarded.
fn routes(control: RunControl) -> Router {
    Router::new()
        .route("/profiles", get(profiles))
        .route("/runs", get(runs).post(start))
        .route("/runs/{id}", get(status))
        .route("/runs/{id}/stop", post(stop))
        .route("/runs/{id}/metrics", get(metrics))
        .route("/runs/{id}/metrics/stream", get(stream))
        .route("/runs/{id}/findings", get(findings))
        .route("/runs/{id}/results", get(results))
        .route("/runs/{id}/profile", get(profile))
        .route("/runs/{id}/files/{name}", get(file))
        .route("/stack", get(stack))
        .route("/stack/reset", post(reset))
        .with_state(control)
}

async fn no_route() -> Response {
    error(StatusCode::NOT_FOUND, "no_route", "no such route")
}

/// A file of the UI; a path that names no file (no `.` in its last segment) is `index.html`,
/// for the app's own paths. `index.html` is revalidated on each load (a new image, a new app).
async fn files(dir: Arc<PathBuf>, req: Request) -> Response {
    if req.method() != Method::GET && req.method() != Method::HEAD {
        return error(
            StatusCode::METHOD_NOT_ALLOWED,
            "method_not_allowed",
            "the UI's files are read only",
        );
    }
    let app_path = !req
        .uri()
        .path()
        .rsplit('/')
        .next()
        .is_some_and(|last| last.contains('.'));
    let (parts, _) = req.into_parts();
    let serve = |path: &str| {
        let mut r = Request::new(Body::empty());
        *r.method_mut() = parts.method.clone();
        *r.headers_mut() = parts.headers.clone();
        *r.uri_mut() = path.parse().unwrap_or_default();
        ServeDir::new(dir.as_path()).oneshot(r)
    };
    let path = parts.uri.path().to_string();
    let Ok(mut r) = serve(&path).await;
    if r.status() == StatusCode::NOT_FOUND && app_path {
        let Ok(index) = serve("/").await;
        r = index;
    }
    let html = r
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|c| c.starts_with("text/html"));
    let h = r.headers_mut();
    if html {
        h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    }
    // no other site frames the UI: a frame's GET carries no Origin, so the guard cannot tell
    h.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static("frame-ancestors 'none'"),
    );
    r.into_response()
}

/// How long the ledger's proxies wait for an answer.
const LEDGER_TIMEOUT: Duration = Duration::from_secs(30);

/// The largest request body the proxies forward (a posting is a few hundred bytes).
const MAX_FORWARDED_BODY: usize = 64 * 1024;

/// A service the UI reaches through this server: requests under `prefix` go to `url`.
struct Upstream {
    name: &'static str,
    prefix: &'static str,
    url: String,
    http: reqwest::Client,
}

impl Upstream {
    fn new(name: &'static str, prefix: &'static str, url: &str, timeout: Duration) -> Arc<Self> {
        Arc::new(Upstream {
            name,
            prefix,
            url: url.trim_end_matches('/').to_string(),
            http: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(2))
                .timeout(timeout)
                .build()
                .expect("an HTTP client"),
        })
    }
}

/// Request headers not sent on upstream: hop-by-hop ones (and any `Connection` names),
/// the length (reqwest sets its own), `Expect`, the browser's Host and Origin, its credentials,
/// and compression (the answer is passed through as it comes).
const NOT_FORWARDED: [header::HeaderName; 16] = [
    header::CONNECTION,
    header::HeaderName::from_static("keep-alive"),
    header::PROXY_AUTHENTICATE,
    header::PROXY_AUTHORIZATION,
    header::AUTHORIZATION,
    header::CONTENT_LENGTH,
    header::EXPECT,
    header::TE,
    header::TRAILER,
    header::TRANSFER_ENCODING,
    header::UPGRADE,
    header::HOST,
    header::ORIGIN,
    header::REFERER,
    header::COOKIE,
    header::ACCEPT_ENCODING,
];

/// Response headers not passed back: hop-by-hop ones (and any `Connection` names).
const NOT_RETURNED: [header::HeaderName; 6] = [
    header::CONNECTION,
    header::HeaderName::from_static("keep-alive"),
    header::PROXY_AUTHENTICATE,
    header::TRAILER,
    header::TRANSFER_ENCODING,
    header::UPGRADE,
];

/// `<prefix>/<path>?<query>` to the upstream's `/<path>?<query>`, with the request's body, the
/// answer streamed back; `502` when the upstream does not answer (the UI shows Prometheus's
/// metrics as off, and the ledger as unreachable).
async fn proxy(State(up): State<Arc<Upstream>>, req: Request) -> Response {
    // the path as sent (still percent-encoded), less the prefix
    let path = req.uri().path();
    let mut url = format!("{}{}", up.url, path.strip_prefix(up.prefix).unwrap_or(path));
    if let Some(q) = req.uri().query() {
        url.push('?');
        url.push_str(q);
    }
    let headers = without_hop_by_hop(req.headers(), &NOT_FORWARDED);
    let method = req.method().clone();
    let body = match axum::body::to_bytes(req.into_body(), MAX_FORWARDED_BODY).await {
        Ok(b) => b,
        Err(_) => {
            return error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "body_too_large",
                format!("a request body is at most {MAX_FORWARDED_BODY} bytes"),
            );
        }
    };
    let answer = match up
        .http
        .request(method, &url)
        .headers(headers)
        .body(body)
        .send()
        .await
    {
        Ok(a) => a,
        Err(e) => {
            return error(
                StatusCode::BAD_GATEWAY,
                "upstream_unavailable",
                format!("{} at {} did not answer: {e}", up.name, up.url),
            );
        }
    };
    let status = answer.status();
    let headers = without_hop_by_hop(answer.headers(), &NOT_RETURNED);
    let mut r = Response::new(Body::from_stream(answer.bytes_stream()));
    *r.status_mut() = status;
    *r.headers_mut() = headers;
    r
}

/// `headers` less `drop` and less every header its `Connection` names.
fn without_hop_by_hop(headers: &HeaderMap, drop: &[header::HeaderName]) -> HeaderMap {
    let mut out = headers.clone();
    for v in headers.get_all(header::CONNECTION) {
        for name in v.to_str().unwrap_or("").split(',') {
            if let Ok(n) = header::HeaderName::from_bytes(name.trim().as_bytes()) {
                out.remove(n);
            }
        }
    }
    for h in drop {
        out.remove(h);
    }
    out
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
    if let Some(o) = &origin
        && !access.own_origin(o)
        && !access.ui(o)
    {
        return error(
            StatusCode::FORBIDDEN,
            "bad_origin",
            format!("Origin {o} is neither this API's nor the UI's"),
        );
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

async fn profile(State(c): State<RunControl>, Path(id): Path<String>) -> Response {
    match c.profile(&id) {
        Ok(r) => ok(StatusCode::OK, r),
        Err(e) => refuse(e),
    }
}

/// A report file of the run's (`flame-*.svg`, `auto_explain.log`, `profile.md`). Sandboxed and
/// never sniffed: pprof's flame graph SVG carries JavaScript.
async fn file(State(c): State<RunControl>, Path((id, name)): Path<(String, String)>) -> Response {
    match c.file(&id, &name) {
        Ok((bytes, kind)) => (
            [
                (header::CONTENT_TYPE, kind),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
                (header::CONTENT_SECURITY_POLICY, "sandbox"),
            ],
            bytes,
        )
            .into_response(),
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
