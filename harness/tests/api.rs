//! The control API (plan 10, Task 8; design, "The control API"): every route's status codes
//! and JSON over the real `RunControl` with a fake backend (a scripted run, a fake stack, a
//! fake reset). No containers.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use futures::future::BoxFuture;
use harness::api::{self, Access};
use harness::control::{
    Backend, Phase, ResetProgress, Run, RunControl, RunState, Summary, WorkerShape,
};
use harness::measure::now_ms;
use harness::profile::{Profile, StackKind};
use harness::verify::{Check, Finding};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;

const PORT: u16 = 8090;
const UI: &str = "http://localhost:5173";

/// A scripted run: running on its first day, one expected finding and one decided answer, until it is
/// stopped (`stopped`) or released (`passed`, drained).
struct Fake {
    kind: StackKind,
    not_fresh: Mutex<Vec<String>>,
    release: AtomicBool,
    /// The stack's default workers per container (on the deployed stack, the last run's).
    default_workers: Mutex<u32>,
    /// The profile and worker shape the last run was given.
    given: Mutex<Option<(Profile, WorkerShape)>>,
    reset_gate: AtomicBool,
    /// The run fails with an error once released.
    fail: AtomicBool,
}

impl Fake {
    fn new(kind: StackKind) -> Arc<Fake> {
        Arc::new(Fake {
            kind,
            not_fresh: Mutex::new(vec![]),
            default_workers: Mutex::new(4),
            release: AtomicBool::new(false),
            given: Mutex::new(None),
            reset_gate: AtomicBool::new(false),
            fail: AtomicBool::new(false),
        })
    }
}

impl Backend for Fake {
    fn kind(&self) -> StackKind {
        self.kind
    }

    fn default_workers(&self) -> u32 {
        *self.default_workers.lock().unwrap()
    }

    fn limits(&self) -> Value {
        json!("none")
    }

    fn freshness(&self) -> BoxFuture<'_, Result<Vec<String>, String>> {
        let r = self.not_fresh.lock().unwrap().clone();
        Box::pin(async move { Ok(r) })
    }

    fn execute(
        self: Arc<Self>,
        profile: Profile,
        shape: WorkerShape,
        run: Arc<Run>,
    ) -> BoxFuture<'static, Result<Summary, String>> {
        *self.given.lock().unwrap() = Some((profile.clone(), shape));
        Box::pin(async move {
            run.set(RunState::Running);
            run.set_day(profile.first_day);
            run.set_phase(Phase::Intake);
            run.measure()
                .decided(now_ms(), Duration::from_millis(4), "deposit", "accepted");
            let mut f = Finding::new(Check::V7, "in accounts_failed");
            f.expected = true;
            run.add_findings(&[f.clone()]);
            loop {
                run.refresh_snapshot();
                if run.stopped() {
                    run.set(RunState::Stopped);
                    return Ok(Summary {
                        state: Some(RunState::Stopped),
                        findings: vec![f],
                        ..Summary::default()
                    });
                }
                if self.release.load(Ordering::SeqCst) && self.fail.load(Ordering::SeqCst) {
                    return Err("the stack went away".to_string());
                }
                if self.release.load(Ordering::SeqCst) {
                    run.set(RunState::Passed);
                    return Ok(Summary {
                        state: Some(RunState::Passed),
                        findings: vec![f],
                        drained: true,
                        sent: 1,
                        decided: 1,
                        ledger_rows_end: Some(42),
                        ..Summary::default()
                    });
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
    }

    fn reset(
        self: Arc<Self>,
        progress: ResetProgress,
    ) -> Option<BoxFuture<'static, Result<(), String>>> {
        if self.kind != StackKind::Deployed {
            return None;
        }
        Some(Box::pin(async move {
            progress.step("docker compose down -v");
            while !self.reset_gate.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            progress.step("waiting for health");
            Ok(())
        }))
    }
}

struct Api {
    fake: Arc<Fake>,
    control: RunControl,
    app: Router,
    runs: PathBuf,
}

impl Drop for Api {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.runs);
    }
}

fn profiles() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("profiles")
}

fn api(kind: StackKind) -> Api {
    let runs = std::env::temp_dir().join(format!("hptp-api-{}", uuid::Uuid::now_v7()));
    api_over(kind, runs)
}

fn api_over(kind: StackKind, runs: PathBuf) -> Api {
    let fake = Fake::new(kind);
    // nothing listens on port 9: Prometheus is off
    let control = RunControl::new(fake.clone(), profiles(), runs.clone())
        .with_prometheus("http://127.0.0.1:9");
    let app = api::router(
        control.clone(),
        Access {
            port: PORT,
            ui_origin: Some(UI.into()),
        },
    );
    Api {
        fake,
        control,
        app,
        runs,
    }
}

impl Api {
    async fn call(&self, req: Request<Body>) -> (StatusCode, Value) {
        let r = self.app.clone().oneshot(req).await.unwrap();
        let status = r.status();
        let bytes = r.into_body().collect().await.unwrap().to_bytes();
        let v = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes)
                .unwrap_or(Value::String(String::from_utf8_lossy(&bytes).into_owned()))
        };
        (status, v)
    }

    async fn get(&self, path: &str) -> (StatusCode, Value) {
        self.call(
            Request::get(path)
                .header(header::HOST, format!("127.0.0.1:{PORT}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
    }

    async fn post(&self, path: &str, body: Value) -> (StatusCode, Value) {
        self.call(
            Request::post(path)
                .header(header::HOST, format!("localhost:{PORT}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
    }

    async fn start(&self) -> String {
        let (s, v) = self.post("/runs", json!({ "profile": "ci" })).await;
        assert_eq!(s, StatusCode::CREATED, "{v}");
        v["run_id"].as_str().unwrap().to_string()
    }

    /// Polls until the run's state is `want`.
    async fn until(&self, id: &str, want: &str) -> Value {
        for _ in 0..500 {
            let (_, v) = self.get(&format!("/runs/{id}")).await;
            if v["state"] == want {
                return v;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("run {id} never {want}");
    }
}

fn code(v: &Value) -> &str {
    v["error"].as_str().unwrap_or("")
}

#[tokio::test]
async fn profiles_are_listed() {
    let a = api(StackKind::Local);
    let (s, v) = a.get("/profiles").await;
    assert_eq!(s, StatusCode::OK);
    let ci = v
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["name"] == "ci")
        .expect("the ci profile");
    assert_eq!(ci["stack"], "local");
    assert_eq!(ci["accounts"], 200);
    assert_eq!(ci["first_day"], "2027-01-28");
    assert_eq!(ci["last_day"], "2027-03-03");
    assert!(ci["path"].as_str().unwrap().ends_with("ci.toml"));
    // plan 13: each profile's load, commands per day, faults and history days
    assert_eq!(ci["load"]["closed"]["c"], 32);
    assert_eq!(ci["commands_per_day"], 10);
    assert_eq!(ci["faults"], "some");
    let s = v
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["name"] == "staircase")
        .expect("the staircase profile");
    assert_eq!(s["load"]["staircase"]["steps"], 8);
    assert_eq!(s["load"]["staircase"]["start"], 500.0);
    assert_eq!(s["history_days"], 1);
    assert_eq!(s["faults"], "none");
    assert_eq!(s["commands_per_day"], 0);
}

#[tokio::test]
async fn a_run_starts_runs_stops_and_is_served_from_its_files_after() {
    let a = api(StackKind::Local);
    let id = a.start().await;
    assert!(id.ends_with("-ci"), "{id}");
    // one run at a time; the refusal names the run, and so does GET /stack
    let (s, v) = a.post("/runs", json!({ "profile": "ci" })).await;
    assert_eq!((s, code(&v)), (StatusCode::CONFLICT, "run_active"));
    assert_eq!(v["run_id"], id.as_str());
    assert_eq!(a.get("/stack").await.1["current_run"], id.as_str());

    let st = a.until(&id, "running").await;
    assert_eq!(st["run_id"], id.as_str());
    assert_eq!(st["profile"], "ci");
    assert_eq!(st["seed"], 20270128);
    assert_eq!(st["stack"], "local");
    assert_eq!(st["day"], "2027-01-28");
    assert_eq!(st["phase"], "intake");
    assert!(st["started_at"].is_string());
    assert!(st.get("ended_at").is_none());
    assert_eq!(
        st["criteria"],
        json!({"correctness": "pending", "liveness": "pending", "performance": "not_set"})
    );

    let (s, list) = a.get("/runs").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(list[0]["run_id"], id.as_str());
    assert_eq!(list[0]["state"], "running");

    let (s, snap) = a.get(&format!("/runs/{id}/metrics")).await;
    assert_eq!(s, StatusCode::OK);
    for k in [
        "at",
        "day",
        "phase",
        "throughput",
        "latency_ms",
        "queue",
        "lag",
        "output_lag_s",
        "roll_s",
        "findings",
    ] {
        assert!(snap.get(k).is_some(), "{k} in {snap}");
    }
    assert_eq!(snap["latency_ms"]["accept"]["count"], 1);
    assert_eq!(snap["findings"], json!({"expected": 1, "unexpected": 0}));
    assert_eq!(
        snap["throughput"]["accepted_per_s"]
            .as_array()
            .unwrap()
            .len(),
        300
    );
    assert!(snap["throughput"]["by_outcome"].get("rejected").is_some());
    assert!(snap["queue"].get("partitions_open").is_some());
    assert!(snap["lag"].get("archiver").is_some());
    assert!(snap["output_lag_s"].get("recon_checks").is_some());

    let (s, f) = a.get(&format!("/runs/{id}/findings")).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(f[0]["check"], "V7");
    assert_eq!(f[0]["expected"], true);
    assert!(f[0].get("account").is_none());

    let (s, v) = a.get(&format!("/runs/{id}/results")).await;
    assert_eq!((s, code(&v)), (StatusCode::CONFLICT, "not_ended"));

    // stop: 202 with the status, then `stopped`
    let (s, v) = a.post(&format!("/runs/{id}/stop"), json!({})).await;
    assert_eq!(s, StatusCode::ACCEPTED);
    assert_eq!(v["run_id"], id.as_str());
    let st = a.until(&id, "stopped").await;
    assert!(st["ended_at"].is_string());
    assert!(st.get("phase").is_none());
    let (s, v) = a.post(&format!("/runs/{id}/stop"), json!({})).await;
    assert_eq!((s, code(&v)), (StatusCode::CONFLICT, "ended"));
    assert_eq!(a.get("/stack").await.1["current_run"], Value::Null);

    let (s, r) = a.get(&format!("/runs/{id}/results")).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(r["status"]["state"], "stopped");

    // a past run, served from its files by another control over the same directory
    let b = api_over(StackKind::Local, a.runs.clone());
    let (_, list) = b.get("/runs").await;
    assert_eq!(list.as_array().unwrap().len(), 1);
    assert_eq!(list[0]["run_id"], id.as_str());
    assert_eq!(list[0]["state"], "stopped");
    let (s, st) = b.get(&format!("/runs/{id}")).await;
    assert_eq!((s, &st["state"]), (StatusCode::OK, &json!("stopped")));
    let (s, f) = b.get(&format!("/runs/{id}/findings")).await;
    assert_eq!((s, f[0]["check"].clone()), (StatusCode::OK, json!("V7")));
    let (s, snap) = b.get(&format!("/runs/{id}/metrics")).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(snap["latency_ms"]["accept"]["count"], 1);
    let (s, r2) = b.get(&format!("/runs/{id}/results")).await;
    assert_eq!((s, r2), (StatusCode::OK, r));
    let (s, v) = b.post(&format!("/runs/{id}/stop"), json!({})).await;
    assert_eq!((s, code(&v)), (StatusCode::CONFLICT, "ended"));
    for f in [
        "config.json",
        "results.json",
        "findings.json",
        "latency.hlog",
    ] {
        assert!(a.runs.join(&id).join(f).is_file(), "{f}");
    }
    std::mem::forget(b); // the same directory: `a` removes it
}

#[tokio::test]
async fn a_passed_runs_results_hold_the_contracts_fields() {
    let a = api(StackKind::Local);
    let (s, v) = a
        .post(
            "/runs",
            json!({
                "profile": "ci",
                "seed": 7,
                "overrides": {
                    "workers": 8, "accounts": 50, "commands_per_day": 3,
                    "shape": { "open": { "rate": 250.0 } }
                }
            }),
        )
        .await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let id = v["run_id"].as_str().unwrap().to_string();
    a.until(&id, "running").await;
    // the overrides reach the run's effective parameters
    let (profile, shape) = a.fake.given.lock().unwrap().clone().unwrap();
    assert_eq!(
        (
            profile.seed,
            profile.accounts,
            profile.commands_per_day,
            shape
        ),
        (
            7,
            50,
            3,
            WorkerShape {
                workers: 8,
                containers: 1,
                group: 10,
                max_lines_per_s: 0,
            }
        )
    );
    a.fake.release.store(true, Ordering::SeqCst);
    let st = a.until(&id, "passed").await;
    assert_eq!(
        st["criteria"],
        json!({"correctness": "passed", "liveness": "passed", "performance": "not_set"})
    );
    let (s, r) = a.get(&format!("/runs/{id}/results")).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(
        r["params"],
        json!({
            "profile": "ci", "seed": 7, "workers": 8, "worker_containers": 1,
            "workers_total": 8, "batch_group": 10, "batch_max_lines_per_s": 0, "accounts": 50, "commands_per_day": 3,
            "shape": { "open": { "rate": 250.0 } },
            "history_days": 0, "history_commands_per_account": 0,
            "api_replicas": 1, "api_db_connections": 1, "prepared_statements": false,
            "intake": "online",
            "profiling": {
                "enabled": false, "window": "full_volume", "auto_explain_ms": 5,
                "auto_explain_sample": 0.01, "wait_sample_hz": 10, "cpu_roles": [],
                "cpu_seconds": 30
            }
        })
    );
    assert_eq!(r["ledger_rows_end"], 42);
    // sync-posting: commands decided, and the old name kept as an alias for one release
    assert_eq!(r["decided"], 1);
    assert_eq!(r["accepted"], 1);
    assert_eq!(r["unresolved"], 0);
    for k in [
        "decided_per_s_median",
        "decided_per_s_p5",
        "answered_p99_ms",
    ] {
        assert!(r["headline"].get(k).is_some(), "headline.{k}");
    }
    // the pg_stat_wal figures sit at the top level (null: this stack has no database to read)
    assert!(r.get("wal").is_some());
    assert!(r["figures"].get("wal").is_none());
    assert!(r["figures"]["latency_ms"].get("answered").is_some());
    assert!(r["figures"]["latency_ms"].get("accept").is_some());
    assert_eq!(
        r["metrics"],
        json!({ "on": false, "scrape_interval_s": null })
    );
    for k in [
        "published_per_s_median",
        "published_per_s_p5",
        "accept_p99_ms",
        "publish_p99_ms",
        "ordinary_roll_s",
    ] {
        assert!(r["headline"].get(k).is_some(), "{k}");
    }
    assert!(r["published_per_s"].is_array());
    assert_eq!(r["status"]["state"], "passed");
    assert_eq!(r["stack"]["limits"], "none");
    assert!(r["commits"].get("hptp_ledger").is_some());
    assert!(r["commits"].get("transaction_rules").is_some());
    assert!(r["commits"].get("harness_tree").is_some());
    assert!(r["performance"].is_array());
    // a new run may start once this one ended
    a.fake.release.store(false, Ordering::SeqCst);
    let again = a.start().await;
    assert_ne!(again, id);
    a.control.stop(&again).unwrap();
    a.until(&again, "stopped").await;
}

#[tokio::test]
async fn a_start_is_refused_with_the_contracts_codes() {
    let a = api(StackKind::Local);
    let (s, v) = a.post("/runs", json!({ "profile": "nope" })).await;
    assert_eq!((s, code(&v)), (StatusCode::NOT_FOUND, "no_profile"));
    for o in [
        json!({ "workers": 0 }),
        json!({ "workers": 65 }),
        json!({ "accounts": 0 }),
        json!({ "accounts": 1_000_001 }),
        json!({ "commands_per_day": 0 }),
        json!({ "commands_per_day": 1_001 }),
        json!({ "shape": { "closed": { "c": 0 } } }),
        json!({ "shape": { "open": { "rate": 0.0 } } }),
        json!({ "shape": { "open": { "rate": -1.0 } } }),
        json!({ "workers": -1 }),
        json!({ "colour": "blue" }),
    ] {
        let (s, v) = a
            .post("/runs", json!({ "profile": "ci", "overrides": o }))
            .await;
        assert_eq!(
            (s, code(&v)),
            (StatusCode::BAD_REQUEST, "bad_override"),
            "{o}"
        );
        assert!(v["message"].is_string());
    }
    let (s, v) = a.post("/runs", json!({ "seed": 1 })).await;
    assert_eq!((s, code(&v)), (StatusCode::BAD_REQUEST, "bad_request"));
    // too few accounts for the fault schedule's cohorts: named at the start
    let (s, v) = a
        .post(
            "/runs",
            json!({ "profile": "ci", "overrides": { "accounts": 4 } }),
        )
        .await;
    assert_eq!((s, code(&v)), (StatusCode::BAD_REQUEST, "bad_override"));
    assert!(v["message"].as_str().unwrap().contains("accounts 4"), "{v}");
    // a deployed profile on the local stack
    let (s, v) = a.post("/runs", json!({ "profile": "smoke" })).await;
    assert_eq!((s, code(&v)), (StatusCode::CONFLICT, "stack_mismatch"));
    assert!(v["message"].is_string());

    *a.fake.not_fresh.lock().unwrap() = vec!["2 transits exist".into()];
    let (s, v) = a.post("/runs", json!({ "profile": "ci" })).await;
    assert_eq!((s, code(&v)), (StatusCode::CONFLICT, "stack_not_fresh"));
    assert!(v["message"].as_str().unwrap().contains("2 transits exist"));
    let (s, v) = a.get("/stack").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(
        v,
        json!({
            "stack": "local", "fresh": false, "reasons": ["2 transits exist"], "reset": null,
            "current_run": null
        })
    );
    assert!(a.get("/runs").await.1.as_array().unwrap().is_empty());
}

#[tokio::test]
async fn an_unknown_run_is_no_run_on_every_route() {
    let a = api(StackKind::Local);
    for path in [
        "/runs/x",
        "/runs/x/metrics",
        "/runs/x/metrics/stream",
        "/runs/x/findings",
        "/runs/x/results",
        "/runs/..%2Fetc",
    ] {
        let (s, v) = a.get(path).await;
        assert_eq!((s, code(&v)), (StatusCode::NOT_FOUND, "no_run"), "{path}");
    }
    let (s, v) = a.post("/runs/x/stop", json!({})).await;
    assert_eq!((s, code(&v)), (StatusCode::NOT_FOUND, "no_run"));
}

#[tokio::test]
async fn the_local_stack_is_fresh_and_cannot_be_reset() {
    let a = api(StackKind::Local);
    let (s, v) = a.get("/stack").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(
        v,
        json!({
            "stack": "local", "fresh": true, "reasons": [], "reset": null, "current_run": null
        })
    );
    let (s, v) = a.post("/stack/reset", json!({})).await;
    assert_eq!((s, code(&v)), (StatusCode::CONFLICT, "not_deployed"));
}

#[tokio::test]
async fn a_deployed_reset_reports_its_progress() {
    let a = api(StackKind::Deployed);
    let (s, _) = a.post("/stack/reset", json!({})).await;
    assert_eq!(s, StatusCode::ACCEPTED);
    let (_, v) = a.get("/stack").await;
    assert_eq!(v["stack"], "deployed");
    assert_eq!(v["reset"]["state"], "running");
    let (s, v) = a.post("/stack/reset", json!({})).await;
    assert_eq!((s, code(&v)), (StatusCode::CONFLICT, "reset_active"));
    a.fake.reset_gate.store(true, Ordering::SeqCst);
    let mut done = Value::Null;
    for _ in 0..500 {
        done = a.get("/stack").await.1;
        if done["reset"]["state"] == "done" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(done["reset"]["state"], "done", "{done}");
    assert_eq!(done["reset"]["step"], "waiting for health");

    // no reset while a run is not ended (a deployed profile, on the deployed stack)
    let (s, v) = a.post("/runs", json!({ "profile": "smoke" })).await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let id = v["run_id"].as_str().unwrap().to_string();
    let (s, v) = a.post("/stack/reset", json!({})).await;
    assert_eq!((s, code(&v)), (StatusCode::CONFLICT, "run_active"));
    assert_eq!(v["run_id"], id.as_str());
    a.control.stop(&id).unwrap();
    a.until(&id, "stopped").await;
}

#[tokio::test]
async fn host_content_type_and_origin_are_checked() {
    let a = api(StackKind::Local);
    let req = |host: &str| {
        Request::get("/profiles")
            .header(header::HOST, host)
            .body(Body::empty())
            .unwrap()
    };
    for host in ["evil.example:8090", "127.0.0.1:9999", "localhost"] {
        let (s, v) = a.call(req(host)).await;
        assert_eq!((s, code(&v)), (StatusCode::FORBIDDEN, "bad_host"), "{host}");
    }
    let (s, v) = a
        .call(Request::get("/profiles").body(Body::empty()).unwrap())
        .await;
    assert_eq!((s, code(&v)), (StatusCode::FORBIDDEN, "bad_host"));

    // a POST without the JSON content type: a form post
    let (s, v) = a
        .call(
            Request::post("/runs")
                .header(header::HOST, format!("127.0.0.1:{PORT}"))
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(Body::from("profile=ci"))
                .unwrap(),
        )
        .await;
    assert_eq!(
        (s, code(&v)),
        (StatusCode::UNSUPPORTED_MEDIA_TYPE, "bad_content_type")
    );
    let (s, v) = a
        .call(
            Request::post("/runs/x/stop")
                .header(header::HOST, format!("127.0.0.1:{PORT}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    assert_eq!(
        (s, code(&v)),
        (StatusCode::UNSUPPORTED_MEDIA_TYPE, "bad_content_type")
    );

    let post_from = |origin: &str| {
        Request::post("/runs")
            .header(header::HOST, format!("127.0.0.1:{PORT}"))
            .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
            .header(header::ORIGIN, origin)
            .body(Body::from(json!({ "profile": "nope" }).to_string()))
            .unwrap()
    };
    let (s, v) = a.call(post_from("http://evil.example")).await;
    assert_eq!((s, code(&v)), (StatusCode::FORBIDDEN, "bad_origin"));
    // its own origin and the UI's are accepted (here: on to the profile's 404)
    let (s, v) = a.call(post_from(&format!("http://127.0.0.1:{PORT}"))).await;
    assert_eq!((s, code(&v)), (StatusCode::NOT_FOUND, "no_profile"));
    let r = a.app.clone().oneshot(post_from(UI)).await.unwrap();
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(r.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN], UI);
    // the UI's preflight
    let r = a
        .app
        .clone()
        .oneshot(
            Request::options("/runs")
                .header(header::HOST, format!("127.0.0.1:{PORT}"))
                .header(header::ORIGIN, UI)
                .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::NO_CONTENT);
    assert_eq!(r.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN], UI);
    assert!(
        r.headers()[header::ACCESS_CONTROL_ALLOW_HEADERS]
            .to_str()
            .unwrap()
            .contains("content-type")
    );
}

/// The SSE events of a response, (event, data), until the stream closes.
async fn events(a: &Api, path: &str) -> Vec<(String, Value)> {
    events_from(&a.app, path).await
}

/// The SSE events of `app`'s answer to `path`, until the stream closes.
async fn events_from(app: &Router, path: &str) -> Vec<(String, Value)> {
    let r = app
        .clone()
        .oneshot(
            Request::get(path)
                .header(header::HOST, format!("127.0.0.1:{PORT}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert!(
        r.headers()[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("text/event-stream")
    );
    let bytes = tokio::time::timeout(Duration::from_secs(30), r.into_body().collect())
        .await
        .expect("the stream closes")
        .unwrap()
        .to_bytes();
    let text = String::from_utf8(bytes.to_vec()).unwrap();
    text.split("\n\n")
        .filter_map(|block| {
            let mut name = None;
            let mut data = String::new();
            for line in block.lines() {
                if let Some(n) = line.strip_prefix("event:") {
                    name = Some(n.trim().to_string());
                } else if let Some(d) = line.strip_prefix("data:") {
                    data.push_str(d.trim_start());
                }
            }
            Some((name?, serde_json::from_str(&data).ok()?))
        })
        .collect()
}

#[tokio::test]
async fn the_stream_sends_a_snapshot_each_second_then_ended_then_closes() {
    let a = api(StackKind::Local);
    let id = a.start().await;
    a.until(&id, "running").await;
    let fake = a.fake.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(2_500)).await;
        fake.release.store(true, Ordering::SeqCst);
    });
    let started = std::time::Instant::now();
    let got = events(&a, &format!("/runs/{id}/metrics/stream")).await;
    let names: Vec<&str> = got.iter().map(|(n, _)| n.as_str()).collect();
    let snapshots = names.iter().filter(|n| **n == "snapshot").count();
    assert!((2..=5).contains(&snapshots), "{names:?}");
    assert_eq!(names.last(), Some(&"ended"), "{names:?}");
    assert_eq!(names.iter().filter(|n| **n == "ended").count(), 1);
    assert!(got[0].1.get("throughput").is_some());
    let ended = &got.last().unwrap().1;
    assert_eq!(ended["state"], "passed");
    assert_eq!(ended["run_id"], id.as_str());
    assert!(started.elapsed() >= Duration::from_secs(2));

    // a past run sends `ended` at once
    let got = events(&a, &format!("/runs/{id}/metrics/stream")).await;
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].0, "ended");
    let b = api_over(StackKind::Local, a.runs.clone());
    let got = events(&b, &format!("/runs/{id}/metrics/stream")).await;
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].1["state"], "passed");
    std::mem::forget(b);
}

/// A request through a proxy carries no `Origin`: accepted on every method.
#[tokio::test]
async fn a_request_without_origin_passes() {
    let a = api(StackKind::Local);
    let (s, _) = a.get("/profiles").await;
    assert_eq!(s, StatusCode::OK);
    // `post` sends no Origin
    let id = a.start().await;
    let (s, _) = a.post(&format!("/runs/{id}/stop"), json!({})).await;
    assert_eq!(s, StatusCode::ACCEPTED);
    a.until(&id, "stopped").await;
}

/// `GET /runs`: the current run with its live state, and the past ones, newest first.
#[tokio::test]
async fn the_current_run_is_listed_with_the_past_ones_newest_first() {
    let a = api(StackKind::Local);
    let first = a.start().await;
    a.control.stop(&first).unwrap();
    a.until(&first, "stopped").await;
    // started within the same second: the list is ordered by `started_at`, which keeps
    // sub-second time, and the id takes a suffix
    let second = a.start().await;
    a.until(&second, "running").await;
    let (s, list) = a.get("/runs").await;
    assert_eq!(s, StatusCode::OK);
    let list = list.as_array().unwrap();
    assert_eq!(list.len(), 2, "{list:?}");
    assert_eq!(list[0]["run_id"], second.as_str());
    assert_eq!(list[0]["state"], "running");
    assert!(list[0].get("ended_at").is_none());
    assert_eq!(list[1]["run_id"], first.as_str());
    assert_eq!(list[1]["state"], "stopped");
    assert!(list[1]["ended_at"].is_string());
    a.control.stop(&second).unwrap();
    a.until(&second, "stopped").await;
}

// ---- The UI, served by the same API (plan 10b, Task 9) ----

/// A UI directory: index.html and one asset.
struct UiDir(PathBuf);

impl UiDir {
    fn new() -> UiDir {
        let dir = std::env::temp_dir().join(format!("hptp-ui-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(dir.join("assets")).unwrap();
        std::fs::write(
            dir.join("index.html"),
            "<!doctype html><title>hptp-load</title>",
        )
        .unwrap();
        std::fs::write(dir.join("assets/app-1.js"), "console.log(1)").unwrap();
        UiDir(dir)
    }
}

impl Drop for UiDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The API with the UI over `dir`, and `/prom` proxied to `prom` (the ledger nowhere).
fn ui_app(a: &Api, dir: Option<&UiDir>, prom: &str) -> Router {
    ledger_app(a, dir, prom, "http://127.0.0.1:9", "http://127.0.0.1:9")
}

/// The API with the UI over `dir`, `/prom` proxied to `prom`, `/ledger` to `ledger` and
/// `/ledger-commands` to `commands`.
fn ledger_app(a: &Api, dir: Option<&UiDir>, prom: &str, ledger: &str, commands: &str) -> Router {
    api::app(
        a.control.clone(),
        Access {
            port: PORT,
            ui_origin: None,
        },
        dir.map(|d| api::Ui {
            dir: d.0.clone(),
            prom_url: prom.into(),
            ledger_url: ledger.into(),
            ledger_commands_url: commands.into(),
        }),
    )
}

async fn send(app: &Router, req: Request<Body>) -> (StatusCode, axum::http::HeaderMap, String) {
    let r = app.clone().oneshot(req).await.unwrap();
    let status = r.status();
    let headers = r.headers().clone();
    let bytes = r.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        headers,
        String::from_utf8_lossy(&bytes).into_owned(),
    )
}

fn get_own(path: &str) -> Request<Body> {
    Request::get(path)
        .header(header::HOST, format!("127.0.0.1:{PORT}"))
        .body(Body::empty())
        .unwrap()
}

#[tokio::test]
async fn the_ui_is_served_with_an_spa_fallback() {
    let a = api(StackKind::Local);
    let dir = UiDir::new();
    let app = ui_app(&a, Some(&dir), "http://127.0.0.1:9");
    // no other site may frame the UI (its framing GET carries no Origin)
    let unframeable = |h: &axum::http::HeaderMap| {
        assert_eq!(h[header::X_FRAME_OPTIONS], "DENY");
        assert_eq!(h[header::CONTENT_SECURITY_POLICY], "frame-ancestors 'none'");
    };

    let (s, h, body) = send(&app, get_own("/")).await;
    unframeable(&h);
    assert_eq!(s, StatusCode::OK);
    assert!(body.contains("<title>hptp-load</title>"), "{body}");
    assert!(
        h[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("text/html")
    );

    let (s, h, body) = send(&app, get_own("/assets/app-1.js")).await;
    unframeable(&h);
    assert_eq!(s, StatusCode::OK);
    assert_eq!(body, "console.log(1)");
    assert!(
        h[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .contains("javascript")
    );

    // a path the app knows, not a file: index.html
    let (s, h, body) = send(&app, get_own("/live?run=x")).await;
    unframeable(&h);
    assert_eq!(s, StatusCode::OK);
    assert!(body.contains("<title>hptp-load</title>"), "{body}");
    // a missing file is not the app
    let (s, _, _) = send(&app, get_own("/assets/gone-2.js")).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    // nothing outside the directory
    let (s, _, body) = send(&app, get_own("/../Cargo.toml")).await;
    assert!(!body.contains("[package]"), "{s} {body}");
}

#[tokio::test]
async fn the_api_is_also_served_under_harness() {
    let a = api(StackKind::Local);
    let dir = UiDir::new();
    let app = ui_app(&a, Some(&dir), "http://127.0.0.1:9");
    let (s1, _, plain) = send(&app, get_own("/profiles")).await;
    let (s2, _, prefixed) = send(&app, get_own("/harness/profiles")).await;
    assert_eq!((s1, s2), (StatusCode::OK, StatusCode::OK));
    assert_eq!(plain, prefixed);
    assert!(plain.contains("\"ci\""), "{plain}");
    // a POST through the prefix, from the UI's own origin (the page served here)
    let r = Request::post("/harness/runs")
        .header(header::HOST, format!("127.0.0.1:{PORT}"))
        .header(header::ORIGIN, format!("http://127.0.0.1:{PORT}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({ "profile": "nope" }).to_string()))
        .unwrap();
    let (s, _, body) = send(&app, r).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    assert!(body.contains("no_profile"), "{body}");
    // an unknown API route under the prefix is not the app
    let (s, _, body) = send(&app, get_own("/harness/nope")).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    assert!(!body.contains("<title>"), "{body}");

    // the live stream through the prefix: snapshots, then `ended`, then the end
    let id = a.start().await;
    a.until(&id, "running").await;
    let fake = a.fake.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        fake.release.store(true, Ordering::SeqCst);
    });
    let got = events_from(&app, &format!("/harness/runs/{id}/metrics/stream")).await;
    let names: Vec<&str> = got.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(names.first(), Some(&"snapshot"), "{names:?}");
    assert_eq!(names.last(), Some(&"ended"), "{names:?}");
    assert_eq!(got.last().unwrap().1["run_id"], id.as_str());
}

/// A stub upstream (Prometheus, the ledger): answers with what it was asked (method, path,
/// query, Host, Origin, body).
async fn stub_prometheus() -> String {
    use axum::extract::OriginalUri;
    use axum::http::{HeaderMap, Method};
    let app = Router::new().fallback(
        |method: Method, uri: OriginalUri, headers: HeaderMap, body: String| async move {
            let h = |n: &str| headers.get(n).map(|v| v.to_str().unwrap().to_string());
            axum::Json(json!({
                "method": method.as_str(),
                "body": body,
                "content-type": h("content-type"),
                "path": uri.path(),
                "query": uri.query(),
                "host": h("host"),
                "origin": h("origin"),
                "authorization": h("authorization"),
                "x-hop": h("x-hop"),
                "x-kept": h("x-kept"),
                "expect": h("expect"),
            }))
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

#[tokio::test]
async fn prom_is_proxied_with_its_prefix_stripped() {
    let a = api(StackKind::Local);
    let dir = UiDir::new();
    let prom = stub_prometheus().await;
    let app = ui_app(&a, Some(&dir), &prom);
    let r = Request::get("/prom/api/v1/query?query=up%7Bjob%3D%22ledger%22%7D&time=1")
        .header(header::HOST, format!("127.0.0.1:{PORT}"))
        .header(header::ORIGIN, format!("http://127.0.0.1:{PORT}"))
        .body(Body::empty())
        .unwrap();
    let (s, h, body) = send(&app, r).await;
    assert_eq!(s, StatusCode::OK, "{body}");
    assert!(
        h[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("application/json")
    );
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["path"], "/api/v1/query");
    assert_eq!(v["query"], "query=up%7Bjob%3D%22ledger%22%7D&time=1");
    assert_eq!(v["host"], prom.trim_start_matches("http://"));
    assert_eq!(v["origin"], Value::Null);

    // the path as sent, not decoded; credentials, `Expect` and what `Connection` names dropped
    let r = Request::get("/prom/api/v1/label/a%2Fb/values")
        .header(header::HOST, format!("127.0.0.1:{PORT}"))
        .header(header::AUTHORIZATION, "Bearer secret")
        .header(header::CONNECTION, "x-hop")
        .header("x-hop", "1")
        .header("x-kept", "1")
        .header(header::EXPECT, "100-continue")
        .body(Body::empty())
        .unwrap();
    let (s, _, body) = send(&app, r).await;
    assert_eq!(s, StatusCode::OK, "{body}");
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["path"], "/api/v1/label/a%2Fb/values");
    assert_eq!(v["authorization"], Value::Null);
    assert_eq!(v["x-hop"], Value::Null);
    assert_eq!(v["expect"], Value::Null);
    assert_eq!(v["x-kept"], "1");

    // Prometheus off: 502, which the UI shows as metrics off
    let off = ui_app(&a, Some(&dir), "http://127.0.0.1:9");
    let (s, _, body) = send(&off, get_own("/prom/api/v1/query?query=up")).await;
    assert_eq!(s, StatusCode::BAD_GATEWAY, "{body}");
}

/// The account pages (account UI spec, D8): `/ledger/*` to the query API, `/ledger-commands/*`
/// to the command API, with the body and its type; `502` when the ledger does not answer.
#[tokio::test]
async fn the_ledger_is_proxied_with_its_prefix_stripped_and_the_body_forwarded() {
    let a = api(StackKind::Local);
    let dir = UiDir::new();
    let (ledger, commands) = (stub_prometheus().await, stub_prometheus().await);
    let app = ledger_app(&a, Some(&dir), "http://127.0.0.1:9", &ledger, &commands);
    let (s, _, body) = send(&app, get_own("/ledger/accounts?limit=20&after=7")).await;
    assert_eq!(s, StatusCode::OK, "{body}");
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["method"], "GET");
    assert_eq!(v["path"], "/accounts");
    assert_eq!(v["query"], "limit=20&after=7");
    assert_eq!(v["host"], ledger.trim_start_matches("http://"));

    let post = |path: &str| {
        Request::post(path)
            .header(header::HOST, format!("127.0.0.1:{PORT}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"amount":"10.00"}"#))
            .unwrap()
    };
    for (path, upstream, expected) in [
        (
            "/ledger/accounts/3/deposits/preview",
            &ledger,
            "/accounts/3/deposits/preview",
        ),
        (
            "/ledger-commands/accounts/3/deposits",
            &commands,
            "/accounts/3/deposits",
        ),
    ] {
        let (s, _, body) = send(&app, post(path)).await;
        assert_eq!(s, StatusCode::OK, "{path}: {body}");
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["method"], "POST", "{path}");
        assert_eq!(v["path"], expected, "{path}");
        assert_eq!(v["body"], r#"{"amount":"10.00"}"#, "{path}");
        assert_eq!(v["content-type"], "application/json", "{path}");
        assert_eq!(v["host"], upstream.trim_start_matches("http://"), "{path}");
    }
    // a form post is refused before it is forwarded (the guard's 415)
    let r = Request::post("/ledger-commands/accounts/3/deposits")
        .header(header::HOST, format!("127.0.0.1:{PORT}"))
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from("amount=10"))
        .unwrap();
    assert_eq!(send(&app, r).await.0, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    // only a deposit's or a withdrawal's post is proxied: no read, no opening
    let (s, _, _) = send(&app, get_own("/ledger-commands/accounts/3/deposits")).await;
    assert_eq!(s, StatusCode::METHOD_NOT_ALLOWED);
    for path in [
        "/ledger-commands/accounts",
        "/ledger-commands/accounts/3/other",
    ] {
        let (s, _, body) = send(&app, post(path)).await;
        assert_ne!(s, StatusCode::OK, "{path}: {body}");
        assert!(
            !body.contains("\"method\""),
            "{path} reached the ledger: {body}"
        );
    }

    // the ledger off: 502
    let off = ui_app(&a, Some(&dir), "http://127.0.0.1:9");
    let (s, _, body) = send(&off, get_own("/ledger/product")).await;
    assert_eq!(s, StatusCode::BAD_GATEWAY, "{body}");
    assert!(body.contains("the ledger"), "{body}");
    let (s, _, _) = send(&off, post("/ledger-commands/accounts/3/deposits")).await;
    assert_eq!(s, StatusCode::BAD_GATEWAY);
}

#[tokio::test]
async fn the_ui_refuses_a_foreign_host_or_origin() {
    let a = api(StackKind::Local);
    let dir = UiDir::new();
    let prom = stub_prometheus().await;
    let app = ui_app(&a, Some(&dir), &prom);
    for path in [
        "/",
        "/assets/app-1.js",
        "/harness/profiles",
        "/prom/api/v1/query?query=up",
        "/ledger/accounts",
    ] {
        let r = Request::get(path)
            .header(header::HOST, "evil.example:8090")
            .body(Body::empty())
            .unwrap();
        let (s, _, body) = send(&app, r).await;
        assert_eq!(s, StatusCode::FORBIDDEN, "{path}");
        assert!(body.contains("bad_host"), "{path}: {body}");
        let r = Request::get(path)
            .header(header::HOST, format!("127.0.0.1:{PORT}"))
            .header(header::ORIGIN, "http://evil.example")
            .body(Body::empty())
            .unwrap();
        let (s, _, body) = send(&app, r).await;
        assert_eq!(s, StatusCode::FORBIDDEN, "{path}");
        assert!(body.contains("bad_origin"), "{path}: {body}");
    }
    // the page's own origins pass, localhost too
    let r = Request::get("/")
        .header(header::HOST, format!("localhost:{PORT}"))
        .header(header::ORIGIN, format!("http://localhost:{PORT}"))
        .body(Body::empty())
        .unwrap();
    assert_eq!(send(&app, r).await.0, StatusCode::OK);
}

#[tokio::test]
async fn without_a_ui_directory_only_the_api_is_served() {
    let a = api(StackKind::Local);
    let app = ui_app(&a, None, "http://127.0.0.1:9");
    assert_eq!(send(&app, get_own("/")).await.0, StatusCode::NOT_FOUND);
    assert_eq!(
        send(&app, get_own("/harness/profiles")).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send(&app, get_own("/prom/api/v1/query")).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(send(&app, get_own("/profiles")).await.0, StatusCode::OK);
}

/// Plan 11: the worker shape. `worker_containers` is 1–8, and the total of workers
/// (`workers` × `worker_containers`) at most 128.
#[tokio::test]
async fn a_worker_shape_out_of_range_is_refused() {
    let a = api(StackKind::Deployed);
    for o in [
        json!({ "worker_containers": 0 }),
        json!({ "worker_containers": 9 }),
        json!({ "workers": 64, "worker_containers": 3 }),
        json!({ "workers": 17, "worker_containers": 8 }),
    ] {
        let (s, v) = a
            .post("/runs", json!({ "profile": "smoke", "overrides": o }))
            .await;
        assert_eq!(
            (s, code(&v)),
            (StatusCode::BAD_REQUEST, "bad_override"),
            "{o}"
        );
        assert!(v["message"].is_string(), "{v}");
    }
    let (_, v) = a
        .post(
            "/runs",
            json!({ "profile": "smoke", "overrides": { "workers": 64, "worker_containers": 3 } }),
        )
        .await;
    let m = v["message"].as_str().unwrap();
    assert!(m.contains("192") && m.contains("128"), "{m}");
}

/// Final review A, I1: the run's effective shape (the stack's default workers when not given)
/// must fit PostgreSQL's `max_connections` with its apis' connections.
#[tokio::test]
async fn a_run_past_the_connection_budget_is_refused() {
    let a = api(StackKind::Deployed);
    *a.fake.default_workers.lock().unwrap() = 64;
    let (s, v) = a
        .post(
            "/runs",
            json!({ "profile": "smoke",
                    "overrides": { "worker_containers": 1, "api_replicas": 4,
                                   "api_db_connections": 64 } }),
        )
        .await;
    assert_eq!(
        (s, code(&v)),
        (StatusCode::BAD_REQUEST, "bad_override"),
        "{v}"
    );
    let m = v["message"].as_str().unwrap();
    assert!(m.contains("max_connections"), "{m}");
}

#[tokio::test]
async fn a_deployed_runs_params_carry_its_worker_shape() {
    let a = api(StackKind::Deployed);
    let (s, v) = a
        .post(
            "/runs",
            json!({ "profile": "smoke", "overrides": { "workers": 32, "worker_containers": 4 } }),
        )
        .await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let id = v["run_id"].as_str().unwrap().to_string();
    a.until(&id, "running").await;
    let (_, shape) = a.fake.given.lock().unwrap().clone().unwrap();
    assert_eq!(
        shape,
        WorkerShape {
            workers: 32,
            containers: 4,
            group: 10,
            max_lines_per_s: 0,
        }
    );
    a.control.stop(&id).unwrap();
    a.until(&id, "stopped").await;
    let (s, r) = a.get(&format!("/runs/{id}/results")).await;
    assert_eq!(s, StatusCode::OK, "{r}");
    assert_eq!(r["params"]["workers"], 32);
    assert_eq!(r["params"]["worker_containers"], 4);
    assert_eq!(r["params"]["workers_total"], 128);
}

#[tokio::test]
async fn a_local_stack_runs_one_worker_container_only() {
    let a = api(StackKind::Local);
    let (s, v) = a
        .post(
            "/runs",
            json!({ "profile": "ci", "overrides": { "worker_containers": 2 } }),
        )
        .await;
    assert_eq!(
        (s, code(&v)),
        (StatusCode::BAD_REQUEST, "bad_override"),
        "{v}"
    );
    assert!(
        v["message"].as_str().unwrap().contains("worker_containers"),
        "{v}"
    );
    // one is the local stack's shape: accepted
    let (s, v) = a
        .post(
            "/runs",
            json!({ "profile": "ci", "overrides": { "worker_containers": 1 } }),
        )
        .await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let id = v["run_id"].as_str().unwrap().to_string();
    a.control.stop(&id).unwrap();
    a.until(&id, "stopped").await;
}

/// The total is checked as the run would have it: a missing `workers` is the stack's default
/// (on the deployed stack the last run's, or `.env`'s `WORKERS`), not 1.
#[tokio::test]
async fn the_worker_total_counts_the_stacks_default_workers() {
    let a = api(StackKind::Deployed);
    *a.fake.default_workers.lock().unwrap() = 64;
    let (s, v) = a
        .post(
            "/runs",
            json!({ "profile": "smoke", "overrides": { "worker_containers": 3 } }),
        )
        .await;
    assert_eq!(
        (s, code(&v)),
        (StatusCode::BAD_REQUEST, "bad_override"),
        "{v}"
    );
    let m = v["message"].as_str().unwrap();
    assert!(
        m.contains("64") && m.contains("192") && m.contains("128"),
        "{m}"
    );
    // two containers of the default 64: 128, accepted
    let (s, v) = a
        .post(
            "/runs",
            json!({ "profile": "smoke", "overrides": { "worker_containers": 2 } }),
        )
        .await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let id = v["run_id"].as_str().unwrap().to_string();
    a.until(&id, "running").await;
    let (_, shape) = a.fake.given.lock().unwrap().clone().unwrap();
    assert_eq!(
        shape,
        WorkerShape {
            workers: 64,
            containers: 2,
            group: 10,
            max_lines_per_s: 0,
        }
    );
    a.control.stop(&id).unwrap();
    a.until(&id, "stopped").await;
}

/// Profiling plan, Task 10: a deployed run's params carry the api's settings and the
/// `[profiling]` table, overrides applied.
#[tokio::test]
async fn a_deployed_runs_params_carry_the_api_and_profiling_settings() {
    let a = api(StackKind::Deployed);
    let (s, v) = a
        .post(
            "/runs",
            json!({ "profile": "smoke", "overrides": {
                "api_replicas": 3, "api_db_connections": 8, "prepared_statements": true,
                "profiling": { "enabled": true }
            } }),
        )
        .await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let id = v["run_id"].as_str().unwrap().to_string();
    a.until(&id, "running").await;
    let (profile, _) = a.fake.given.lock().unwrap().clone().unwrap();
    assert_eq!(
        (
            profile.api_replicas,
            profile.api_db_connections,
            profile.prepared_statements,
            profile.profiling.enabled
        ),
        (3, 8, true, true)
    );
    a.control.stop(&id).unwrap();
    a.until(&id, "stopped").await;
    let (_, r) = a.get(&format!("/runs/{id}/results")).await;
    assert_eq!(r["params"]["api_replicas"], 3);
    assert_eq!(r["params"]["api_db_connections"], 8);
    assert_eq!(r["params"]["prepared_statements"], true);
    assert_eq!(r["params"]["profiling"]["enabled"], true);
    assert_eq!(r["params"]["profiling"]["wait_sample_hz"], 10);
    // out of range: refused
    for o in [
        json!({ "api_replicas": 0 }),
        json!({ "api_replicas": 9 }),
        json!({ "api_db_connections": 65 }),
        json!({ "prepared_statements": 1 }),
        json!({ "profiling": { "wait_sample_hz": 0 } }),
    ] {
        let (s, v) = a
            .post("/runs", json!({ "profile": "smoke", "overrides": o }))
            .await;
        assert_eq!(
            (s, code(&v)),
            (StatusCode::BAD_REQUEST, "bad_override"),
            "{o}"
        );
    }
}

/// The local stack runs the ledger in-process: one api, 1 to 8 pool connections, no statement
/// cache; and it has neither `auto_explain` nor the run-start database setup, so its results
/// record the database extras as off.
#[tokio::test]
async fn a_local_run_refuses_the_api_settings_and_records_the_extras_off() {
    let a = api(StackKind::Local);
    for o in [
        json!({ "api_replicas": 2 }),
        json!({ "api_db_connections": 9 }),
        json!({ "prepared_statements": true }),
    ] {
        let (s, v) = a
            .post("/runs", json!({ "profile": "ci", "overrides": o }))
            .await;
        assert_eq!(
            (s, code(&v)),
            (StatusCode::BAD_REQUEST, "bad_override"),
            "{o}"
        );
        assert!(v["message"].as_str().unwrap().contains("local"), "{v}");
    }
    // a pool of 4 is accepted, and the run records it
    let (s, v) = a
        .post(
            "/runs",
            json!({ "profile": "ci", "overrides": { "api_db_connections": 4 } }),
        )
        .await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let id = v["run_id"].as_str().unwrap().to_string();
    a.until(&id, "running").await;
    let (profile, _) = a.fake.given.lock().unwrap().clone().unwrap();
    assert_eq!(profile.api_db_connections, 4);
    a.control.stop(&id).unwrap();
    a.until(&id, "stopped").await;
    let (_, r) = a.get(&format!("/runs/{id}/results")).await;
    assert_eq!(r["params"]["api_db_connections"], 4, "{r}");
    let (s, v) = a
        .post(
            "/runs",
            json!({ "profile": "ci", "overrides": { "profiling": { "enabled": true } } }),
        )
        .await;
    assert_eq!(s, StatusCode::CREATED, "{v}");
    let id = v["run_id"].as_str().unwrap().to_string();
    a.control.stop(&id).unwrap();
    a.until(&id, "stopped").await;
    let (_, r) = a.get(&format!("/runs/{id}/results")).await;
    let off: Vec<&str> = r["profile"]["off"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    for part in [
        "auto_explain",
        "track_planning",
        "pg_stat_statements",
        "db_waits",
        "docker_stats",
    ] {
        assert!(off.contains(&part), "{part}: {r}");
    }
    assert_eq!(r["profile"]["taken"], json!([]), "{r}");
    // the snapshot's database waits: none, the sampler never ran
    assert_eq!(r["snapshot"]["db_waits"], json!([]), "{r}");
}

/// Profiling plan, Task 13: `GET /runs/{id}/profile` is a 404 while the run runs, then the
/// report's JSON; the report's files are in the run's folder (Prometheus off here).
#[tokio::test]
async fn the_profile_report_is_served_once_the_run_ends() {
    let a = api(StackKind::Local);
    let id = a.start().await;
    a.until(&id, "running").await;
    let (s, v) = a.get(&format!("/runs/{id}/profile")).await;
    assert_eq!((s, code(&v)), (StatusCode::NOT_FOUND, "no_report"), "{v}");
    a.fake.release.store(true, Ordering::SeqCst);
    a.until(&id, "passed").await;
    let (s, v) = a.get(&format!("/runs/{id}/profile")).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["run_id"], id.as_str());
    assert_eq!(v["prometheus"]["on"], false);
    assert!(
        v["workers"]["off"]
            .as_str()
            .unwrap()
            .contains("Prometheus was off")
    );
    // also under /harness for the UI, and from the files once another run is current
    let md = std::fs::read_to_string(a.runs.join(&id).join("profile.md")).unwrap();
    assert!(md.contains("**Prometheus was off**"), "{md}");
    let (s, _) = a.get("/runs/no-such-run/profile").await;
    assert_eq!(s, StatusCode::NOT_FOUND);
}

/// Profiling plan, Task 13: a run that fails with an error still writes its report.
#[tokio::test]
async fn a_failed_run_still_writes_its_profile_report() {
    let a = api(StackKind::Local);
    a.fake.fail.store(true, Ordering::SeqCst);
    let id = a.start().await;
    a.until(&id, "running").await;
    a.fake.release.store(true, Ordering::SeqCst);
    a.until(&id, "failed").await;
    let (s, v) = a.get(&format!("/runs/{id}/profile")).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["state"], "failed");
    assert_eq!(v["error"], "the stack went away");
    assert!(a.runs.join(&id).join("profile.md").is_file());
}

/// Final review B, I5: `GET /runs/{id}/files/{name}` serves a run's flame graphs,
/// `auto_explain.log` and `profile.md`, and nothing else: no other name, no path separator,
/// no `..`. A flame graph carries JavaScript: it is sandboxed and never sniffed.
#[tokio::test]
async fn a_runs_report_files_are_served_and_nothing_else() {
    let a = api(StackKind::Local);
    let id = a.start().await;
    a.until(&id, "running").await;
    a.fake.release.store(true, Ordering::SeqCst);
    a.until(&id, "passed").await;
    let dir = a.runs.join(&id);
    let svg = "<svg><script>alert(1)</script></svg>";
    std::fs::write(dir.join("flame-api-3f2a9c1d7e44.svg"), svg).unwrap();
    std::fs::write(dir.join("auto_explain.log"), "duration: 7.5 ms plan:\n").unwrap();
    std::fs::write(a.runs.join("secret.txt"), "no").unwrap();
    // the UI's app serves the API under /harness too
    let ui = UiDir::new();
    let with_ui = ui_app(&a, Some(&ui), "http://127.0.0.1:9");
    for (name, kind, body) in [
        ("flame-api-3f2a9c1d7e44.svg", "image/svg+xml", svg),
        (
            "auto_explain.log",
            "text/plain; charset=utf-8",
            "duration: 7.5 ms plan:\n",
        ),
        ("profile.md", "text/markdown; charset=utf-8", ""),
    ] {
        for (app, prefix) in [(&a.app, ""), (&with_ui, "/harness")] {
            let (s, h, text) =
                send(app, get_own(&format!("{prefix}/runs/{id}/files/{name}"))).await;
            assert_eq!(s, StatusCode::OK, "{prefix} {name}: {text}");
            assert_eq!(h[header::CONTENT_TYPE], kind, "{name}");
            assert_eq!(h["x-content-type-options"], "nosniff", "{name}");
            assert_eq!(h["content-security-policy"], "sandbox", "{name}");
            assert!(text.starts_with(body), "{name}: {text}");
        }
    }
    // names not on the list, separators, `..`: refused, whether or not such a file exists
    for name in [
        "results.json",
        "profile.json",
        "flame-api.txt",
        "flame-.svg",
        "flame-api-..svg",
        "..%2Fsecret.txt",
        "flame-api-%2E%2E%2Fsecret.svg",
        "flame-api-a%2Fb.svg",
        "flame-api-a%5Cb.svg",
        "..",
    ] {
        let (s, v) = a.get(&format!("/runs/{id}/files/{name}")).await;
        assert_eq!(
            (s, code(&v)),
            (StatusCode::BAD_REQUEST, "bad_request"),
            "{name}: {v}"
        );
    }
    // listed but not written: 404; an unknown run: 404
    let (s, v) = a.get(&format!("/runs/{id}/files/flame-worker-x.svg")).await;
    assert_eq!((s, code(&v)), (StatusCode::NOT_FOUND, "no_file"), "{v}");
    let (s, v) = a.get("/runs/no-such-run/files/profile.md").await;
    assert_eq!((s, code(&v)), (StatusCode::NOT_FOUND, "no_run"), "{v}");
    let (s, _) = a.get("/runs/..%2F/files/profile.md").await;
    assert_eq!(s, StatusCode::NOT_FOUND);
}

/// Plan 13: the staircase's start checks answer `bad_override`: too few accounts for the stair,
/// a history on a closed shape, a staircase over a profile with faults.
#[tokio::test]
async fn a_staircase_that_cannot_run_is_refused() {
    let a = api(StackKind::Deployed);
    let stair = json!({ "staircase": { "start": 100.0, "step": 100.0, "steps": 2,
                                       "step_secs": 20 } });
    for (profile, o) in [
        ("staircase", json!({ "accounts": 10 })),
        ("smoke", json!({ "history_per_account": 10 })),
        ("soak", json!({ "shape": stair })),
        ("staircase", json!({ "history_per_account": 10_001 })),
    ] {
        let (s, v) = a
            .post("/runs", json!({ "profile": profile, "overrides": o }))
            .await;
        assert_eq!(
            (s, code(&v)),
            (StatusCode::BAD_REQUEST, "bad_override"),
            "{profile} {o}: {v}"
        );
    }
}

/// Batch intake: the batch profile's own rules hold on the effective profile, so a staircase
/// override (which a batch run would never send) is refused with `bad_override`.
#[tokio::test]
async fn a_batch_run_with_a_staircase_override_is_refused() {
    let a = api(StackKind::Deployed);
    let stair = json!({ "staircase": { "start": 100.0, "step": 100.0, "steps": 2,
                                       "step_secs": 20 } });
    let (s, v) = a
        .post(
            "/runs",
            json!({ "profile": "batch", "overrides": { "shape": stair } }),
        )
        .await;
    assert_eq!(
        (s, code(&v)),
        (StatusCode::BAD_REQUEST, "bad_override"),
        "{v}"
    );
    assert!(v.to_string().contains("batch run"), "{v}");
}
