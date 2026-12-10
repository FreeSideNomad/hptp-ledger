//! The deployed stack's worker shape (plan 11, Task 6): `Deployed` with its `docker` runner
//! replaced by a fake that records every call and answers `ps` and `inspect` from fixtures.
//! No stack, no Docker.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use futures::future::BoxFuture;
use harness::control::WorkerShape;
use harness::stack::Stack;
use harness::stack::deployed::{Deployed, Reach, RunOutput, Runner};

/// One `docker` call: its arguments and the environment it set (`None`: removed).
type Call = (Vec<String>, Vec<(String, Option<String>)>);

/// A fake `docker`: the containers each service runs (all running and healthy), and each
/// container's environment.
#[derive(Default)]
struct Fake {
    calls: Mutex<Vec<Call>>,
    containers: Mutex<Vec<(String, String)>>,
    env: Mutex<BTreeMap<String, Vec<String>>>,
}

impl Fake {
    fn new(containers: &[(&str, &str, &[String])]) -> Arc<Fake> {
        let f = Fake::default();
        for (service, id, env) in containers {
            f.containers
                .lock()
                .unwrap()
                .push((service.to_string(), id.to_string()));
            f.env.lock().unwrap().insert(id.to_string(), env.to_vec());
        }
        Arc::new(f)
    }

    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }

    /// The compose calls, each as its arguments after the project directory.
    fn compose_calls(&self) -> Vec<Call> {
        self.calls()
            .into_iter()
            .filter(|(a, _)| a.first().map(String::as_str) == Some("compose"))
            .map(|(a, env)| {
                let at = a
                    .iter()
                    .position(|x| x == "--project-directory")
                    .expect("--project-directory");
                (a[at + 2..].to_vec(), env)
            })
            .collect()
    }

    fn answer(&self, args: &[String]) -> String {
        let containers = self.containers.lock().unwrap().clone();
        if args.first().map(String::as_str) == Some("compose") {
            let Some(ps) = args.iter().position(|a| a == "ps") else {
                return String::new();
            };
            // the services named after the flags (none: all)
            let mut named = vec![];
            let mut i = ps + 1;
            while i < args.len() {
                match args[i].as_str() {
                    "--format" => i += 1,
                    a if a.starts_with('-') => {}
                    a => named.push(a.to_string()),
                }
                i += 1;
            }
            let mine = containers
                .iter()
                .filter(|(s, _)| named.is_empty() || named.contains(s));
            if args.iter().any(|a| a == "json") {
                return mine
                    .map(|(s, id)| {
                        serde_json::json!({
                            "ID": id, "Service": s, "State": "running", "Health": "healthy"
                        })
                        .to_string()
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
            }
            return mine
                .map(|(_, id)| id.clone())
                .collect::<Vec<_>>()
                .join("\n");
        }
        if args.first().map(String::as_str) == Some("inspect") {
            let id = args.last().unwrap();
            let format = &args[2];
            if format.contains("Config.Env") {
                let env = self
                    .env
                    .lock()
                    .unwrap()
                    .get(id)
                    .cloned()
                    .unwrap_or_default();
                return serde_json::to_string(&env).unwrap();
            }
            if format.contains("State.Status") {
                return "exited 0".into();
            }
            if format.contains("RestartCount") {
                return "0".into();
            }
            if format.contains("Image") {
                return "sha256:fake".into();
            }
        }
        String::new()
    }
}

impl Runner for Fake {
    fn run(
        &self,
        args: Vec<String>,
        env: Vec<(String, Option<String>)>,
    ) -> BoxFuture<'_, std::io::Result<RunOutput>> {
        let stdout = self.answer(&args);
        self.calls.lock().unwrap().push((args, env));
        Box::pin(async move {
            Ok(RunOutput {
                success: true,
                stdout,
                stderr: String::new(),
            })
        })
    }
}

/// A stack directory: the repository's `.env`, and a product in its `products/`.
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        let d = std::env::temp_dir().join(format!("hptp-shape-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(d.join("products")).unwrap();
        let env = std::fs::read_to_string(
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../deploy/stack/.env"),
        )
        .unwrap();
        std::fs::write(d.join(".env"), env).unwrap();
        std::fs::write(d.join("products/corrected.json"), "{}").unwrap();
        Dir(d)
    }

    fn deployed(&self, fake: &Arc<Fake>) -> Deployed {
        Deployed::with_runner(self.0.clone(), Reach::Host, fake.clone()).unwrap()
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const PRODUCT: &str = "/app/products/everyday_savings.v2.json";
const CORRECTED: &str = "/app/stack-products/corrected.json";

fn env_of(workers: &str, product: &str) -> Vec<String> {
    vec![
        format!("WORKERS={workers}"),
        format!("PRODUCT_PATH={product}"),
    ]
}

fn get<'a>(env: &'a [(String, Option<String>)], name: &str) -> Option<&'a str> {
    env.iter()
        .find(|(k, _)| k == name)
        .and_then(|(_, v)| v.as_deref())
}

fn shape(workers: u32, containers: u32) -> WorkerShape {
    WorkerShape {
        workers,
        containers,
    }
}

#[tokio::test]
async fn every_compose_call_carries_the_worker_shape() {
    let dir = Dir::new();
    let e = env_of("4", PRODUCT);
    let fake = Fake::new(&[
        ("api", "a1", &e),
        ("worker", "w1", &e),
        ("worker", "w2", &e),
        ("sweep", "s1", &e),
    ]);
    let d = dir.deployed(&fake);
    d.apply_shape(shape(4, 2)).await.unwrap();
    d.faults().restart_ledger(None, true).await.unwrap();
    let compose = fake.compose_calls();
    assert!(compose.len() >= 4, "{compose:?}");
    for (args, env) in compose {
        assert_eq!(get(&env, "WORKERS"), Some("4"), "{args:?}");
        assert_eq!(get(&env, "WORKER_CONTAINERS"), Some("2"), "{args:?}");
        assert_eq!(get(&env, "PRODUCT_PATH"), Some(PRODUCT), "{args:?}");
    }
}

#[tokio::test]
async fn the_shape_check_names_the_container_count() {
    let dir = Dir::new();
    let e = env_of("4", PRODUCT);
    let fake = Fake::new(&[("api", "a1", &e), ("worker", "w1", &e)]);
    let d = dir.deployed(&fake);
    let err = d.check_shape(4, 2).await.unwrap_err();
    assert!(
        err.contains("1 worker container") && err.contains("not 2"),
        "{err}"
    );
}

#[tokio::test]
async fn the_shape_check_fails_when_one_container_runs_other_workers() {
    let dir = Dir::new();
    let fake = Fake::new(&[
        ("worker", "w1", &env_of("4", PRODUCT)),
        ("worker", "w2", &env_of("8", PRODUCT)),
    ]);
    let d = dir.deployed(&fake);
    let err = d.check_shape(4, 2).await.unwrap_err();
    assert!(err.contains("w2") && err.contains("WORKERS=8"), "{err}");
    // the same containers, each as asked: no difference
    let fake = Fake::new(&[
        ("worker", "w1", &env_of("4", PRODUCT)),
        ("worker", "w2", &env_of("4", PRODUCT)),
    ]);
    dir.deployed(&fake).check_shape(4, 2).await.unwrap();
}

#[tokio::test]
async fn a_ledger_restart_stops_and_starts_api_worker_and_sweep() {
    let dir = Dir::new();
    let e = env_of("4", CORRECTED);
    for graceful in [true, false] {
        let fake = Fake::new(&[("api", "a1", &e), ("worker", "w1", &e), ("sweep", "s1", &e)]);
        let d = dir.deployed(&fake);
        d.faults()
            .restart_ledger(Some(&dir.0.join("products/corrected.json")), graceful)
            .await
            .unwrap();
        let compose = fake.compose_calls();
        let first = if graceful { "stop" } else { "kill" };
        let stop = compose
            .iter()
            .position(|(a, _)| a.first().map(String::as_str) == Some(first))
            .unwrap_or_else(|| panic!("no {first}: {compose:?}"));
        assert_eq!(compose[stop].0, [first, "api", "worker", "sweep"]);
        let up = compose
            .iter()
            .position(|(a, _)| a.first().map(String::as_str) == Some("up"))
            .expect("an up");
        assert!(stop < up, "{compose:?}");
        assert_eq!(
            compose[up].0,
            ["up", "-d", "--no-deps", "api", "worker", "sweep"]
        );
        assert_eq!(get(&compose[up].1, "PRODUCT_PATH"), Some(CORRECTED));
        if !graceful {
            assert!(!compose.iter().any(|(a, _)| a[0] == "stop"), "{compose:?}");
        }
    }
}

#[tokio::test]
async fn applying_the_shape_never_starts_the_one_shot_services() {
    let dir = Dir::new();
    let e = env_of("16", PRODUCT);
    let fake = Fake::new(&[
        ("worker", "w1", &e),
        ("worker", "w2", &e),
        ("worker", "w3", &e),
    ]);
    let d = dir.deployed(&fake);
    d.apply_shape(shape(16, 3)).await.unwrap();
    let compose = fake.compose_calls();
    let ups: Vec<_> = compose.iter().filter(|(a, _)| a[0] == "up").collect();
    assert_eq!(ups.len(), 1, "{compose:?}");
    assert_eq!(ups[0].0, ["up", "-d", "--no-deps", "worker"]);
    assert_eq!(get(&ups[0].1, "WORKERS"), Some("16"));
    assert_eq!(get(&ups[0].1, "WORKER_CONTAINERS"), Some("3"));
    assert_eq!(d.workers(), 16);
}

#[tokio::test]
async fn the_stack_is_ready_once_api_and_sweep_are_healthy() {
    let dir = Dir::new();
    let e = env_of("4", PRODUCT);
    let fake = Fake::new(&[
        ("migrate", "m1", &e),
        ("init", "i1", &e),
        ("api", "a1", &e),
        ("sweep", "s1", &e),
    ]);
    let d = dir.deployed(&fake);
    d.wait_ready().await.unwrap();
    let health: Vec<_> = fake
        .compose_calls()
        .into_iter()
        .filter(|(a, _)| a.iter().any(|x| x == "json"))
        .map(|(a, _)| a)
        .collect();
    assert_eq!(
        health,
        [["ps", "-a", "--format", "json", "api", "sweep"]],
        "{health:?}"
    );
}

/// The project the harness runs in (`COMPOSE_PROJECT_NAME`, which compose sets in `load`) goes
/// on every compose call, so a profiling stack's faults and resets never reach `hptp-stack`.
#[tokio::test]
async fn every_compose_call_carries_the_compose_project() {
    let dir = Dir::new();
    let e = env_of("4", PRODUCT);
    let fake = Fake::new(&[("api", "a1", &e), ("worker", "w1", &e), ("sweep", "s1", &e)]);
    let d = dir
        .deployed(&fake)
        .with_project(Some("hptp-prof".to_string()));
    d.apply_shape(shape(4, 1)).await.unwrap();
    d.apply_api_replicas(0).await.unwrap();
    d.faults().restart_ledger(None, true).await.unwrap();
    let compose = fake.compose_calls();
    assert!(compose.len() >= 4, "{compose:?}");
    for (args, env) in compose {
        assert_eq!(
            get(&env, "COMPOSE_PROJECT_NAME"),
            Some("hptp-prof"),
            "{args:?}"
        );
    }
    // unset: nothing is passed (compose's own default, the file's `name`, applies)
    let d = dir.deployed(&fake).with_project(None);
    d.apply_shape(shape(4, 1)).await.unwrap();
    let last = fake.compose_calls().pop().unwrap();
    assert!(!last.1.iter().any(|(k, _)| k == "COMPOSE_PROJECT_NAME"));
}

#[tokio::test]
async fn applying_the_api_replicas_starts_only_api_extra() {
    let dir = Dir::new();
    let e = env_of("4", PRODUCT);
    let fake = Fake::new(&[
        ("api", "a1", &e),
        ("api-extra", "x1", &e),
        ("api-extra", "x2", &e),
    ]);
    let d = dir.deployed(&fake);
    assert_eq!(d.api_extra(), 0);
    d.apply_api_replicas(2).await.unwrap();
    assert_eq!(d.api_extra(), 2);
    let compose = fake.compose_calls();
    let ups: Vec<_> = compose.iter().filter(|(a, _)| a[0] == "up").collect();
    assert_eq!(ups.len(), 1, "{compose:?}");
    assert_eq!(ups[0].0, ["up", "-d", "--no-deps", "api-extra"]);
    assert_eq!(get(&ups[0].1, "API_EXTRA"), Some("2"));
    // every compose call after it keeps the count
    for (args, env) in &compose {
        assert_eq!(get(env, "API_EXTRA"), Some("2"), "{args:?}");
    }
}

#[tokio::test]
async fn too_few_api_extra_containers_are_not_ready() {
    let dir = Dir::new();
    let e = env_of("4", PRODUCT);
    let fake = Fake::new(&[("api-extra", "x1", &e)]);
    let d = dir.deployed(&fake);
    // 2 asked, 1 runs: the wait would run out its limit, so check the count instead
    let err = d.check_api_extra(2).await.unwrap_err();
    assert!(
        err.contains("1 api-extra") && err.contains("not 2"),
        "{err}"
    );
    d.check_api_extra(1).await.unwrap();
}

/// Profiling plan, Task 10: the api's settings as the service reads them.
fn api_env(connections: &str, prepared: &str) -> Vec<String> {
    let mut e = env_of("4", PRODUCT);
    e.push(format!("API_DB_CONNECTIONS={connections}"));
    e.push(format!("PREPARED_STATEMENTS={prepared}"));
    e
}

/// Every compose call passes `API_DB_CONNECTIONS` and `PREPARED_STATEMENTS` (`.env`'s, or
/// the defaults 1 and off, until a run sets them), so a restart keeps them; applying them
/// recreates `api` and `sweep` only (the workers follow with their shape).
#[tokio::test]
async fn every_compose_call_carries_the_api_settings() {
    let dir = Dir::new();
    let e = api_env("8", "on");
    let fake = Fake::new(&[("api", "a1", &e), ("worker", "w1", &e), ("sweep", "s1", &e)]);
    let d = dir.deployed(&fake);
    assert_eq!(d.api_settings(), (1, false));
    d.apply_api_settings(8, true).await.unwrap();
    assert_eq!(d.api_settings(), (8, true));
    let compose = fake.compose_calls();
    let ups: Vec<_> = compose.iter().filter(|(a, _)| a[0] == "up").collect();
    assert_eq!(ups.len(), 1, "{compose:?}");
    assert_eq!(ups[0].0, ["up", "-d", "--no-deps", "api", "sweep"]);
    d.apply_shape(shape(4, 1)).await.unwrap();
    d.faults().restart_ledger(None, true).await.unwrap();
    for (args, env) in fake.compose_calls() {
        assert_eq!(get(&env, "API_DB_CONNECTIONS"), Some("8"), "{args:?}");
        assert_eq!(get(&env, "PREPARED_STATEMENTS"), Some("on"), "{args:?}");
    }
}

/// The start check reads the settings back from every ledger container's environment.
#[tokio::test]
async fn the_api_settings_check_reads_the_containers_environment() {
    let dir = Dir::new();
    let fake = Fake::new(&[
        ("api", "a1", &api_env("8", "on")),
        ("api-extra", "x1", &api_env("8", "on")),
        ("worker", "w1", &api_env("8", "off")),
        ("sweep", "s1", &api_env("8", "on")),
    ]);
    let d = dir.deployed(&fake);
    let err = d.check_api_settings(8, true).await.unwrap_err();
    assert!(
        err.contains("w1") && err.contains("PREPARED_STATEMENTS=off"),
        "{err}"
    );
    let fake = Fake::new(&[
        ("api", "a1", &api_env("1", "on")),
        ("worker", "w1", &api_env("8", "on")),
    ]);
    let err = dir
        .deployed(&fake)
        .check_api_settings(8, true)
        .await
        .unwrap_err();
    assert!(
        err.contains("a1") && err.contains("API_DB_CONNECTIONS=1"),
        "{err}"
    );
    // unset in a container: named as such
    let fake = Fake::new(&[("api", "a1", &env_of("4", PRODUCT))]);
    let err = dir
        .deployed(&fake)
        .check_api_settings(1, false)
        .await
        .unwrap_err();
    assert!(err.contains("(unset)"), "{err}");
    // each as asked: no difference
    let e = api_env("8", "on");
    let fake = Fake::new(&[
        ("api", "a1", &e),
        ("api-extra", "x1", &e),
        ("worker", "w1", &e),
        ("sweep", "s1", &e),
    ]);
    dir.deployed(&fake)
        .check_api_settings(8, true)
        .await
        .unwrap();
}

/// `docker stats` for the profile (every 5 s): the project's running containers, no stream.
#[tokio::test]
async fn docker_stats_are_read_for_the_projects_containers() {
    use harness::profiling::sampler::StatsSource;
    let dir = Dir::new();
    let e = env_of("4", PRODUCT);
    let fake = Fake::new(&[("api", "a1", &e), ("worker", "w1", &e)]);
    let d = dir
        .deployed(&fake)
        .with_project(Some("hptp-prof".to_string()));
    // the fake answers `docker stats` with nothing: no containers' figures, no error
    assert_eq!(d.stats().await.unwrap(), vec![]);
    let calls = fake.calls();
    let stats = calls
        .iter()
        .find(|(a, _)| a.first().map(String::as_str) == Some("stats"))
        .expect("a docker stats call");
    assert_eq!(
        stats.0,
        ["stats", "--no-stream", "--format", "{{json .}}", "a1", "w1"]
    );
    let ps = fake.compose_calls();
    assert_eq!(ps[0].0, ["ps", "-q"]);
    assert_eq!(get(&ps[0].1, "COMPOSE_PROJECT_NAME"), Some("hptp-prof"));
}
