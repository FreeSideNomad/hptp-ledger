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
    /// Each container's `Config.Hostname` and network addresses, as `inspect` prints them.
    hosts: Mutex<BTreeMap<String, String>>,
    /// Each container's `com.docker.compose.project` label.
    projects: Mutex<BTreeMap<String, String>>,
    /// The containers publishing a host port: (port, "<project> <service>").
    published: Mutex<Vec<(String, String)>>,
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

    /// `id`'s hostname and addresses, as `docker inspect` prints them.
    fn host(self: Arc<Self>, id: &str, line: &str) -> Arc<Self> {
        self.hosts
            .lock()
            .unwrap()
            .insert(id.to_string(), line.to_string());
        self
    }

    /// `id`'s compose project label.
    fn project(self: Arc<Self>, id: &str, project: &str) -> Arc<Self> {
        self.projects
            .lock()
            .unwrap()
            .insert(id.to_string(), project.to_string());
        self
    }

    /// A container of `project`'s `service` publishing host port `port`.
    fn publishes(self: Arc<Self>, port: &str, project: &str, service: &str) -> Arc<Self> {
        self.published
            .lock()
            .unwrap()
            .push((port.to_string(), format!("{project} {service}")));
        self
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
        if args.first().map(String::as_str) == Some("ps") {
            // `docker ps --filter publish=<port> --format …`
            let port = args
                .iter()
                .find_map(|a| a.strip_prefix("publish="))
                .unwrap_or_default();
            return self
                .published
                .lock()
                .unwrap()
                .iter()
                .filter(|(p, _)| p == port)
                .map(|(_, line)| line.clone())
                .collect::<Vec<_>>()
                .join("\n");
        }
        if args.first().map(String::as_str) == Some("inspect") {
            let id = args.last().unwrap();
            let format = &args[2];
            if format.contains("com.docker.compose.project") {
                return self
                    .projects
                    .lock()
                    .unwrap()
                    .get(id)
                    .cloned()
                    .unwrap_or_default();
            }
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
            if format.contains("Config.Hostname") {
                return self
                    .hosts
                    .lock()
                    .unwrap()
                    .get(id)
                    .cloned()
                    .unwrap_or_default();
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

/// A stack directory: the repository's `.env` with one batch-worker container (the fakes'
/// stacks run one, as the repository's default does), and a product in its `products/`.
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        let d = std::env::temp_dir().join(format!("hptp-shape-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(d.join("products")).unwrap();
        let env = std::fs::read_to_string(
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../deploy/stack/.env"),
        )
        .unwrap();
        assert!(
            env.contains("\nWORKER_CONTAINERS=1\n"),
            "the repository's default"
        );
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
        format!("BATCH_WORKERS={workers}"),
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
        group: 10,
        max_lines_per_s: 0,
    }
}

#[tokio::test]
async fn every_compose_call_carries_the_worker_shape() {
    let dir = Dir::new();
    let e = env_of("4", PRODUCT);
    let fake = Fake::new(&[
        ("api", "a1", &e),
        ("batch-worker", "w1", &e),
        ("batch-worker", "w2", &e),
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
        assert_eq!(get(&env, "BATCH_GROUP"), Some("10"), "{args:?}");
        assert_eq!(get(&env, "BATCH_MAX_LINES_PER_S"), Some("0"), "{args:?}");
        assert_eq!(get(&env, "PRODUCT_PATH"), Some(PRODUCT), "{args:?}");
    }
}

/// Batch intake, Task 10: the `batch_group` override reaches compose as `BATCH_GROUP`.
#[tokio::test]
async fn the_batch_group_reaches_compose() {
    let dir = Dir::new();
    let e = env_of("8", PRODUCT);
    let fake = Fake::new(&[
        ("api", "a1", &e),
        ("batch-worker", "b1", &e),
        ("sweep", "s1", &e),
    ]);
    let d = dir.deployed(&fake);
    d.apply_shape(WorkerShape {
        group: 20,
        ..shape(8, 1)
    })
    .await
    .unwrap();
    let compose = fake.compose_calls();
    let ups: Vec<_> = compose.iter().filter(|(a, _)| a[0] == "up").collect();
    assert_eq!(ups[0].0, ["up", "-d", "--no-deps", "batch-worker"]);
    assert_eq!(get(&ups[0].1, "BATCH_GROUP"), Some("20"));
    assert_eq!(get(&ups[0].1, "WORKERS"), Some("8"));
}

/// Mixed measurement, Task 2: the rate cap reaches compose as `BATCH_MAX_LINES_PER_S`.
#[tokio::test]
async fn the_rate_cap_reaches_compose() {
    let dir = Dir::new();
    let e = env_of("8", PRODUCT);
    let fake = Fake::new(&[
        ("api", "a1", &e),
        ("batch-worker", "b1", &e),
        ("sweep", "s1", &e),
    ]);
    let d = dir.deployed(&fake);
    d.apply_shape(WorkerShape {
        max_lines_per_s: 1000,
        ..shape(8, 1)
    })
    .await
    .unwrap();
    let compose = fake.compose_calls();
    let ups: Vec<_> = compose.iter().filter(|(a, _)| a[0] == "up").collect();
    assert_eq!(ups[0].0, ["up", "-d", "--no-deps", "batch-worker"]);
    assert_eq!(get(&ups[0].1, "BATCH_MAX_LINES_PER_S"), Some("1000"));
}

#[tokio::test]
async fn the_shape_check_reads_batch_workers_from_the_batch_worker_containers() {
    let dir = Dir::new();
    let e = env_of("8", PRODUCT);
    let fake = Fake::new(&[
        ("api", "a1", &e),
        ("batch-worker", "b1", &env_of("8", PRODUCT)),
        ("sweep", "s1", &e),
    ]);
    let stack = dir.deployed(&fake);
    stack.check_shape(8, 1).await.unwrap();
    let err = stack.check_shape(4, 1).await.unwrap_err();
    assert!(err.contains("BATCH_WORKERS=8"), "{err}");
}

#[tokio::test]
async fn the_shape_check_names_the_container_count() {
    let dir = Dir::new();
    let e = env_of("4", PRODUCT);
    let fake = Fake::new(&[("api", "a1", &e), ("batch-worker", "w1", &e)]);
    let d = dir.deployed(&fake);
    let err = d.check_shape(4, 2).await.unwrap_err();
    assert!(
        err.contains("1 batch-worker container") && err.contains("not 2"),
        "{err}"
    );
}

#[tokio::test]
async fn the_shape_check_fails_when_one_container_runs_other_workers() {
    let dir = Dir::new();
    let fake = Fake::new(&[
        ("batch-worker", "w1", &env_of("4", PRODUCT)),
        ("batch-worker", "w2", &env_of("8", PRODUCT)),
    ]);
    let d = dir.deployed(&fake);
    let err = d.check_shape(4, 2).await.unwrap_err();
    assert!(
        err.contains("w2") && err.contains("BATCH_WORKERS=8"),
        "{err}"
    );
    // the same containers, each as asked: no difference
    let fake = Fake::new(&[
        ("batch-worker", "w1", &env_of("4", PRODUCT)),
        ("batch-worker", "w2", &env_of("4", PRODUCT)),
    ]);
    dir.deployed(&fake).check_shape(4, 2).await.unwrap();
}

#[tokio::test]
async fn a_ledger_restart_stops_and_starts_api_batch_worker_and_sweep() {
    let dir = Dir::new();
    let e = env_of("8", CORRECTED);
    for graceful in [true, false] {
        let fake = Fake::new(&[
            ("api", "a1", &e),
            ("batch-worker", "w1", &e),
            ("sweep", "s1", &e),
        ]);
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
        assert_eq!(
            compose[stop].0,
            [first, "api", "api-extra", "batch-worker", "sweep"]
        );
        let up = compose
            .iter()
            .position(|(a, _)| a.first().map(String::as_str) == Some("up"))
            .expect("an up");
        assert!(stop < up, "{compose:?}");
        assert_eq!(
            compose[up].0,
            [
                "up",
                "-d",
                "--no-deps",
                "api",
                "api-extra",
                "batch-worker",
                "sweep"
            ]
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
        ("batch-worker", "w1", &e),
        ("batch-worker", "w2", &e),
        ("batch-worker", "w3", &e),
    ]);
    let d = dir.deployed(&fake);
    d.apply_shape(shape(16, 3)).await.unwrap();
    let compose = fake.compose_calls();
    let ups: Vec<_> = compose.iter().filter(|(a, _)| a[0] == "up").collect();
    assert_eq!(ups.len(), 1, "{compose:?}");
    assert_eq!(ups[0].0, ["up", "-d", "--no-deps", "batch-worker"]);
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
    let fake = Fake::new(&[
        ("api", "a1", &e),
        ("batch-worker", "w1", &e),
        ("sweep", "s1", &e),
    ]);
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
    let mut e = env_of("8", PRODUCT);
    e.push(format!("API_DB_CONNECTIONS={connections}"));
    e.push(format!("PREPARED_STATEMENTS={prepared}"));
    e
}

/// Every compose call passes `API_DB_CONNECTIONS` and `PREPARED_STATEMENTS` (`.env`'s, or
/// the defaults 8 and on, until a run sets them), so a restart keeps them; applying them
/// recreates `api` and `sweep` only (the workers follow with their shape).
#[tokio::test]
async fn every_compose_call_carries_the_api_settings() {
    let dir = Dir::new();
    let e = api_env("16", "off");
    let fake = Fake::new(&[
        ("api", "a1", &e),
        ("batch-worker", "w1", &e),
        ("sweep", "s1", &e),
    ]);
    let d = dir.deployed(&fake);
    assert_eq!(d.api_settings(), (8, true));
    d.apply_api_settings(16, false).await.unwrap();
    assert_eq!(d.api_settings(), (16, false));
    let compose = fake.compose_calls();
    let ups: Vec<_> = compose.iter().filter(|(a, _)| a[0] == "up").collect();
    assert_eq!(ups.len(), 1, "{compose:?}");
    assert_eq!(ups[0].0, ["up", "-d", "--no-deps", "api", "sweep"]);
    d.apply_shape(shape(8, 1)).await.unwrap();
    d.faults().restart_ledger(None, true).await.unwrap();
    for (args, env) in fake.compose_calls() {
        assert_eq!(get(&env, "API_DB_CONNECTIONS"), Some("16"), "{args:?}");
        assert_eq!(get(&env, "PREPARED_STATEMENTS"), Some("off"), "{args:?}");
    }
}

/// The start check reads the settings back from every ledger container's environment.
#[tokio::test]
async fn the_api_settings_check_reads_the_containers_environment() {
    let dir = Dir::new();
    let fake = Fake::new(&[
        ("api", "a1", &api_env("8", "on")),
        ("api-extra", "x1", &api_env("8", "on")),
        ("batch-worker", "w1", &api_env("8", "off")),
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
        ("batch-worker", "w1", &api_env("8", "on")),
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
        ("batch-worker", "w1", &e),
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
    let fake = Fake::new(&[("api", "a1", &e), ("batch-worker", "w1", &e)]);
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

/// Profiling plan, Task 11: api replicas.
fn replicas_fake(extra: usize) -> Arc<Fake> {
    let e = api_env("1", "off");
    let mut list: Vec<(&str, String, &[String])> = vec![
        ("api", "a1".into(), &e),
        ("batch-worker", "w1".into(), &e),
        ("sweep", "s1".into(), &e),
    ];
    for i in 0..extra {
        list.push(("api-extra", format!("x{i}"), &e));
    }
    let refs: Vec<(&str, &str, &[String])> = list
        .iter()
        .map(|(s, id, e)| (*s, id.as_str(), *e))
        .collect();
    let mut fake = Fake::new(&refs);
    fake = fake.host("a1", "api1 172.20.0.2 ");
    for i in 0..extra {
        fake = fake.host(&format!("x{i}"), &format!("apix{i} 172.20.0.{} ", 10 + i));
    }
    fake
}

fn network(dir: &Dir, fake: &Arc<Fake>) -> Deployed {
    Deployed::with_runner(dir.0.clone(), Reach::Network, fake.clone()).unwrap()
}

#[tokio::test]
async fn the_start_sets_the_api_extra_first_and_runs_the_replicas_after_the_settings() {
    let dir = Dir::new();
    let fake = replicas_fake(2);
    let d = network(&dir, &fake);
    d.start_ledger(3, 1, false, shape(8, 1)).await.unwrap();
    let compose = fake.compose_calls();
    let ups: Vec<_> = compose.iter().filter(|(a, _)| a[0] == "up").collect();
    let names: Vec<&[String]> = ups.iter().map(|(a, _)| a.as_slice()).collect();
    assert_eq!(
        names,
        [
            ["up", "-d", "--no-deps", "api", "sweep"]
                .map(String::from)
                .as_slice(),
            ["up", "-d", "--no-deps", "api-extra"]
                .map(String::from)
                .as_slice(),
            ["up", "-d", "--no-deps", "batch-worker"]
                .map(String::from)
                .as_slice(),
        ]
    );
    // api_replicas 3 is API_EXTRA 2 on every compose call, the first included
    for (args, env) in &compose {
        assert_eq!(get(env, "API_EXTRA"), Some("2"), "{args:?}");
    }
    // the replicas' addresses, resolved from the containers (hostname order)
    assert_eq!(
        d.intake_urls(),
        [
            "http://172.20.0.2:8080",
            "http://172.20.0.10:8080",
            "http://172.20.0.11:8080"
        ]
        .map(String::from)
    );
}

#[tokio::test]
async fn one_api_keeps_its_one_address_and_still_runs_apply_api_replicas_to_clear_leftovers() {
    let dir = Dir::new();
    let fake = replicas_fake(0);
    let d = dir.deployed(&fake);
    d.start_ledger(1, 1, false, shape(8, 1)).await.unwrap();
    let compose = fake.compose_calls();
    let up = compose
        .iter()
        .find(|(a, _)| a.last().map(String::as_str) == Some("api-extra") && a[0] == "up")
        .expect("an up of api-extra even for one api");
    assert_eq!(get(&up.1, "API_EXTRA"), Some("0"));
    assert_eq!(d.intake_urls(), [d.intake_url()]);
}

/// A wrong count at the start fails. The start waits for the count it set (a leftover replica,
/// or a missing one, runs out the 180 s health limit: too slow for a test), so the check
/// itself is tested: leftovers from an earlier run, and too few.
#[tokio::test]
async fn the_replica_check_fails_on_leftovers_and_on_too_few() {
    let dir = Dir::new();
    let err = network(&dir, &replicas_fake(2))
        .check_api_extra(0)
        .await
        .unwrap_err();
    assert!(
        err.contains("2 api-extra") && err.contains("not 0"),
        "{err}"
    );
    let err = network(&dir, &replicas_fake(1))
        .check_api_extra(2)
        .await
        .unwrap_err();
    assert!(
        err.contains("1 api-extra") && err.contains("not 2"),
        "{err}"
    );
}

#[tokio::test]
async fn a_ledger_restart_restarts_api_extra_checks_its_product_and_resolves_again() {
    let dir = Dir::new();
    let mut e = api_env("1", "off");
    e.retain(|v| !v.starts_with("PRODUCT_PATH"));
    e.push(format!("PRODUCT_PATH={CORRECTED}"));
    let stale = env_of("4", PRODUCT);
    let fake = Fake::new(&[
        ("api", "a1", &e),
        ("api-extra", "x0", &stale),
        ("batch-worker", "w1", &e),
        ("sweep", "s1", &e),
    ])
    .host("a1", "api1 172.20.0.2 ")
    .host("x0", "apix0 172.20.0.9 ");
    let d = network(&dir, &fake);
    d.set_api_extra(1);
    d.resolve_api_addresses().await.unwrap();
    // the replica still runs the old product: two products at once, an error naming it
    let err = d
        .faults()
        .restart_ledger(Some(&dir.0.join("products/corrected.json")), true)
        .await
        .unwrap_err();
    assert!(err.contains("api-extra") && err.contains("x0"), "{err}");
    let compose = fake.compose_calls();
    let stop = compose.iter().find(|(a, _)| a[0] == "stop").unwrap();
    assert!(stop.0.contains(&"api-extra".to_string()), "{stop:?}");

    // the replica restarted elsewhere: the addresses are read again after the restart
    let e = {
        let mut e = api_env("1", "off");
        e.retain(|v| !v.starts_with("PRODUCT_PATH"));
        e.push(format!("PRODUCT_PATH={CORRECTED}"));
        e
    };
    let fake = Fake::new(&[
        ("api", "a1", &e),
        ("api-extra", "x0", &e),
        ("batch-worker", "w1", &e),
        ("sweep", "s1", &e),
    ])
    .host("a1", "api1 172.20.0.2 ")
    .host("x0", "apix0 172.20.0.9 ");
    let d = network(&dir, &fake);
    d.set_api_extra(1);
    d.resolve_api_addresses().await.unwrap();
    assert_eq!(d.intake_urls()[1], "http://172.20.0.9:8080");
    fake.hosts
        .lock()
        .unwrap()
        .insert("x0".into(), "apix0 172.20.0.77 ".into());
    d.faults()
        .restart_ledger(Some(&dir.0.join("products/corrected.json")), true)
        .await
        .unwrap();
    assert_eq!(d.intake_urls()[1], "http://172.20.0.77:8080");
}

#[tokio::test]
async fn more_than_one_api_is_refused_from_the_host() {
    let dir = Dir::new();
    let fake = replicas_fake(1);
    let d = dir.deployed(&fake);
    let err = d.start_ledger(2, 1, false, shape(4, 1)).await.unwrap_err();
    assert!(
        err.contains("api_replicas 2") && err.contains("HPTP_STACK_NETWORK=1"),
        "{err}"
    );
    // refused before any docker call
    assert!(fake.calls().is_empty());
    assert!(d.check_replicas_reachable(1).is_ok());
    assert!(network(&dir, &fake).check_replicas_reachable(8).is_ok());
}

/// `docker inspect`'s hostname and addresses, one container each (a fixture).
#[tokio::test]
async fn hosts_maps_each_hostname_to_its_address() {
    let dir = Dir::new();
    let fake = replicas_fake(2);
    let d = network(&dir, &fake);
    let hosts = d.hosts(&["api", "api-extra"]).await.unwrap();
    assert_eq!(
        hosts,
        BTreeMap::from([
            ("api1".to_string(), "172.20.0.2".to_string()),
            ("apix0".to_string(), "172.20.0.10".to_string()),
            ("apix1".to_string(), "172.20.0.11".to_string()),
        ])
    );
}

/// Profiling plan, Task 13: the postgres log since the window's start, stamped by Docker.
#[tokio::test]
async fn the_postgres_log_is_read_since_the_windows_start() {
    let dir = Dir::new();
    let e = env_of("4", PRODUCT);
    let fake = Fake::new(&[("postgres", "p1", &e)]);
    let d = dir.deployed(&fake);
    assert_eq!(d.postgres_log_since(1_798_797_600_000).await.unwrap(), "");
    let calls = fake.calls();
    let logs = calls
        .iter()
        .find(|(a, _)| a.first().map(String::as_str) == Some("logs"))
        .expect("a docker logs call");
    assert_eq!(
        logs.0,
        [
            "logs",
            "--timestamps",
            "--since",
            "2027-01-01T10:00:00Z",
            "p1"
        ]
    );
}

/// Profiling plan, Task 13: a role's flame graph is asked of one of its containers at its
/// metrics port; from the host none can be reached.
#[tokio::test]
async fn a_flame_graph_target_is_a_container_of_the_role() {
    use harness::profiling::flame::Targets;
    let dir = Dir::new();
    let fake = replicas_fake(0);
    let (host, base) = network(&dir, &fake).target("api").await.unwrap();
    assert_eq!(
        (host.as_str(), base.as_str()),
        ("api1", "http://172.20.0.2:9100")
    );
    let err = dir.deployed(&fake).target("api").await.unwrap_err();
    assert!(err.contains("host mode"), "{err}");
}

/// Profiling plan, Task 13 fix: the hostnames are read at the start and again after every
/// ledger restart, and a hostname keeps every address it had.
#[tokio::test]
async fn the_hostnames_are_read_again_after_a_restart_and_keep_every_address() {
    let dir = Dir::new();
    let mut e = api_env("1", "off");
    e.retain(|v| !v.starts_with("PRODUCT_PATH"));
    e.push(format!("PRODUCT_PATH={CORRECTED}"));
    let fake = Fake::new(&[
        ("api", "a1", &e),
        ("api-extra", "x0", &e),
        ("batch-worker", "w1", &e),
        ("sweep", "s1", &e),
    ])
    .host("a1", "api1 172.20.0.2 ")
    .host("x0", "apix0 172.20.0.9 ")
    .host("w1", "work1 172.20.0.3 ")
    .host("s1", "sweep1 172.20.0.4 ");
    let d = network(&dir, &fake);
    d.set_api_extra(1);
    d.resolve_api_addresses().await.unwrap();
    d.record_hosts().await.unwrap();
    assert_eq!(d.hosts_seen()["work1"].len(), 1);
    // the restart moves the worker and the replica
    for (id, line) in [("w1", "work1 172.20.0.30 "), ("x0", "apix0 172.20.0.77 ")] {
        fake.hosts.lock().unwrap().insert(id.into(), line.into());
    }
    d.faults()
        .restart_ledger(Some(&dir.0.join("products/corrected.json")), true)
        .await
        .unwrap();
    let seen = d.hosts_seen();
    assert_eq!(
        seen["work1"].iter().cloned().collect::<Vec<_>>(),
        ["172.20.0.3", "172.20.0.30"]
    );
    assert_eq!(
        seen["apix0"].iter().cloned().collect::<Vec<_>>(),
        ["172.20.0.77", "172.20.0.9"]
    );
    assert_eq!(seen["api1"].len(), 1);
}

/// Final review B, I4, network mode: the harness's own container (`load`) must be of the
/// compose project it acts on, or the run is refused before anything starts.
#[tokio::test]
async fn the_project_acted_on_is_the_harness_containers_own() {
    let dir = Dir::new();
    let fake = Fake::new(&[]).project("me", "hptp-prof");
    let d = network(&dir, &fake).with_project(Some("hptp-prof".into()));
    d.check_project_from(Some("me")).await.unwrap();
    // acting on another stack than the one it runs in: refused, naming both
    let d = network(&dir, &fake).with_project(Some("hptp-stack".into()));
    let e = d.check_project_from(Some("me")).await.unwrap_err();
    assert!(e.contains("hptp-stack") && e.contains("hptp-prof"), "{e}");
    // no COMPOSE_PROJECT_NAME: compose's default, hptp-stack
    let d = network(&dir, &fake).with_project(None);
    assert!(d.check_project_from(Some("me")).await.is_err());
    let fake = Fake::new(&[]).project("me", "hptp-stack");
    network(&dir, &fake)
        .with_project(None)
        .check_project_from(Some("me"))
        .await
        .unwrap();
    // its own container unknown: refused
    assert!(
        network(&dir, &fake)
            .with_project(None)
            .check_project_from(None)
            .await
            .is_err()
    );
}

/// Final review B, I4, host mode: the postgres container publishing `POSTGRES_PORT` must be
/// of the compose project the harness acts on (`COMPOSE_PROJECT_NAME`, default hptp-stack).
#[tokio::test]
async fn in_host_mode_the_measured_postgres_is_of_the_project_acted_on() {
    let dir = Dir::new();
    let port = dir_setting(&dir, "POSTGRES_PORT");
    let fake = Fake::new(&[]).publishes(&port, "hptp-prof", "postgres");
    let d = dir.deployed(&fake).with_project(Some("hptp-prof".into()));
    d.check_project_from(None).await.unwrap();
    let call = fake
        .calls()
        .into_iter()
        .find(|(a, _)| a.first().map(String::as_str) == Some("ps"))
        .expect("a docker ps");
    assert!(call.0.contains(&format!("publish={port}")), "{:?}", call.0);
    // the ports exported for hptp-prof, COMPOSE_PROJECT_NAME left unset: refused
    let e = dir
        .deployed(&fake)
        .with_project(None)
        .check_project_from(None)
        .await
        .unwrap_err();
    assert!(e.contains("hptp-prof") && e.contains("hptp-stack"), "{e}");
    // nothing publishes the port: refused
    let none = Fake::new(&[]);
    assert!(
        dir.deployed(&none)
            .with_project(None)
            .check_project_from(None)
            .await
            .is_err()
    );
    // a port published by another service of the right project is not postgres: refused
    let other = Fake::new(&[]).publishes(&port, "hptp-stack", "minio");
    assert!(
        dir.deployed(&other)
            .with_project(None)
            .check_project_from(None)
            .await
            .is_err()
    );
}

fn dir_setting(dir: &Dir, name: &str) -> String {
    let text = std::fs::read_to_string(dir.0.join(".env")).unwrap();
    std::env::var(name)
        .ok()
        .or_else(|| {
            harness::stack::deployed::parse_env(&text)
                .get(name)
                .cloned()
        })
        .unwrap()
}
