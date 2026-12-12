//! The deployed stack (spec, "The two stacks"): `deploy/stack/compose.yaml`, started by hand
//! (`make up`) or by [`Deployed::reset`], and reached on its 127.0.0.1 ports. Faults are
//! `docker compose kill` and `up -d`.
//!
//! The ledger runs as four services from one image: `migrate` (one-shot), `api` (the published
//! ports), `batch-worker` (`WORKER_CONTAINERS` replicas of `WORKERS` batch workers each, as
//! `BATCH_WORKERS`) and `sweep`.
//!
//! The settings are those of `deploy/stack/.env`, each overridden by the environment of the
//! same name, as compose reads them. The ledger's `PRODUCT_PATH`, `WORKERS`,
//! `WORKER_CONTAINERS`, `BATCH_GROUP`, `BATCH_MAX_LINES_PER_S`, `API_EXTRA`, `API_DB_CONNECTIONS` and
//! `PREPARED_STATEMENTS` are this harness's: every compose call passes them all, so a restart
//! keeps them, and the harness checks the batch-worker containers' count and each one's
//! `BATCH_WORKERS` ([`Deployed::check_shape`]) at
//! a run's start and after each restart, and the api's settings in every ledger container
//! ([`Deployed::check_api_settings`]) at a run's start.
//!
//! Every `docker` call goes through a [`Runner`], which tests replace with a fake.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::FutureExt;
use futures::future::BoxFuture;
use jiff::civil::Date;
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};

use super::{CONSUMERS, Faults, MongoUris, READSTORE_DB, Stack};
use crate::control::{ResetProgress, WorkerShape};
use crate::observe::TOPIC;
use crate::profile::StackKind;

/// The ledger's product inside its container unless a fault says otherwise.
pub const DEFAULT_PRODUCT: &str = "/app/products/everyday_savings.v2.json";
/// Where the repository's `products/` and the stack's `products/` are mounted.
const PRODUCTS_MOUNT: &str = "/app/products";
const STACK_PRODUCTS_MOUNT: &str = "/app/stack-products";
/// The batch workers per batch-worker container when neither the environment nor `.env` sets
/// them (compose.yaml's `${WORKERS:-8}`).
pub const WORKERS: u32 = 8;
/// The batch-worker containers when neither the environment nor `.env` sets them
/// (compose.yaml's `${WORKER_CONTAINERS:-1}`).
pub const WORKER_CONTAINERS: u32 = 1;
/// The batch-worker service: its compose name and its containers' role.
pub const BATCH_WORKER: &str = "batch-worker";
/// Each api's database connections when neither the environment nor `.env` sets them
/// (compose.yaml's `${API_DB_CONNECTIONS:-8}`; `PREPARED_STATEMENTS` defaults to `on` there).
pub const API_DB_CONNECTIONS: u32 = 8;
/// The compose project when `COMPOSE_PROJECT_NAME` is unset: compose.yaml's `name:`.
pub const DEFAULT_PROJECT: &str = "hptp-stack";
/// The ledger's long-running services, which a ledger restart stops and starts together.
pub const LEDGER_SERVICES: [&str; 4] = ["api", "api-extra", BATCH_WORKER, "sweep"];
/// The api's port inside the stack's network (compose.yaml), where the replicas listen.
const API_PORT: u16 = 8080;
/// A restart that takes longer than this is a failure.
const HEALTH_LIMIT: Duration = Duration::from_secs(180);
/// A consumer restarted by Docker this many times during a run has stopped (a crash loop).
const RESTART_LOOP: i64 = 5;

/// Each address the harness reaches: its `.env` setting (the port on 127.0.0.1, from the host),
/// and the service and port inside the stack's network (compose.yaml's container ports; Kafka's
/// listener `DOCKER`).
pub const ADDRESSES: [(&str, &str, u16); 9] = [
    ("LEDGER_PORT", "api", 8080),
    ("OPERATOR_PORT", "api", 8081),
    ("POSTGRES_PORT", "postgres", 5432),
    ("KAFKA_1_PORT", "kafka-1", 9092),
    ("KAFKA_2_PORT", "kafka-2", 9092),
    ("KAFKA_3_PORT", "kafka-3", 9092),
    ("CONNECT_PORT", "connect", 8083),
    ("MINIO_PORT", "minio", 9000),
    ("MONGODB_PORT", "mongodb", 27017),
];

/// How the harness reaches the stack: from the host on its 127.0.0.1 ports (the default), or
/// from a container on the stack's network (`HPTP_STACK_NETWORK=1`: the `load` service).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    Host,
    Network,
}

impl Reach {
    /// `HPTP_STACK_NETWORK`: `1` or `true` is [`Reach::Network`]; unset, empty or `0` the host.
    pub fn from_var(var: Option<&str>) -> Result<Reach, String> {
        match var.map(str::trim) {
            None | Some("" | "0" | "false") => Ok(Reach::Host),
            Some("1" | "true") => Ok(Reach::Network),
            Some(v) => Err(format!("HPTP_STACK_NETWORK={v}: 1 or 0")),
        }
    }

    fn from_env() -> Result<Reach, String> {
        Reach::from_var(std::env::var("HPTP_STACK_NETWORK").ok().as_deref())
    }
}

/// The address of `setting` (one of [`ADDRESSES`]): `127.0.0.1:<its .env port>` from the host,
/// `<service>:<port>` on the stack's network.
pub fn address(reach: Reach, settings: &BTreeMap<String, String>, setting: &str) -> String {
    match reach {
        Reach::Host => format!(
            "127.0.0.1:{}",
            settings.get(setting).map_or("", |p| p.as_str())
        ),
        Reach::Network => ADDRESSES
            .iter()
            .find(|(s, ..)| *s == setting)
            .map(|(_, service, port)| format!("{service}:{port}"))
            .unwrap_or_else(|| panic!("{setting} is not an address")),
    }
}

/// The stack's directory: `HPTP_STACK_DIR`, or the repository's `deploy/stack` (see
/// [`super::repo_dir`]).
pub fn stack_dir() -> PathBuf {
    std::env::var_os("HPTP_STACK_DIR")
        .filter(|d| !d.is_empty())
        .map_or_else(|| super::repo_dir().join("deploy/stack"), PathBuf::from)
}

/// `KEY=VALUE` lines; `#` comments and blank lines skipped, quotes around a value removed.
pub fn parse_env(text: &str) -> BTreeMap<String, String> {
    text.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .filter_map(|l| l.split_once('='))
        .map(|(k, v)| {
            let v = v.trim();
            let v = v
                .strip_prefix('"')
                .and_then(|v| v.strip_suffix('"'))
                .or_else(|| v.strip_prefix('\'').and_then(|v| v.strip_suffix('\'')))
                .unwrap_or(v);
            (k.trim().to_string(), v.to_string())
        })
        .collect()
}

/// The value of `NAME=value` in a container's environment.
pub fn env_value<'a>(env: &'a [String], name: &str) -> Option<&'a str> {
    env.iter().find_map(|e| {
        e.split_once('=')
            .filter(|(k, _)| *k == name)
            .map(|(_, v)| v)
    })
}

/// A consumer's container as `docker inspect` gives it: why it counts as stopped, if it does.
/// `baseline` is its restart count when the run began.
pub fn stopped_why(status: &str, exit: i64, restarts: i64, baseline: i64) -> Option<String> {
    match status {
        "exited" | "dead" => Some(format!("its container {status} with code {exit}")),
        _ if restarts - baseline >= RESTART_LOOP => Some(format!(
            "restarted {} times by Docker during the run (last exit code {exit})",
            restarts - baseline
        )),
        _ => None,
    }
}

/// The product's path inside the containers: a file of the repository's `products/` or of the
/// stack's `products/` (what [`Stack::products_dir`] gives).
pub fn container_path(
    path: &Path,
    repo_products: &Path,
    stack_products: &Path,
) -> Result<String, String> {
    let canon = |p: &Path| {
        p.canonicalize()
            .map_err(|e| format!("{}: {e}", p.display()))
    };
    let file = canon(path)?;
    let name = file
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| format!("{}: no file name", path.display()))?;
    let parent = file.parent().map(Path::to_path_buf).unwrap_or_default();
    if parent == canon(repo_products)? {
        Ok(format!("{PRODUCTS_MOUNT}/{name}"))
    } else if parent == canon(stack_products)? {
        Ok(format!("{STACK_PRODUCTS_MOUNT}/{name}"))
    } else {
        Err(format!(
            "{}: not in {} or {}, the directories mounted into the containers",
            path.display(),
            repo_products.display(),
            stack_products.display()
        ))
    }
}

/// What one `docker` call gave.
#[derive(Clone, Debug, Default)]
pub struct RunOutput {
    pub success: bool,
    pub stdout: String,
    pub stderr: String,
}

/// Runs `docker <args>`, with `env` over this process's environment (`None`: removed).
pub trait Runner: Send + Sync {
    fn run(
        &self,
        args: Vec<String>,
        env: Vec<(String, Option<String>)>,
    ) -> BoxFuture<'_, std::io::Result<RunOutput>>;
}

/// The `docker` CLI.
pub struct Docker;

impl Runner for Docker {
    fn run(
        &self,
        args: Vec<String>,
        env: Vec<(String, Option<String>)>,
    ) -> BoxFuture<'_, std::io::Result<RunOutput>> {
        async move {
            let mut c = tokio::process::Command::new("docker");
            for (k, v) in env {
                match v {
                    Some(v) => c.env(k, v),
                    None => c.env_remove(k),
                };
            }
            // a call given up (the samplers' timeouts, a stop) kills its process
            c.kill_on_drop(true);
            let out = c.args(args).stdin(Stdio::null()).output().await?;
            Ok(RunOutput {
                success: out.status.success(),
                stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
                stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
            })
        }
        .boxed()
    }
}

/// One container of a service, as `docker compose ps --format json` lists it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Container {
    pub id: String,
    pub service: String,
    pub state: String,
    pub health: String,
}

/// `docker compose ps --format json`'s output: one object per line, or (older Compose) one
/// array.
pub fn parse_ps(text: &str) -> Result<Vec<Container>, String> {
    let text = text.trim();
    let values: Vec<serde_json::Value> = if text.starts_with('[') {
        serde_json::from_str(text).map_err(|e| format!("docker compose ps: {e}"))?
    } else {
        text.lines()
            .filter(|l| !l.trim().is_empty())
            .map(serde_json::from_str)
            .collect::<Result<_, _>>()
            .map_err(|e| format!("docker compose ps: {e}"))?
    };
    Ok(values
        .iter()
        .map(|v| {
            let field = |k: &str| v[k].as_str().unwrap_or_default().to_string();
            Container {
                id: field("ID"),
                service: field("Service"),
                state: field("State"),
                health: field("Health"),
            }
        })
        .collect())
}

/// A container as `docker inspect --format` [`HOST_FORMAT`] gives it: its hostname and its
/// first network address.
pub fn parse_host(text: &str) -> Result<(String, String), String> {
    let mut f = text.split_whitespace();
    match (f.next(), f.next()) {
        (Some(host), Some(addr)) => Ok((host.to_string(), addr.to_string())),
        _ => Err(format!("no hostname and address in {:?}", text.trim())),
    }
}

/// The `docker inspect` format [`parse_host`] reads: the hostname, then each network's address.
const HOST_FORMAT: &str =
    "{{.Config.Hostname}} {{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}";

/// What the ledger runs: its compose settings.
#[derive(Clone, Debug)]
struct LedgerSettings {
    product: String,
    shape: WorkerShape,
    /// The `api-extra` service's replicas (`API_EXTRA`): the api's replicas beyond the first.
    api_extra: u32,
    /// Each api's database connections (`API_DB_CONNECTIONS`).
    api_db_connections: u32,
    /// The service's statement cache (`PREPARED_STATEMENTS`, `on` or `off`).
    prepared_statements: bool,
}

/// `PREPARED_STATEMENTS` as the service reads it.
fn on_off(on: bool) -> &'static str {
    if on { "on" } else { "off" }
}

pub struct Deployed {
    dir: PathBuf,
    reach: Reach,
    settings: BTreeMap<String, String>,
    runner: Arc<dyn Runner>,
    /// The compose project this harness acts on (`COMPOSE_PROJECT_NAME`, which compose sets in
    /// `load`): passed on every compose call. `None`: compose's default, the file's `name`.
    project: Option<String>,
    ledger: Mutex<LedgerSettings>,
    /// The api replicas' `address:port` on the stack's network, when there is more than one
    /// ([`Deployed::resolve_api_addresses`]); empty: the one api, at [`Stack::intake_url`].
    api_addresses: Mutex<Vec<String>>,
    /// Each consumer's Docker restart count when the run began.
    baseline: Mutex<BTreeMap<String, i64>>,
    /// Every address each container hostname had ([`Deployed::record_hosts`]): at a run's
    /// start and after every restart, so the profile report joins an `instance` that moved.
    seen_hosts: Mutex<BTreeMap<String, BTreeSet<String>>>,
}

impl Deployed {
    /// The stack of [`stack_dir`], as its `.env` describes it, reached as `HPTP_STACK_NETWORK`
    /// says. Nothing is started.
    pub fn open() -> Result<Deployed, String> {
        let reach = Reach::from_env()?;
        if reach == Reach::Network && std::env::var_os("HPTP_REPO_DIR").is_none_or(|d| d.is_empty())
        {
            // compose resolves the stack's bind mounts on the Docker host: the clone must be
            // mounted at its host path, and HPTP_REPO_DIR must name it
            return Err(
                "HPTP_STACK_NETWORK=1 needs HPTP_REPO_DIR: the clone's path on the \
                        Docker host, mounted at the same path in this container"
                    .into(),
            );
        }
        Deployed::at(stack_dir(), reach)
    }

    pub fn at(dir: PathBuf, reach: Reach) -> Result<Deployed, String> {
        Deployed::with_runner(dir, reach, Arc::new(Docker))
    }

    /// As [`Deployed::at`], every `docker` call made through `runner`.
    pub fn with_runner(
        dir: PathBuf,
        reach: Reach,
        runner: Arc<dyn Runner>,
    ) -> Result<Deployed, String> {
        let env = dir.join(".env");
        let text = std::fs::read_to_string(&env).map_err(|e| format!("{}: {e}", env.display()))?;
        let mut settings = parse_env(&text);
        for (k, v) in settings.iter_mut() {
            if let Ok(over) = std::env::var(k) {
                *v = over;
            }
        }
        let number = |name: &str, default: u32| match settings.get(name) {
            Some(w) => w.parse().map_err(|e| format!("{name} {w}: {e}")),
            None => Ok(default),
        };
        let shape = WorkerShape {
            workers: number("WORKERS", WORKERS)?,
            containers: number("WORKER_CONTAINERS", WORKER_CONTAINERS)?,
            group: number("BATCH_GROUP", crate::control::BATCH_GROUP)?,
            max_lines_per_s: number("BATCH_MAX_LINES_PER_S", 0)?,
        };
        let api_extra = number("API_EXTRA", 0)?;
        let api_db_connections = number("API_DB_CONNECTIONS", API_DB_CONNECTIONS)?;
        let prepared_statements = match settings.get("PREPARED_STATEMENTS").map(String::as_str) {
            Some("off") => false,
            None | Some("on") => true,
            Some(v) => return Err(format!("PREPARED_STATEMENTS {v}: on or off")),
        };
        Ok(Deployed {
            dir,
            reach,
            settings,
            runner,
            project: std::env::var("COMPOSE_PROJECT_NAME")
                .ok()
                .filter(|p| !p.is_empty()),
            ledger: Mutex::new(LedgerSettings {
                product: DEFAULT_PRODUCT.into(),
                shape,
                api_extra,
                api_db_connections,
                prepared_statements,
            }),
            api_addresses: Mutex::new(Vec::new()),
            baseline: Mutex::new(BTreeMap::new()),
            seen_hosts: Mutex::new(BTreeMap::new()),
        })
    }

    /// Acts on compose project `project` (default: `COMPOSE_PROJECT_NAME` from the environment).
    pub fn with_project(mut self, project: Option<String>) -> Deployed {
        self.project = project.filter(|p| !p.is_empty());
        self
    }

    /// The `api-extra` replicas as the next compose call sets them.
    pub fn api_extra(&self) -> u32 {
        self.ledger_settings().api_extra
    }

    fn setting(&self, name: &str) -> Result<&str, String> {
        self.settings
            .get(name)
            .map(String::as_str)
            .ok_or_else(|| format!("{name} is not set in {}", self.dir.join(".env").display()))
    }

    /// Where one of [`ADDRESSES`] is, from where the harness runs.
    fn local(&self, setting: &str) -> String {
        address(self.reach, &self.settings, setting)
    }

    /// The batch workers per batch-worker container as the next compose call sets them.
    pub fn workers(&self) -> u32 {
        self.ledger_settings().shape.workers
    }

    /// The batch-worker containers as the next compose call sets them.
    pub fn worker_containers(&self) -> u32 {
        self.ledger_settings().shape.containers
    }

    fn ledger_settings(&self) -> LedgerSettings {
        self.ledger
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// `API_DB_CONNECTIONS` and `PREPARED_STATEMENTS` (on) as the next compose call sets them.
    pub fn api_settings(&self) -> (u32, bool) {
        let s = self.ledger_settings();
        (s.api_db_connections, s.prepared_statements)
    }

    /// `docker compose <args>`: its standard output, or its standard error as the error. Its
    /// environment carries the ledger's `PRODUCT_PATH`, `WORKERS`, `WORKER_CONTAINERS`,
    /// `BATCH_GROUP`, `BATCH_MAX_LINES_PER_S`, `API_EXTRA`, `API_DB_CONNECTIONS` and
    /// `PREPARED_STATEMENTS`.
    pub async fn compose(&self, args: &[&str]) -> Result<String, String> {
        let s = self.ledger_settings();
        let file = std::env::var_os("COMPOSE_FILE");
        let (first, honoured) = compose_args(&self.dir, file.as_deref());
        let mut env = vec![
            ("PRODUCT_PATH".to_string(), Some(s.product.clone())),
            ("WORKERS".into(), Some(s.shape.workers.to_string())),
            (
                "WORKER_CONTAINERS".into(),
                Some(s.shape.containers.to_string()),
            ),
            ("BATCH_GROUP".into(), Some(s.shape.group.to_string())),
            (
                "BATCH_MAX_LINES_PER_S".into(),
                Some(s.shape.max_lines_per_s.to_string()),
            ),
            ("API_EXTRA".into(), Some(s.api_extra.to_string())),
            (
                "API_DB_CONNECTIONS".into(),
                Some(s.api_db_connections.to_string()),
            ),
            (
                "PREPARED_STATEMENTS".into(),
                Some(on_off(s.prepared_statements).into()),
            ),
        ];
        if let Some(p) = &self.project {
            env.push(("COMPOSE_PROJECT_NAME".into(), Some(p.clone())));
        }
        if !honoured {
            // not this stack's (a user's shell, another project): none of it applies
            env.push(("COMPOSE_FILE".into(), None));
            env.push(("COMPOSE_PROFILES".into(), None));
        }
        let all = first
            .into_iter()
            .map(|a| a.to_string_lossy().into_owned())
            .chain(args.iter().map(|a| a.to_string()))
            .collect();
        let out = self
            .runner
            .run(all, env)
            .await
            .map_err(|e| format!("docker compose: {e}"))?;
        if out.success {
            Ok(out.stdout)
        } else {
            Err(format!(
                "docker compose {}: {}",
                args.join(" "),
                out.stderr.trim()
            ))
        }
    }

    /// A service's container id, stopped ones included.
    async fn container(&self, service: &str) -> Result<String, String> {
        let id = self.compose(&["ps", "-a", "-q", service]).await?;
        id.lines()
            .next()
            .map(str::to_string)
            .ok_or_else(|| format!("no container for {service}"))
    }

    async fn inspect(&self, id: &str, format: &str) -> Result<String, String> {
        let args = ["inspect", "--format", format, id]
            .map(String::from)
            .to_vec();
        let out = self
            .runner
            .run(args, vec![])
            .await
            .map_err(|e| format!("docker inspect: {e}"))?;
        if out.success {
            Ok(out.stdout.trim().to_string())
        } else {
            Err(format!("docker inspect {id}: {}", out.stderr.trim()))
        }
    }

    /// `services`' containers, stopped ones included.
    async fn containers(&self, services: &[&str]) -> Result<Vec<Container>, String> {
        let mut args = vec!["ps", "-a", "--format", "json"];
        args.extend(services);
        parse_ps(&self.compose(&args).await?)
    }

    /// A container's environment.
    async fn env_of(&self, id: &str) -> Result<Vec<String>, String> {
        let json = self.inspect(id, "{{json .Config.Env}}").await?;
        serde_json::from_str(&json).map_err(|e| format!("{id}'s environment: {e}"))
    }

    /// The image ID a service's container runs.
    pub async fn image_id(&self, service: &str) -> Result<String, String> {
        let id = self.container(service).await?;
        self.inspect(&id, "{{.Image}}").await
    }

    /// A service's container environment (its first container's).
    pub async fn container_env(&self, service: &str) -> Result<Vec<String>, String> {
        let id = self.container(service).await?;
        self.env_of(&id)
            .await
            .map_err(|e| format!("{service}: {e}"))
    }

    /// The setting `name` in `service`'s container is `want`, or an error naming both.
    async fn check_env(&self, service: &str, name: &str, want: &str) -> Result<(), String> {
        let env = self.container_env(service).await?;
        match env_value(&env, name) {
            Some(v) if v == want => Ok(()),
            found => Err(format!(
                "{service} runs with {name}={}, not {want}",
                found.unwrap_or("(unset)")
            )),
        }
    }

    /// The GL and reconciliation start on the profile's first day (`GL_FIRST_DAY` in `.env`).
    pub async fn check_first_day(&self, first: Date) -> Result<(), String> {
        for service in ["gl", "recon"] {
            self.check_env(service, "GL_FIRST_DAY", &first.to_string())
                .await
                .map_err(|e| {
                    format!("{e}: set GL_FIRST_DAY in .env to the profile's first day and reset")
                })?;
        }
        Ok(())
    }

    /// Runs `shape`: `docker compose up -d --no-deps batch-worker` with its `WORKERS`,
    /// `WORKER_CONTAINERS`, `BATCH_GROUP` and `BATCH_MAX_LINES_PER_S` (never a bare `up -d`, which would run the
    /// one-shot `migrate` and `init` again), then waits until every batch-worker container is
    /// healthy and checks the shape ([`Deployed::check_shape`]).
    pub async fn apply_shape(&self, shape: WorkerShape) -> Result<(), String> {
        self.ledger.lock().unwrap_or_else(|p| p.into_inner()).shape = shape;
        self.compose(&["up", "-d", "--no-deps", BATCH_WORKER])
            .await?;
        self.wait_services_healthy(&[BATCH_WORKER]).await?;
        self.check_shape(shape.workers, shape.containers).await
    }

    /// Runs `n` extra api replicas: `docker compose up -d --no-deps api-extra` with `API_EXTRA`
    /// set to `n` (the service's `deploy.replicas`), then waits until they are healthy and
    /// counts them ([`Deployed::check_api_extra`]). The first api (the one with the host's
    /// ports) is not touched.
    pub async fn apply_api_replicas(&self, n: u32) -> Result<(), String> {
        self.ledger
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .api_extra = n;
        self.compose(&["up", "-d", "--no-deps", "api-extra"])
            .await?;
        self.wait_services_healthy(&["api-extra"]).await?;
        self.check_api_extra(n).await
    }

    /// Runs the api's settings (profiling spec, P3 and P1b): `API_DB_CONNECTIONS` and
    /// `PREPARED_STATEMENTS` on every compose call from now, and `docker compose up -d
    /// --no-deps api sweep`, which recreates the two if their settings changed; the workers
    /// follow with [`Deployed::apply_shape`]. Then waits until both are healthy.
    pub async fn apply_api_settings(
        &self,
        api_db_connections: u32,
        prepared_statements: bool,
    ) -> Result<(), String> {
        {
            let mut l = self.ledger.lock().unwrap_or_else(|p| p.into_inner());
            l.api_db_connections = api_db_connections;
            l.prepared_statements = prepared_statements;
        }
        self.compose(&["up", "-d", "--no-deps", "api", "sweep"])
            .await?;
        self.wait_services_healthy(&["api", "sweep"]).await
    }

    /// Every running ledger container (`api`, `api-extra`, `batch-worker`, `sweep`) runs with
    /// `API_DB_CONNECTIONS` = `api_db_connections` and `PREPARED_STATEMENTS` as asked;
    /// otherwise an error naming the container and what it runs with.
    pub async fn check_api_settings(
        &self,
        api_db_connections: u32,
        prepared_statements: bool,
    ) -> Result<(), String> {
        let want = [
            ("API_DB_CONNECTIONS", api_db_connections.to_string()),
            (
                "PREPARED_STATEMENTS",
                on_off(prepared_statements).to_string(),
            ),
        ];
        for c in self.containers(&LEDGER_SERVICES).await? {
            if c.state != "running" {
                continue;
            }
            let env = self.env_of(&c.id).await?;
            for (name, v) in &want {
                let found = env_value(&env, name);
                if found != Some(v.as_str()) {
                    return Err(format!(
                        "{} container {} runs with {name}={}, not {v}",
                        c.service,
                        c.id,
                        found.unwrap_or("(unset)")
                    ));
                }
            }
        }
        Ok(())
    }

    /// The running `api-extra` containers are `n`; otherwise an error naming the count.
    pub async fn check_api_extra(&self, n: u32) -> Result<(), String> {
        let running = self
            .containers(&["api-extra"])
            .await?
            .into_iter()
            .filter(|c| c.service == "api-extra" && c.state == "running")
            .count();
        if running != n as usize {
            return Err(format!(
                "the stack runs {running} api-extra container(s), not {n}"
            ));
        }
        Ok(())
    }

    /// The compose project this harness acts on: `COMPOSE_PROJECT_NAME`, or compose.yaml's
    /// `name:` when unset.
    pub fn project_name(&self) -> &str {
        self.project.as_deref().unwrap_or(DEFAULT_PROJECT)
    }

    /// The stack the harness acts on is the stack it measures (final review B, I4): on the
    /// stack's network, its own container (`$HOSTNAME`, the `load` container) is of the project
    /// it acts on; from the host, the postgres container publishing `POSTGRES_PORT` is.
    /// Refused otherwise, before anything starts.
    pub async fn check_project(&self) -> Result<(), String> {
        let own = std::env::var("HOSTNAME").ok().filter(|h| !h.is_empty());
        self.check_project_from(own.as_deref()).await
    }

    /// [`Deployed::check_project`], the harness's own container being `own` (network mode).
    pub async fn check_project_from(&self, own: Option<&str>) -> Result<(), String> {
        let want = self.project_name();
        let hint = "set COMPOSE_PROJECT_NAME to the stack measured";
        match self.reach {
            Reach::Network => {
                let own = own.ok_or_else(|| {
                    format!("the harness's own container is unknown (no HOSTNAME): {hint}")
                })?;
                let found = self
                    .inspect(
                        own,
                        "{{index .Config.Labels \"com.docker.compose.project\"}}",
                    )
                    .await?;
                if found != want {
                    return Err(format!(
                        "the harness runs in compose project {found:?} but would act on \
                         {want:?}: {hint}"
                    ));
                }
            }
            Reach::Host => {
                let port = self.setting("POSTGRES_PORT")?;
                let args = [
                    "ps",
                    "--filter",
                    &format!("publish={port}"),
                    "--format",
                    "{{.Label \"com.docker.compose.project\"}} \
                     {{.Label \"com.docker.compose.service\"}}",
                ]
                .map(String::from)
                .to_vec();
                let out = self
                    .runner
                    .run(args, vec![])
                    .await
                    .map_err(|e| format!("docker ps: {e}"))?;
                if !out.success {
                    return Err(format!("docker ps: {}", out.stderr.trim()));
                }
                let owners: Vec<(&str, &str)> = out
                    .stdout
                    .lines()
                    .filter_map(|l| l.trim().split_once(' '))
                    .collect();
                if !owners.contains(&(want, "postgres")) {
                    let found = if owners.is_empty() {
                        "no container".to_string()
                    } else {
                        owners
                            .iter()
                            .map(|(p, s)| format!("{p}'s {s}"))
                            .collect::<Vec<_>>()
                            .join(", ")
                    };
                    return Err(format!(
                        "POSTGRES_PORT {port} is published by {found}, not by {want:?}'s \
                         postgres: the run would measure one stack and act on another; {hint}"
                    ));
                }
            }
        }
        Ok(())
    }

    /// More than one api replica cannot be reached from the host: a container's address is
    /// not routable from macOS, and only the first api publishes ports.
    pub fn check_replicas_reachable(&self, api_replicas: u32) -> Result<(), String> {
        if api_replicas > 1 && self.reach == Reach::Host {
            return Err(format!(
                "api_replicas {api_replicas} needs the harness on the stack's network \
                 (HPTP_STACK_NETWORK=1, the load service): the replicas' container addresses \
                 are unreachable from the host, and only the first api publishes ports"
            ));
        }
        Ok(())
    }

    /// The `api-extra` replicas as the next compose call sets them, without running them.
    pub fn set_api_extra(&self, n: u32) {
        self.ledger
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .api_extra = n;
    }

    /// The ledger's start for a run: the api's replicas, settings and the workers' shape, each
    /// read back. Order matters: `API_EXTRA` is set first, so every service's compose
    /// configuration carries it and none is recreated for it later; the api's settings come
    /// before the replicas, which are created with them; the replicas are brought to their
    /// count (leftovers from an earlier run removed) before the settings check reads every
    /// ledger container, replicas included. Last, the replicas' addresses are resolved.
    pub async fn start_ledger(
        &self,
        api_replicas: u32,
        api_db_connections: u32,
        prepared_statements: bool,
        shape: WorkerShape,
    ) -> Result<(), String> {
        self.check_replicas_reachable(api_replicas)?;
        let extra = api_replicas.saturating_sub(1);
        self.set_api_extra(extra);
        self.apply_api_settings(api_db_connections, prepared_statements)
            .await?;
        self.apply_api_replicas(extra).await?;
        self.apply_shape(shape).await?;
        self.check_api_settings(api_db_connections, prepared_statements)
            .await?;
        self.resolve_api_addresses().await
    }

    /// Hostname to network address of the running containers of `services`, from `docker
    /// inspect`.
    pub async fn hosts(&self, services: &[&str]) -> Result<BTreeMap<String, String>, String> {
        let mut hosts = BTreeMap::new();
        for c in self.containers(services).await? {
            if c.state != "running" {
                continue;
            }
            let text = self.inspect(&c.id, HOST_FORMAT).await?;
            let (host, addr) =
                parse_host(&text).map_err(|e| format!("{} {}: {e}", c.service, c.id))?;
            hosts.insert(host, addr);
        }
        Ok(hosts)
    }

    /// The api replicas' addresses, resolved from the Docker API: at a run's start and after
    /// every `restart_ledger` (a restarted container may have another address). One api (no
    /// `api-extra`): nothing to resolve, and [`Stack::intake_url`] is the one address. More:
    /// every running `api` and `api-extra` container, which must be as many as asked.
    pub async fn resolve_api_addresses(&self) -> Result<(), String> {
        let want = 1 + self.api_extra() as usize;
        let addresses = if want == 1 {
            vec![]
        } else {
            self.check_replicas_reachable(want as u32)?;
            let found: Vec<String> = self
                .hosts(&["api", "api-extra"])
                .await?
                .into_values()
                .map(|a| format!("{a}:{API_PORT}"))
                .collect();
            if found.len() != want {
                return Err(format!(
                    "{} api container(s) have an address, not {want}",
                    found.len()
                ));
            }
            found
        };
        *self.api_addresses.lock().unwrap_or_else(|p| p.into_inner()) = addresses;
        Ok(())
    }

    /// The running `batch-worker` containers are `worker_containers`, each with
    /// `BATCH_WORKERS` set to `workers`; otherwise an error naming the difference.
    pub async fn check_shape(&self, workers: u32, worker_containers: u32) -> Result<(), String> {
        let running: Vec<Container> = self
            .containers(&[BATCH_WORKER])
            .await?
            .into_iter()
            .filter(|c| c.service == BATCH_WORKER && c.state == "running")
            .collect();
        if running.len() != worker_containers as usize {
            return Err(format!(
                "the stack runs {} batch-worker container(s), not {worker_containers}",
                running.len()
            ));
        }
        for c in &running {
            let env = self.env_of(&c.id).await?;
            let found = env_value(&env, "BATCH_WORKERS");
            if found != Some(workers.to_string().as_str()) {
                return Err(format!(
                    "batch-worker container {} runs with BATCH_WORKERS={}, not {workers}",
                    c.id,
                    found.unwrap_or("(unset)")
                ));
            }
        }
        Ok(())
    }

    /// Every running container of `services` healthy, and each service with at least one
    /// (`batch-worker` with exactly its shape's count), within [`HEALTH_LIMIT`].
    async fn wait_services_healthy(&self, services: &[&str]) -> Result<(), String> {
        let want = self.worker_containers() as usize;
        let want_extra = self.api_extra() as usize;
        let start = Instant::now();
        loop {
            let listed = self.containers(services).await?;
            let mut waiting = vec![];
            for s in services {
                let running: Vec<&Container> = listed
                    .iter()
                    .filter(|c| c.service == *s && c.state == "running")
                    .collect();
                let count_ok = if *s == BATCH_WORKER {
                    running.len() == want
                } else if *s == "api-extra" {
                    running.len() == want_extra
                } else {
                    !running.is_empty()
                };
                if !count_ok || running.iter().any(|c| c.health != "healthy") {
                    waiting.push(*s);
                }
            }
            if waiting.is_empty() {
                return Ok(());
            }
            if start.elapsed() > HEALTH_LIMIT {
                return Err(format!(
                    "not healthy within {} s: {}",
                    HEALTH_LIMIT.as_secs(),
                    waiting.join(", ")
                ));
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// Notes each consumer's Docker restart count: a run counts its own restarts.
    pub async fn begin_run(&self) -> Result<(), String> {
        self.rebaseline(&CONSUMERS).await
    }

    /// Notes `services`' Docker restart counts now: at the run's start, and after a start by
    /// hand, which resets the count.
    async fn rebaseline(&self, services: &[&str]) -> Result<(), String> {
        for name in services {
            let id = self.container(name).await?;
            let n: i64 = self
                .inspect(&id, "{{.RestartCount}}")
                .await?
                .parse()
                .unwrap_or(0);
            self.baseline
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(name.to_string(), n);
        }
        Ok(())
    }

    /// The connector and its task run and the replication slot is active.
    async fn wait_connector(&self) -> Result<(), String> {
        let url = format!(
            "http://{}/connectors/ledger-outbox/status",
            self.local("CONNECT_PORT")
        );
        let start = Instant::now();
        loop {
            let running = match reqwest::get(&url).await {
                Ok(r) => r.json::<serde_json::Value>().await.is_ok_and(|s| {
                    s["connector"]["state"] == "RUNNING" && s["tasks"][0]["state"] == "RUNNING"
                }),
                Err(_) => false,
            };
            if running && let Ok(c) = crate::db::connect(&self.admin_db_url()).await {
                let active = c
                        .query_opt(
                            "SELECT 1 FROM pg_replication_slots WHERE slot_name = 'ledger_outbox' AND active",
                            &[],
                        )
                        .await
                        .ok()
                        .flatten()
                        .is_some();
                if active {
                    return Ok(());
                }
            }
            if start.elapsed() > HEALTH_LIMIT {
                return Err("the connector did not run again".into());
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// `docker compose down -v` and `up -d`, then `migrate` and `init` exited 0 and `api` and
    /// `sweep` healthy (`POST /stack/reset`). The products the harness wrote are removed.
    pub async fn reset(&self, progress: &ResetProgress) -> Result<(), String> {
        progress.step("docker compose down -v");
        self.compose(&["down", "-v", "--remove-orphans"]).await?;
        self.clear_products()?;
        {
            let mut l = self.ledger.lock().unwrap_or_else(|p| p.into_inner());
            l.product = DEFAULT_PRODUCT.into();
        }
        progress.step("docker compose up -d");
        self.compose(&["up", "-d"]).await?;
        progress.step("waiting for migrate's and init's exit and api's and sweep's health");
        self.wait_ready().await
    }

    /// `migrate` and `init` exited 0, and `api` and `sweep` healthy.
    pub async fn wait_ready(&self) -> Result<(), String> {
        for one_shot in ["migrate", "init"] {
            self.wait_exited_ok(one_shot).await?;
        }
        self.wait_services_healthy(&["api", "sweep"]).await
    }

    /// A one-shot service's container exited 0, within [`HEALTH_LIMIT`].
    async fn wait_exited_ok(&self, service: &str) -> Result<(), String> {
        let start = Instant::now();
        loop {
            if let Ok(id) = self.container(service).await {
                let s = self
                    .inspect(&id, "{{.State.Status}} {{.State.ExitCode}}")
                    .await?;
                match s.split_once(' ') {
                    Some(("exited", "0")) => return Ok(()),
                    Some(("exited", code)) => {
                        return Err(format!(
                            "{service} exited with code {code}: see `docker compose logs {service}`"
                        ));
                    }
                    _ => {}
                }
            }
            if start.elapsed() > HEALTH_LIMIT {
                return Err(format!("{service} did not finish"));
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    fn clear_products(&self) -> Result<(), String> {
        let dir = self.products_dir();
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return Ok(());
        };
        for e in entries.flatten() {
            let p = e.path();
            if p.is_file() && p.file_name().is_some_and(|n| n != ".gitignore") {
                std::fs::remove_file(&p).map_err(|e| format!("{}: {e}", p.display()))?;
            }
        }
        Ok(())
    }

    async fn restart_ledger_container(
        &self,
        product: Option<&Path>,
        graceful: bool,
    ) -> Result<(), String> {
        if let Some(p) = product {
            let repo_products = super::repo_products();
            let path = container_path(p, &repo_products, &self.products_dir())?;
            self.ledger
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .product = path;
        }
        // `stop` waits each service's own stop_grace_period (compose.yaml)
        let first = if graceful { "stop" } else { "kill" };
        let mut args = vec![first];
        args.extend(LEDGER_SERVICES);
        self.compose(&args).await?;
        let mut args = vec!["up", "-d", "--no-deps"];
        args.extend(LEDGER_SERVICES);
        self.compose(&args).await?;
        self.wait_services_healthy(&LEDGER_SERVICES).await?;
        // every ledger container runs the new product: no two products at once
        let s = self.ledger_settings();
        for c in self.containers(&LEDGER_SERVICES).await? {
            if c.state != "running" {
                continue;
            }
            let env = self.env_of(&c.id).await?;
            let found = env_value(&env, "PRODUCT_PATH");
            if found != Some(s.product.as_str()) {
                return Err(format!(
                    "{} container {} runs with PRODUCT_PATH={}, not {}",
                    c.service,
                    c.id,
                    found.unwrap_or("(unset)"),
                    s.product
                ));
            }
        }
        // the run's worker shape and api replicas, checked after each restart (a difference
        // stops the run); the replicas may have new addresses
        self.check_shape(s.shape.workers, s.shape.containers)
            .await?;
        self.check_api_extra(s.api_extra).await?;
        self.resolve_api_addresses().await?;
        self.record_hosts_or_warn().await;
        Ok(())
    }

    /// Reads the hostname and address of every running container the profile report joins
    /// ([`PROFILED_SERVICES`]) and keeps them with those read before.
    pub async fn record_hosts(&self) -> Result<(), String> {
        let found = self.hosts(&PROFILED_SERVICES).await?;
        let mut seen = self.seen_hosts.lock().unwrap_or_else(|p| p.into_inner());
        for (host, addr) in found {
            seen.entry(host).or_default().insert(addr);
        }
        Ok(())
    }

    async fn record_hosts_or_warn(&self) {
        if let Err(e) = self.record_hosts().await {
            tracing::warn!("the containers' hostnames: {e}");
        }
    }

    /// Every address each hostname had, as [`Deployed::record_hosts`] read them.
    pub fn hosts_seen(&self) -> BTreeMap<String, BTreeSet<String>> {
        self.seen_hosts
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    async fn restart_service(&self, name: &str) -> Result<(), String> {
        self.compose(&["kill", name]).await?;
        self.compose(&["up", "-d", "--no-deps", name]).await?;
        Ok(())
    }

    async fn produce(&self, key: &[u8], value: &[u8]) -> Result<(), String> {
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", self.brokers())
            .create()
            .map_err(|e| e.to_string())?;
        producer
            .send(
                FutureRecord::to(TOPIC).key(key).payload(value),
                Duration::from_secs(30),
            )
            .await
            .map(|_| ())
            .map_err(|(e, _)| e.to_string())
    }

    /// Each consumer's container: status, exit code, restart count. A failing docker call is
    /// an error, never "no consumer stopped".
    async fn consumer_states(&self) -> Result<Vec<(String, String, i64, i64)>, String> {
        let mut args = vec!["ps", "-a", "--format", "{{.Service}} {{.ID}}"];
        args.extend(CONSUMERS);
        let listed = self.compose(&args).await?;
        let mut states = Vec::new();
        for line in listed.lines() {
            let Some((service, id)) = line.split_once(' ') else {
                continue;
            };
            let text = self
                .inspect(
                    id,
                    "{{.State.Status}} {{.State.ExitCode}} {{.RestartCount}}",
                )
                .await?;
            let mut f = text.split_whitespace();
            let (Some(status), Some(exit), Some(restarts)) = (f.next(), f.next(), f.next()) else {
                return Err(format!("docker inspect {service}: {text:?}"));
            };
            states.push((
                service.to_string(),
                status.to_string(),
                exit.parse().unwrap_or(0),
                restarts.parse().unwrap_or(0),
            ));
        }
        let missing: Vec<&str> = CONSUMERS
            .iter()
            .copied()
            .filter(|c| !states.iter().any(|(s, ..)| s == c))
            .collect();
        if !missing.is_empty() {
            return Err(format!("no container for {}", missing.join(", ")));
        }
        Ok(states)
    }
}

/// `docker stats` of the project's running containers (profiling spec, "Container CPU and
/// memory"): `docker compose ps -q`, then one `docker stats --no-stream`.
impl Deployed {
    /// The postgres container's log since `since_ms` (Unix ms), each line stamped by Docker
    /// (`docker logs --timestamps`); its standard output and error together (PostgreSQL logs
    /// to standard error).
    pub async fn postgres_log_since(&self, since_ms: i64) -> Result<String, String> {
        let id = self.container("postgres").await?;
        let since = jiff::Timestamp::from_millisecond(since_ms)
            .map_err(|e| format!("the window's start {since_ms}: {e}"))?;
        let args = ["logs", "--timestamps", "--since", &since.to_string(), &id]
            .map(String::from)
            .to_vec();
        let out = self
            .runner
            .run(args, vec![])
            .await
            .map_err(|e| format!("docker logs: {e}"))?;
        if !out.success {
            return Err(format!("docker logs {id}: {}", out.stderr.trim()));
        }
        // stdout then stderr, not interleaved: harmless while postgres logs only to stderr
        Ok(format!("{}{}", out.stdout, out.stderr))
    }
}

/// A role's flame graph target: one running container of its service, at its metrics port.
/// From the host its address cannot be reached (the metrics ports are not published).
impl crate::profiling::flame::Targets for Deployed {
    fn target<'a>(&'a self, role: &'a str) -> BoxFuture<'a, Result<(String, String), String>> {
        async move {
            if self.reach == Reach::Host {
                return Err(
                    "host mode: the containers' metrics ports are not reachable from the host"
                        .to_string(),
                );
            }
            let (host, addr) = self
                .hosts(&[role])
                .await?
                .into_iter()
                .next()
                .ok_or_else(|| format!("no running {role} container"))?;
            Ok((host, format!("http://{addr}:{METRICS_PORT}")))
        }
        .boxed()
    }
}

/// The services whose containers the profile report joins by hostname.
pub const PROFILED_SERVICES: [&str; 8] = [
    "api",
    "api-extra",
    BATCH_WORKER,
    "sweep",
    "gl",
    "readstore",
    "archiver",
    "recon",
];

/// The metrics listener's port in every ledger and consumer container (`METRICS_ADDR`).
const METRICS_PORT: u16 = 9100;

impl crate::profiling::sampler::StatsSource for Deployed {
    fn stats(
        &self,
    ) -> BoxFuture<'_, Result<Vec<crate::profiling::sampler::ContainerStat>, String>> {
        async move {
            let ids: Vec<String> = self
                .compose(&["ps", "-q"])
                .await?
                .lines()
                .map(str::trim)
                .filter(|l| !l.is_empty())
                .map(String::from)
                .collect();
            if ids.is_empty() {
                return Ok(vec![]);
            }
            let mut args: Vec<String> = ["stats", "--no-stream", "--format", "{{json .}}"]
                .map(String::from)
                .to_vec();
            args.extend(ids);
            let out = self
                .runner
                .run(args, vec![])
                .await
                .map_err(|e| format!("docker stats: {e}"))?;
            if !out.success {
                return Err(format!("docker stats: {}", out.stderr.trim()));
            }
            crate::profiling::sampler::parse_docker_stats(&out.stdout)
        }
        .boxed()
    }
}

impl Stack for Deployed {
    fn kind(&self) -> StackKind {
        StackKind::Deployed
    }

    fn intake_url(&self) -> String {
        format!("http://{}", self.local("LEDGER_PORT"))
    }

    fn intake_urls(&self) -> Vec<String> {
        let found = self
            .api_addresses
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        if found.is_empty() {
            vec![self.intake_url()]
        } else {
            found.iter().map(|a| format!("http://{a}")).collect()
        }
    }

    fn operator_url(&self) -> String {
        format!("http://{}", self.local("OPERATOR_PORT"))
    }

    fn operator_token(&self) -> String {
        self.setting("OPERATOR_TOKEN").unwrap_or_default().into()
    }

    fn admin_db_url(&self) -> String {
        format!(
            "postgres://{}:{}@{}/ledger",
            self.setting("POSTGRES_USER").unwrap_or("postgres"),
            self.setting("POSTGRES_PASSWORD").unwrap_or_default(),
            self.local("POSTGRES_PORT")
        )
    }

    fn repair_db_url(&self) -> String {
        format!(
            "postgres://ledger_repair:{}@{}/ledger",
            self.setting("LEDGER_REPAIR_PASSWORD").unwrap_or_default(),
            self.local("POSTGRES_PORT")
        )
    }

    fn gl_db_url(&self) -> String {
        format!(
            "postgres://{}:{}@{}/gl",
            self.setting("POSTGRES_USER").unwrap_or("postgres"),
            self.setting("POSTGRES_PASSWORD").unwrap_or_default(),
            self.local("POSTGRES_PORT")
        )
    }

    fn brokers(&self) -> String {
        ["KAFKA_1_PORT", "KAFKA_2_PORT", "KAFKA_3_PORT"]
            .iter()
            .map(|p| self.local(p))
            .collect::<Vec<_>>()
            .join(",")
    }

    fn objects(&self, bucket: &str) -> Arc<dyn ObjectStore> {
        Arc::new(
            AmazonS3Builder::new()
                .with_endpoint(format!("http://{}", self.local("MINIO_PORT")))
                .with_bucket_name(bucket)
                .with_access_key_id(self.setting("MINIO_USER").unwrap_or_default())
                .with_secret_access_key(self.setting("MINIO_PASSWORD").unwrap_or_default())
                .with_region("us-east-1")
                .with_allow_http(true)
                .build()
                .expect("an S3 client"),
        )
    }

    fn products_dir(&self) -> PathBuf {
        self.dir.join("products")
    }

    fn mongo(&self) -> MongoUris {
        let at = self.local("MONGODB_PORT");
        MongoUris {
            uri: format!(
                "mongodb://readstore:{}@{at}/?authSource={READSTORE_DB}",
                self.setting("READSTORE_MONGO_PASSWORD").unwrap_or_default()
            ),
            reader_uri: format!(
                "mongodb://recon:{}@{at}/?authSource={READSTORE_DB}",
                self.setting("RECON_MONGO_PASSWORD").unwrap_or_default()
            ),
            database: READSTORE_DB.into(),
        }
    }

    fn consumer_failures(&self) -> BoxFuture<'_, Vec<String>> {
        async move {
            let states = match self.consumer_states().await {
                Ok(s) => s,
                Err(e) => return vec![format!("the consumers' containers: {e}")],
            };
            let base = self
                .baseline
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            states
                .into_iter()
                .filter_map(|(service, status, exit, restarts)| {
                    let b = base.get(&service).copied().unwrap_or(restarts);
                    stopped_why(&status, exit, restarts, b).map(|why| format!("{service}: {why}"))
                })
                .collect()
        }
        .boxed()
    }

    fn faults(&self) -> &dyn Faults {
        self
    }

    /// On the stack's network only: from the host (`HOST_LOAD=1`) the clock is the host's.
    fn observer_legs(&self) -> bool {
        self.reach == Reach::Network
    }
}

impl Faults for Deployed {
    fn restart_ledger<'a>(
        &'a self,
        product: Option<&'a Path>,
        graceful: bool,
    ) -> BoxFuture<'a, Result<(), String>> {
        self.restart_ledger_container(product, graceful).boxed()
    }

    fn restart_connect(&self) -> BoxFuture<'_, Result<(), String>> {
        async move {
            self.restart_service("connect").await?;
            self.wait_connector().await
        }
        .boxed()
    }

    fn restart_consumer<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<(), String>> {
        async move {
            if !CONSUMERS.contains(&name) {
                return Err(format!("no consumer {name}"));
            }
            self.restart_service(name).await?;
            self.record_hosts_or_warn().await;
            // a start by hand resets Docker's restart count
            self.rebaseline(&[name]).await
        }
        .boxed()
    }

    fn produce_raw<'a>(
        &'a self,
        key: &'a [u8],
        value: &'a [u8],
    ) -> BoxFuture<'a, Result<(), String>> {
        self.produce(key, value).boxed()
    }
}

/// `docker compose`'s first arguments, and whether `compose_file` (`COMPOSE_FILE`) is honoured:
/// it is when its first entry is the stack's own `compose.yaml` (the `metrics` override sets it,
/// with `COMPOSE_PROFILES`, in the `load` container, so a fault's restart and `POST /stack/reset`
/// keep the metrics on), and then no `-f` is given. Otherwise `-f compose.yaml`: a
/// `COMPOSE_FILE` for another project never gets this stack's `down -v`. The stack's directory
/// is the project's either way.
fn compose_args(
    dir: &Path,
    compose_file: Option<&std::ffi::OsStr>,
) -> (Vec<std::ffi::OsString>, bool) {
    let own = dir.join("compose.yaml");
    let honoured = compose_file
        .and_then(|f| f.to_str())
        .and_then(|f| f.split(':').next())
        .is_some_and(|first| Path::new(first) == own);
    let mut a = vec!["compose".into()];
    if !honoured {
        a.push("-f".into());
        a.push(dir.join("compose.yaml").into_os_string());
    }
    a.push("--project-directory".into());
    a.push(dir.as_os_str().to_owned());
    (a, honoured)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `docker inspect --format` [`HOST_FORMAT`]: the hostname, then the addresses of each
    /// network the container is on (a fixture of what Docker prints).
    #[test]
    fn a_host_is_its_hostname_and_first_address() {
        assert_eq!(
            parse_host("3f2a9c1d7e44 172.20.0.5 \n"),
            Ok(("3f2a9c1d7e44".into(), "172.20.0.5".into()))
        );
        // two networks: the first address
        assert_eq!(
            parse_host("abc 172.20.0.5 10.1.0.3 "),
            Ok(("abc".into(), "172.20.0.5".into()))
        );
        // a container with no address (stopped, host network): an error
        assert!(parse_host("abc \n").is_err());
        assert!(parse_host("").is_err());
    }

    /// With `COMPOSE_FILE` naming the stack's own compose.yaml first (the `metrics` override
    /// sets it in `load`), compose's own file list is used: no `-f`, the project directory
    /// kept. Unset, empty, or another project's (a user's shell): `-f compose.yaml`, and the
    /// variable is not passed on.
    #[test]
    fn compose_names_its_file_unless_compose_file_is_the_stacks() {
        let dir = Path::new("/repo/deploy/stack");
        let args = |file: Option<&str>| {
            let (args, honoured) = compose_args(dir, file.map(std::ffi::OsStr::new));
            let args = args
                .into_iter()
                .map(|a| a.to_string_lossy().into_owned())
                .collect::<Vec<_>>();
            (args, honoured)
        };
        let own = |honoured| {
            (
                vec![
                    "compose".to_string(),
                    "-f".into(),
                    "/repo/deploy/stack/compose.yaml".into(),
                    "--project-directory".into(),
                    "/repo/deploy/stack".into(),
                ],
                honoured,
            )
        };
        assert_eq!(args(None), own(false));
        assert_eq!(args(Some("")), own(false));
        // another project's files: ignored, so a reset cannot `down -v` that project
        assert_eq!(args(Some("/elsewhere/compose.yaml")), own(false));
        assert_eq!(
            args(Some(
                "/elsewhere/compose.yaml:/repo/deploy/stack/compose.yaml"
            )),
            own(false)
        );
        // the stack's own, alone or with the metrics override
        let honoured = (
            vec![
                "compose".to_string(),
                "--project-directory".into(),
                "/repo/deploy/stack".into(),
            ],
            true,
        );
        assert_eq!(args(Some("/repo/deploy/stack/compose.yaml")), honoured);
        assert_eq!(
            args(Some(
                "/repo/deploy/stack/compose.yaml:/repo/deploy/stack/metrics.compose.yaml"
            )),
            honoured
        );
    }

    #[test]
    fn the_env_file_is_read_as_compose_reads_it() {
        let m = parse_env("# c\n\nA=1\nB = two \nC=\"q v\"\nD='s'\nnot a line\nE=x=y\n");
        assert_eq!(m["A"], "1");
        assert_eq!(m["B"], "two");
        assert_eq!(m["C"], "q v");
        assert_eq!(m["D"], "s");
        assert_eq!(m["E"], "x=y");
        assert_eq!(m.len(), 5);
    }

    #[test]
    fn the_stacks_env_file_sets_what_the_harness_reads() {
        let d = Deployed::at(stack_dir(), Reach::Host).expect("deploy/stack/.env");
        for name in [
            "GL_FIRST_DAY",
            "POSTGRES_USER",
            "POSTGRES_PASSWORD",
            "LEDGER_REPAIR_PASSWORD",
            "OPERATOR_TOKEN",
            "MINIO_USER",
            "MINIO_PASSWORD",
            "READSTORE_MONGO_PASSWORD",
            "RECON_MONGO_PASSWORD",
            "LEDGER_PORT",
            "OPERATOR_PORT",
            "POSTGRES_PORT",
            "KAFKA_1_PORT",
            "KAFKA_2_PORT",
            "KAFKA_3_PORT",
            "CONNECT_PORT",
            "MINIO_PORT",
            "MONGODB_PORT",
        ] {
            assert!(d.setting(name).is_ok(), "{name}");
        }
        assert_eq!(d.brokers().split(',').count(), 3);
        assert!(d.intake_url().starts_with("http://127.0.0.1:"));
    }

    #[test]
    fn the_observer_keeps_its_legs_on_the_stacks_network_only() {
        // host mode (HOST_LOAD=1): the observer's clock is the host's, not the Docker VM's
        let host = Deployed::at(stack_dir(), Reach::Host).unwrap();
        let net = Deployed::at(stack_dir(), Reach::Network).unwrap();
        assert!(!host.observer_legs());
        assert!(net.observer_legs());
    }

    #[test]
    fn the_stack_is_reached_on_its_host_ports_or_on_its_network() {
        assert_eq!(Reach::from_var(None), Ok(Reach::Host));
        assert_eq!(Reach::from_var(Some("")), Ok(Reach::Host));
        assert_eq!(Reach::from_var(Some("0")), Ok(Reach::Host));
        assert_eq!(Reach::from_var(Some("1")), Ok(Reach::Network));
        assert_eq!(Reach::from_var(Some("true")), Ok(Reach::Network));
        assert!(Reach::from_var(Some("yes")).is_err());

        let host = Deployed::at(stack_dir(), Reach::Host).unwrap();
        let net = Deployed::at(stack_dir(), Reach::Network).unwrap();
        assert_eq!(
            host.brokers(),
            "127.0.0.1:19092,127.0.0.1:19093,127.0.0.1:19094"
        );
        assert_eq!(net.brokers(), "kafka-1:9092,kafka-2:9092,kafka-3:9092");
        assert_eq!(net.intake_url(), "http://api:8080");
        assert_eq!(net.operator_url(), "http://api:8081");
        assert_eq!(host.intake_url(), "http://127.0.0.1:18080");
        assert_eq!(
            net.admin_db_url(),
            "postgres://postgres:postgres@postgres:5432/ledger"
        );
        assert_eq!(
            net.repair_db_url(),
            "postgres://ledger_repair:repair@postgres:5432/ledger"
        );
        assert_eq!(
            net.gl_db_url(),
            "postgres://postgres:postgres@postgres:5432/gl"
        );
        assert!(net.mongo().uri.contains("@mongodb:27017/"));
        assert!(net.mongo().reader_uri.contains("@mongodb:27017/"));
        assert_eq!(net.local("CONNECT_PORT"), "connect:8083");
        assert_eq!(net.local("MINIO_PORT"), "minio:9000");
        // the products are the same files either way
        assert_eq!(net.products_dir(), host.products_dir());
    }

    #[test]
    fn the_network_addresses_are_compose_yamls_container_ports() {
        let compose = std::fs::read_to_string(stack_dir().join("compose.yaml")).unwrap();
        for (setting, service, port) in ADDRESSES {
            if let Some(n) = service.strip_prefix("kafka-") {
                // the brokers' listener for the stack's network, advertised as kafka-N:9092
                assert!(
                    compose.contains(&format!("DOCKER://kafka-{n}:{port}")),
                    "{service}:{port}"
                );
                assert!(
                    compose.contains(&format!("${{{setting}}}:9094")),
                    "{setting}"
                );
            } else {
                assert!(
                    compose.contains(&format!("\"127.0.0.1:${{{setting}}}:{port}\"")),
                    "{setting} -> {service}:{port}"
                );
            }
        }
    }

    #[test]
    fn compose_ps_json_is_read_in_either_form() {
        let one = r#"{"ID":"w1","Service":"batch-worker","State":"running","Health":"healthy"}"#;
        let two = r#"{"ID":"w2","Service":"batch-worker","State":"exited","Health":""}"#;
        let want = vec![
            Container {
                id: "w1".into(),
                service: "batch-worker".into(),
                state: "running".into(),
                health: "healthy".into(),
            },
            Container {
                id: "w2".into(),
                service: "batch-worker".into(),
                state: "exited".into(),
                health: String::new(),
            },
        ];
        assert_eq!(parse_ps(&format!("{one}\n{two}\n")).unwrap(), want);
        assert_eq!(parse_ps(&format!("[{one},{two}]")).unwrap(), want);
        assert_eq!(parse_ps("").unwrap(), vec![]);
        assert!(parse_ps("nope").is_err());
    }

    #[test]
    fn a_containers_setting_is_found_by_name() {
        let env = vec![
            "BATCH_WORKERS=8".to_string(),
            "PRODUCT_PATH=/a=b".to_string(),
        ];
        assert_eq!(env_value(&env, "BATCH_WORKERS"), Some("8"));
        assert_eq!(env_value(&env, "PRODUCT_PATH"), Some("/a=b"));
        assert_eq!(env_value(&env, "WORK"), None);
    }

    #[test]
    fn a_consumer_has_stopped_when_exited_or_in_a_restart_loop() {
        assert_eq!(stopped_why("running", 0, 3, 3), None);
        assert_eq!(stopped_why("restarting", 1, 7, 3), None);
        assert!(stopped_why("restarting", 1, 8, 3).is_some());
        assert!(stopped_why("exited", 0, 0, 0).unwrap().contains("code 0"));
        assert!(stopped_why("dead", 137, 0, 0).is_some());
    }

    #[test]
    fn a_product_is_mapped_into_the_containers() {
        let base = std::env::temp_dir().join(format!("deployed-paths-{}", std::process::id()));
        let (repo, stack) = (base.join("products"), base.join("stack"));
        std::fs::create_dir_all(&repo).unwrap();
        std::fs::create_dir_all(&stack).unwrap();
        std::fs::write(repo.join("p.json"), "{}").unwrap();
        std::fs::write(stack.join("poisoned.json"), "{}").unwrap();
        std::fs::write(base.join("elsewhere.json"), "{}").unwrap();
        assert_eq!(
            container_path(&repo.join("p.json"), &repo, &stack).unwrap(),
            "/app/products/p.json"
        );
        assert_eq!(
            container_path(&stack.join("../stack/poisoned.json"), &repo, &stack).unwrap(),
            "/app/stack-products/poisoned.json"
        );
        assert!(container_path(&base.join("elsewhere.json"), &repo, &stack).is_err());
        std::fs::remove_dir_all(&base).unwrap();
    }
}
