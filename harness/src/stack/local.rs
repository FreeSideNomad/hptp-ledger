//! The local stack (spec, "The two stacks"): PostgreSQL with pgmq, one KRaft broker, Kafka
//! Connect with `deploy/debezium/ledger-outbox.json`, MinIO and MongoDB in containers on one
//! Docker network; the ledger service and the four consumers (the read store, the GL, the
//! archiver and reconciliation) as tasks in this process.
//!
//! Built from a copy of `crates/cdc/tests/support/mod.rs` (a test module, not a library; making
//! `cdc`'s tests use this one is a later cleanup).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use futures::FutureExt;
use futures::future::BoxFuture;
use jiff::civil::Date;
use ledger::clock::Clock;
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::types::RDKafkaErrorCode;
use testcontainers::core::{ExecCommand, IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use testcontainers_modules::mongo::Mongo;
use testcontainers_modules::postgres::Postgres;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, oneshot, watch};
use tokio::task::JoinHandle;
use uuid::Uuid;

pub use super::product_path;
use super::{
    ARCHIVE_BUCKET, CONSUMERS, Faults, GL_BUCKET, MongoUris, READSTORE_DB, RECON_BUCKET, Stack,
    gl_rules_path,
};
use crate::observe::TOPIC;
use crate::profile::{Profile, StackKind};

/// The connector registration, as deployed.
pub const CONNECTOR: &str = include_str!("../../../deploy/debezium/ledger-outbox.json");
/// `events`' partitions in the local stack.
pub const PARTITIONS: &str = "3";
const OPERATOR_TOKEN: &str = "harness-operator-token-0123456789";
const MINIO_USER: &str = "harness";
const MINIO_PASSWORD: &str = "harness-secret";
/// Contract 5's reader: reconciliation's MongoDB user, which may only read `accounts` and
/// `postings`.
pub const MONGO_READER: &str = "recon";
const MONGO_READER_PASSWORD: &str = "recon-secret";
/// MongoDB's administrator, created through the localhost exception: the read store writes as it.
const MONGO_ADMIN: &str = "harness";
const MONGO_ADMIN_PASSWORD: &str = "harness-secret";
/// The in-process service's batch workers (`BatchConfig::workers`, `BATCH_WORKERS`'s default 8)
/// unless a run overrides `workers`.
pub const WORKERS: usize = 8;
/// The archiver's longest open batch: the last batch is written within the drain (the default
/// 300 s would race `ci`'s 5-minute drain).
pub const ARCHIVE_MAX_AGE: Duration = Duration::from_secs(2);
/// Reconciliation's settings in the local stack (`RECON_EVERY_SECS`, `RECON_SETTLE_SECS`,
/// `RECON_OVERDUE_SECS`): a pass every second, a due day settled for 2 s so the drain does not
/// wait a minute, and a held day logged as overdue after a minute.
const RECON_EVERY: Duration = Duration::from_secs(1);
const RECON_SETTLE: Duration = Duration::from_secs(2);
const RECON_OVERDUE: Duration = Duration::from_secs(60);
/// A GL or reconciliation started again after an abort retries its start while the aborted
/// connection's backend still holds the session's advisory lock (`GlError::Busy`,
/// `ReconError::Busy`).
pub const GL_BUSY_RETRY: Duration = Duration::from_millis(200);
pub const GL_BUSY_LIMIT: Duration = Duration::from_secs(30);

/// A free TCP port on the host, for a container port that must stay the same across restarts
/// (Kafka advertises it; Connect is restarted on it).
fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .map(|a| a.port())
        .expect("a free port")
}

struct Urls {
    intake: String,
    operator: String,
}

/// The service task and how to stop it.
struct Service {
    product: PathBuf,
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<(), String>>,
}

pub struct Local {
    net: String,
    admin_db_url: String,
    repair_db_url: String,
    gl_db_url: String,
    brokers: String,
    connect_url: String,
    minio_endpoint: String,
    mongo: MongoUris,
    first_day: Date,
    workers: usize,
    /// The service's pool connections: the run's `api_db_connections`.
    api_db_connections: usize,
    /// The products the service may be restarted with (the poisoned one), removed on drop.
    products: PathBuf,
    urls: RwLock<Urls>,
    service: Mutex<Service>,
    consumers: std::sync::Mutex<BTreeMap<&'static str, Running>>,
    pg: ContainerAsync<Postgres>,
    kafka: ContainerAsync<GenericImage>,
    connect: ContainerAsync<GenericImage>,
    _minio: ContainerAsync<GenericImage>,
    _mongo: ContainerAsync<Mongo>,
}

impl Drop for Local {
    fn drop(&mut self) {
        if let Ok(s) = self.service.try_lock() {
            s.task.abort();
        }
        let consumers = self.consumers.get_mut().unwrap_or_else(|p| p.into_inner());
        for r in consumers.values() {
            r.task.abort();
        }
        let _ = std::fs::remove_dir_all(&self.products);
    }
}

/// How a consumer is told to stop, as its entry point takes it. Held while it runs: dropping a
/// `watch` or `oneshot` sender stops the consumer too.
#[allow(dead_code)]
enum Stop {
    Watch(watch::Sender<bool>),
    Flag(Arc<AtomicBool>),
    Signal(oneshot::Sender<()>),
}

/// A consumer task: its stop, and why it ended once it has.
struct Running {
    _stop: Stop,
    task: JoinHandle<()>,
    ended: Arc<std::sync::Mutex<Option<String>>>,
}

/// What the consumers need from the stack.
#[derive(Clone)]
struct Settings {
    brokers: String,
    repair_db_url: String,
    gl_db_url: String,
    mongo: MongoUris,
    minio_endpoint: String,
    first_day: Date,
}

/// A bucket of the local MinIO.
fn objects(endpoint: &str, bucket: &str) -> Arc<dyn ObjectStore> {
    Arc::new(
        AmazonS3Builder::new()
            .with_endpoint(endpoint)
            .with_bucket_name(bucket)
            .with_access_key_id(MINIO_USER)
            .with_secret_access_key(MINIO_PASSWORD)
            .with_region("us-east-1")
            .with_allow_http(true)
            .build()
            .expect("an S3 client"),
    )
}

/// Creates `events` with the registration's `topic.creation.default.*` settings and waits until
/// every partition has a leader, as `deploy/stack/init/topics.sh` does on the deployed stack.
/// Left to the connector, the topic is created by its first write: an idempotent producer whose
/// first batch to a partition fails while the new partition's leader settles
/// (`NOT_LEADER_OR_FOLLOWER`) and a later batch is written retries `OUT_OF_ORDER_SEQUENCE_NUMBER`
/// for ever (KAFKA-14359; the connector sets retries and delivery.timeout.ms to their maximum).
/// That batch's events never arrive, the task's offsets stop and the slot falls behind.
async fn create_events(brokers: &str, env: &[(&str, &str)]) -> Result<(), String> {
    let registration: serde_json::Value =
        serde_json::from_str(CONNECTOR).map_err(|e| e.to_string())?;
    let config = registration["config"]
        .as_object()
        .ok_or("the registration has no config")?;
    let resolve = |v: &str| -> String {
        v.strip_prefix("${env:")
            .and_then(|v| v.strip_suffix('}'))
            .and_then(|name| env.iter().find(|(k, _)| *k == name))
            .map_or_else(|| v.to_string(), |(_, v)| (*v).to_string())
    };
    let mut partitions = None;
    let mut replication = None;
    let mut settings = Vec::new();
    for (k, v) in config {
        let Some(setting) = k.strip_prefix("topic.creation.default.") else {
            continue;
        };
        let v = resolve(v.as_str().ok_or_else(|| format!("{k} is not a string"))?);
        match setting {
            "partitions" => partitions = Some(v.parse::<i32>().map_err(|e| format!("{k}: {e}"))?),
            "replication.factor" => {
                replication = Some(v.parse::<i32>().map_err(|e| format!("{k}: {e}"))?)
            }
            _ => settings.push((setting.to_string(), v)),
        }
    }
    let partitions = partitions.ok_or("no topic.creation.default.partitions")?;
    let replication = replication.ok_or("no topic.creation.default.replication.factor")?;
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .map_err(|e| format!("Kafka's admin client: {e}"))?;
    let mut topic = NewTopic::new(TOPIC, partitions, TopicReplication::Fixed(replication));
    for (k, v) in &settings {
        topic = topic.set(k, v);
    }
    let created = admin
        .create_topics(
            [&topic],
            &AdminOptions::new().request_timeout(Some(Duration::from_secs(30))),
        )
        .await
        .map_err(|e| format!("create {TOPIC}: {e}"))?;
    for r in created {
        match r {
            Ok(_) | Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
            Err((t, e)) => return Err(format!("create {t}: {e}")),
        }
    }
    // every partition led
    let b = brokers.to_string();
    let start = Instant::now();
    loop {
        let b = b.clone();
        let led = tokio::task::spawn_blocking(move || -> Result<bool, String> {
            let c: BaseConsumer = ClientConfig::new()
                .set("bootstrap.servers", &b)
                .create()
                .map_err(|e| e.to_string())?;
            Ok(c.fetch_metadata(Some(TOPIC), Duration::from_secs(5))
                .map(|m| {
                    m.topics().iter().any(|t| {
                        t.name() == TOPIC
                            && t.error().is_none()
                            && t.partitions().len() == partitions as usize
                            && t.partitions().iter().all(|p| {
                                p.error().is_none()
                                    && p.leader() >= 0
                                    && p.isr().len() == p.replicas().len()
                            })
                    })
                })
                .unwrap_or(false))
        })
        .await
        .map_err(|e| e.to_string())??;
        if led {
            return Ok(());
        }
        if start.elapsed() > Duration::from_secs(60) {
            return Err(format!("{TOPIC}'s partitions have no leader within 60 s"));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Waits until `events` exists and has partitions; [`Local::start`] creates it before the
/// connector runs, and a consumer subscribed before then would find it only at its next metadata
/// refresh.
async fn topic(brokers: &str) -> Result<(), String> {
    loop {
        let b = brokers.to_string();
        let found = tokio::task::spawn_blocking(move || -> Result<bool, String> {
            let c: BaseConsumer = ClientConfig::new()
                .set("bootstrap.servers", &b)
                .create()
                .map_err(|e| e.to_string())?;
            Ok(c.fetch_metadata(None, Duration::from_secs(5))
                .map(|m| {
                    m.topics()
                        .iter()
                        .any(|t| t.name() == TOPIC && !t.partitions().is_empty())
                })
                .unwrap_or(false))
        })
        .await
        .map_err(|e| e.to_string())??;
        if found {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn product() -> Result<transaction_rules::AccountType, String> {
    let path = product_path();
    ledger::product::load(&path)
        .map(|p| p.product().clone())
        .map_err(|e| format!("{}: {e}", path.display()))
}

/// `readstore::consumer::run`, as `hptp-readstore` runs it.
async fn run_readstore(s: Settings, stop: watch::Receiver<bool>) -> Result<(), String> {
    topic(&s.brokers).await?;
    let client = mongodb::Client::with_uri_str(&s.mongo.uri)
        .await
        .map_err(|e| format!("MongoDB: {e}"))?;
    let store = readstore::store::ReadStore::new(client, &s.mongo.database)
        .await
        .map_err(|e| e.to_string())?;
    let mut handler = readstore::handler::Handler::new(store, &s.repair_db_url, product()?)
        .await
        .map_err(|e| e.to_string())?;
    let config = readstore::config::Config {
        brokers: s.brokers,
        topic: TOPIC.into(),
        group_id: "readstore".into(),
        mongodb_uri: s.mongo.uri,
        mongodb_database: s.mongo.database,
        ledger_repair_url: s.repair_db_url,
        product_path: product_path().display().to_string(),
        metrics_addr: None,
        batch: readstore::config::DEFAULT_BATCH,
    };
    readstore::consumer::run(&mut handler, &config, stop)
        .await
        .map_err(|e| e.to_string())
}

/// `gl::consumer::run`, as `hptp-gl` runs it, with `GL_FIRST_DAY` the profile's first day. A
/// start refused with `GlError::Busy` is retried: an aborted GL's lock is released only when its
/// connection's backend exits.
async fn run_gl(s: Settings, stop: Arc<AtomicBool>) -> Result<(), String> {
    topic(&s.brokers).await?;
    let config = gl::config::Config {
        database_url: s.gl_db_url,
        ledger_repair_url: s.repair_db_url,
        product_path: product_path(),
        brokers: s.brokers,
        group: "gl".into(),
        rules_path: gl_rules_path(),
        bucket: GL_BUCKET.into(),
        batch: 500,
        first_day: Some(s.first_day),
        metrics_addr: None,
    };
    let product = product()?;
    let connect = |url: String| async move {
        ledger::db::connect(&url)
            .await
            .map_err(|e| format!("PostgreSQL: {e}"))
    };
    let mut io = gl::state::Io {
        gl: connect(config.database_url.clone()).await?,
        ledger: gl::state::LedgerClient {
            client: connect(config.ledger_repair_url.clone()).await?,
            product: product.clone(),
        },
        objects: objects(&s.minio_endpoint, GL_BUCKET),
    };
    let started = Instant::now();
    loop {
        match gl::consumer::run(&config, &mut io, &product, jiff::Timestamp::now, &stop).await {
            Err(gl::GlError::Busy) if started.elapsed() < GL_BUSY_LIMIT => {
                tokio::time::sleep(GL_BUSY_RETRY).await;
            }
            r => return r.map_err(|e| e.to_string()),
        }
    }
}

/// `archiver::archive::run`, as `hptp-archiver` runs it, with `max_age` [`ARCHIVE_MAX_AGE`].
async fn run_archiver(s: Settings, stop: oneshot::Receiver<()>) -> Result<(), String> {
    let config = archiver::config::Config {
        brokers: s.brokers,
        group: "archiver".into(),
        bucket: ARCHIVE_BUCKET.into(),
        endpoint: Some(s.minio_endpoint.clone()),
        max_events: 100_000,
        max_age: ARCHIVE_MAX_AGE,
        metrics_addr: None,
    };
    let consumer = archiver::connect::consumer(&config).map_err(|e| e.to_string())?;
    let store = objects(&s.minio_endpoint, ARCHIVE_BUCKET);
    archiver::archive::run(&config, &consumer, store.as_ref(), async {
        let _ = stop.await;
    })
    .await
    .map_err(|e| e.to_string())
}

/// `recon::run`, as `hptp-recon` runs it with its audit off (`archive: None`): the ledger read
/// as `ledger_repair`, the GL's own rules, and the read store read as contract 5's reader. A
/// start refused with `ReconError::Busy` is retried, as [`run_gl`] does: an aborted recon's lock
/// is released only when its connection's backend exits.
async fn run_recon(s: Settings, stop: watch::Receiver<bool>) -> Result<(), String> {
    let config = || -> Result<recon::config::RunConfig, String> {
        let rules_path = gl_rules_path();
        Ok(recon::config::RunConfig {
            ledger_url: s.repair_db_url.clone(),
            products: recon::ledger::Products::new([product()?]),
            gl_rules: gl::rules::Rules::load(&rules_path)
                .map_err(|e| format!("{}: {e}", rules_path.display()))?,
            first_day: s.first_day,
            recon: objects(&s.minio_endpoint, RECON_BUCKET),
            gl: objects(&s.minio_endpoint, GL_BUCKET),
            mongodb_uri: s.mongo.reader_uri.clone(),
            mongodb_database: s.mongo.database.clone(),
            every: RECON_EVERY,
            settle: RECON_SETTLE,
            chunk: 10_000,
            overdue: RECON_OVERDUE,
            archive: None,
            audit_after: jiff::SignedDuration::from_mins(60),
            metrics_addr: None,
            clock: Arc::new(recon::pass::Monotonic::new()),
        })
    };
    let started = Instant::now();
    loop {
        match recon::run(config()?, stop.clone()).await {
            Err(recon::error::ReconError::Busy) if started.elapsed() < GL_BUSY_LIMIT => {
                tokio::time::sleep(GL_BUSY_RETRY).await;
            }
            r => return r.map_err(|e| e.to_string()),
        }
    }
}

/// Starts consumer `name` as a task.
fn spawn_consumer(name: &'static str, s: Settings) -> Result<Running, String> {
    let (stop, run): (Stop, BoxFuture<'static, Result<(), String>>) = match name {
        "readstore" => {
            let (tx, rx) = watch::channel(false);
            (Stop::Watch(tx), run_readstore(s, rx).boxed())
        }
        "gl" => {
            let flag = Arc::new(AtomicBool::new(false));
            (Stop::Flag(flag.clone()), run_gl(s, flag).boxed())
        }
        "archiver" => {
            let (tx, rx) = oneshot::channel();
            (Stop::Signal(tx), run_archiver(s, rx).boxed())
        }
        "recon" => {
            let (tx, rx) = watch::channel(false);
            (Stop::Watch(tx), run_recon(s, rx).boxed())
        }
        other => return Err(format!("no consumer {other}")),
    };
    let ended = Arc::new(std::sync::Mutex::new(None));
    let record = ended.clone();
    let task = tokio::spawn(async move {
        let why = match run.await {
            Ok(()) => "it ended".to_string(),
            Err(e) => e,
        };
        tracing::error!("the consumer {name} stopped: {why}");
        *record.lock().unwrap_or_else(|p| p.into_inner()) = Some(why);
    });
    Ok(Running {
        _stop: stop,
        task,
        ended,
    })
}

/// Kafka in KRaft mode: a listener for the host on `port` and one for the Docker network.
async fn kafka(
    net: &str,
    name: &str,
    port: u16,
) -> testcontainers::core::error::Result<ContainerAsync<GenericImage>> {
    GenericImage::new("apache/kafka-native", "3.8.0")
        .with_wait_for(WaitFor::message_on_stdout("Kafka Server started"))
        .with_env_var("KAFKA_NODE_ID", "1")
        .with_env_var("KAFKA_PROCESS_ROLES", "broker,controller")
        .with_env_var(
            "KAFKA_LISTENERS",
            "HOST://0.0.0.0:9092,DOCKER://0.0.0.0:9093,CONTROLLER://0.0.0.0:9094",
        )
        .with_env_var(
            "KAFKA_ADVERTISED_LISTENERS",
            format!("HOST://127.0.0.1:{port},DOCKER://{name}:9093"),
        )
        .with_env_var(
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
            "HOST:PLAINTEXT,DOCKER:PLAINTEXT,CONTROLLER:PLAINTEXT",
        )
        .with_env_var("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
        .with_env_var("KAFKA_INTER_BROKER_LISTENER_NAME", "DOCKER")
        .with_env_var("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9094")
        .with_env_var("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
        .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
        .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
        .with_env_var("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
        // a stopped consumer's committed offsets outlive the events (spec, broker settings)
        .with_env_var("KAFKA_OFFSETS_RETENTION_MINUTES", "43200")
        // `events` is created before the connector runs (`create_events`), never by a
        // subscription (spec, broker settings)
        .with_env_var("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
        .with_mapped_port(port, 9092.tcp())
        .with_network(net)
        .with_container_name(name)
        .start()
        .await
}

async fn postgres(net: &str, name: &str) -> ContainerAsync<Postgres> {
    Postgres::default()
        .with_name("ghcr.io/pgmq/pg17-pgmq")
        .with_tag("v1.13.2")
        .with_cmd(["postgres", "-c", "wal_level=logical", "-c", "fsync=off"])
        .with_network(net)
        .with_container_name(name)
        .start()
        .await
        .expect("PostgreSQL starts")
}

async fn minio() -> (ContainerAsync<GenericImage>, String) {
    let container = GenericImage::new("cgr.dev/chainguard/minio", "latest")
        .with_exposed_port(9000.tcp())
        .with_wait_for(WaitFor::message_on_stderr("API:"))
        .with_env_var("MINIO_ROOT_USER", MINIO_USER)
        .with_env_var("MINIO_ROOT_PASSWORD", MINIO_PASSWORD)
        .with_cmd(["server", "/tmp/data", "--address", ":9000"])
        .start()
        .await
        .expect("MinIO starts");
    let make: Vec<String> = [ARCHIVE_BUCKET, GL_BUCKET, RECON_BUCKET]
        .iter()
        .map(|b| format!("mc mb local/{b}"))
        .collect();
    let mut r = container
        .exec(ExecCommand::new([
            "sh".to_string(),
            "-c".to_string(),
            format!(
                "export HOME=/tmp; mc alias set local http://127.0.0.1:9000 {MINIO_USER} {MINIO_PASSWORD} && {}",
                make.join(" && ")
            ),
        ]))
        .await
        .expect("mc runs");
    let out = String::from_utf8_lossy(&r.stderr_to_vec().await.unwrap_or_default()).into_owned();
    assert_eq!(r.exit_code().await.ok().flatten(), Some(0), "mc mb: {out}");
    let port = container
        .get_host_port_ipv4(9000)
        .await
        .expect("MinIO's port");
    (container, format!("http://127.0.0.1:{port}"))
}

/// MongoDB with `--auth` and contract 5's reader: a role that may only `find` in `accounts`
/// and `postings`, and a user with only that role, which reconciliation and V6 read as. The
/// administrator is created through the localhost exception, inside the container; the read
/// store writes as it.
async fn mongo() -> (ContainerAsync<Mongo>, MongoUris) {
    let container = Mongo::default()
        .with_tag("7.0")
        .with_cmd(["--auth"])
        .start()
        .await
        .expect("MongoDB starts");
    let mut r = container
        .exec(ExecCommand::new([
            "mongosh".to_string(),
            "--quiet".to_string(),
            "--eval".to_string(),
            format!(
                "db.getSiblingDB('admin').createUser({{user: '{MONGO_ADMIN}', pwd: \
                 '{MONGO_ADMIN_PASSWORD}', roles: ['root']}})"
            ),
        ]))
        .await
        .expect("mongosh runs");
    let out = String::from_utf8_lossy(&r.stderr_to_vec().await.unwrap_or_default()).into_owned();
    assert_eq!(
        r.exit_code().await.ok().flatten(),
        Some(0),
        "the administrator: {out}"
    );
    let port = container
        .get_host_port_ipv4(27017)
        .await
        .expect("MongoDB's port");
    let uri = format!(
        "mongodb://{MONGO_ADMIN}:{MONGO_ADMIN_PASSWORD}@127.0.0.1:{port}/?authSource=admin"
    );
    let client = mongodb::Client::with_uri_str(&uri)
        .await
        .expect("a MongoDB client");
    let db = client.database(READSTORE_DB);
    let find = |c: &str| mongodb::bson::doc! { "resource": { "db": READSTORE_DB, "collection": c }, "actions": ["find"] };
    db.run_command(mongodb::bson::doc! {
        "createRole": "contract5_reader",
        "privileges": [find("accounts"), find("postings")],
        "roles": [],
    })
    .await
    .expect("the reader role");
    db.run_command(mongodb::bson::doc! {
        "createUser": MONGO_READER,
        "pwd": MONGO_READER_PASSWORD,
        "roles": ["contract5_reader"],
    })
    .await
    .expect("the reader user");
    let reader_uri = format!(
        "mongodb://{MONGO_READER}:{MONGO_READER_PASSWORD}@127.0.0.1:{port}/?authSource={READSTORE_DB}"
    );
    (
        container,
        MongoUris {
            uri,
            reader_uri,
            database: READSTORE_DB.into(),
        },
    )
}

/// Starts the service on two new ports, with `api_db_connections` pool connections (the run's
/// `api_db_connections`): its task, its stop signal and its URLs.
async fn spawn_service(
    db_url: &str,
    product: &Path,
    workers: usize,
    api_db_connections: usize,
) -> (Service, Urls) {
    let command = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a command port");
    let operator = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("an operator port");
    let urls = Urls {
        intake: format!("http://{}", command.local_addr().expect("bound")),
        operator: format!("http://{}", operator.local_addr().expect("bound")),
    };
    let config = service::config::Config {
        database_url: db_url.into(),
        product_path: product.into(),
        command_addr: command.local_addr().expect("bound"),
        operator_addr: operator.local_addr().expect("bound"),
        operator_token: OPERATOR_TOKEN.into(),
        clock: Clock::Simulated,
        sweep_interval: Duration::from_secs(1),
        lease: service::config::Lease::default(),
        metrics_addr: None,
        api_db_connections,
        prepared_statements: false,
        deadline: Duration::from_secs(5),
        query_addr: None,
        query_database_url: None,
        // the run's `workers` are the batch workers
        batch: service::config::BatchConfig {
            workers,
            ..service::config::BatchConfig::default()
        },
        // a spool directory of this service's own: another local stack on this host (a
        // parallel test) must not remove its spools at start-up
        upload: service::config::UploadConfig {
            spool_dir: std::env::temp_dir()
                .join(format!("hptp-batch-spool-local-{}", uuid::Uuid::now_v7())),
            ..service::config::UploadConfig::default()
        },
    };
    let (stop, stopped) = oneshot::channel::<()>();
    let task = tokio::spawn(service::app::serve(config, command, operator, async {
        let _ = stopped.await;
    }));
    (
        Service {
            product: product.into(),
            stop: Some(stop),
            task,
        },
        urls,
    )
}

impl Local {
    /// Every container started, the ledger migrated with its repair role and the GL's database,
    /// the connector registered and running, and the service started (`CLOCK=simulated`,
    /// `SWEEP_INTERVAL_SECS=1`). The clock is not set and no transit exists: the driver does
    /// both, on a fresh stack.
    pub async fn start(profile: &Profile) -> Local {
        Local::start_with_workers(profile, WORKERS).await
    }

    /// As [`Local::start`], the service running `workers` batch workers (the control API's
    /// `workers` override).
    pub async fn start_with_workers(profile: &Profile, workers: usize) -> Local {
        let net = format!("harness-{}", Uuid::now_v7());
        let pg_name = format!("{net}-pg");

        let start_kafka = async {
            // the host port is chosen before Kafka starts, so another process can take it in
            // between: try again with another port and name
            let mut attempt = 0;
            loop {
                attempt += 1;
                let (name, port) = (format!("{net}-kafka{attempt}"), free_port());
                match kafka(&net, &name, port).await {
                    Ok(k) => break (k, name, port),
                    Err(e) if attempt < 3 => eprintln!("Kafka did not start ({e}); trying again"),
                    Err(e) => panic!("Kafka did not start: {e}"),
                }
            }
        };
        let (pg, (kafka, kafka_name, kafka_port), (minio, minio_endpoint), (mongo, mongo_uris)) =
            tokio::join!(postgres(&net, &pg_name), start_kafka, minio(), mongo());

        let pg_port = pg
            .get_host_port_ipv4(5432)
            .await
            .expect("PostgreSQL's port");
        let admin_db_url = format!("postgres://postgres:postgres@127.0.0.1:{pg_port}/postgres");
        let mut client = crate::db::connect(&admin_db_url)
            .await
            .expect("the admin connection");
        intake::db::migrate(&mut client)
            .await
            .expect("the ledger's schema");
        client
            .batch_execute(
                "CREATE ROLE ledger_repair LOGIN PASSWORD 'repair';
                 GRANT SELECT ON account, ledger_entry TO ledger_repair;",
            )
            .await
            .expect("the repair role");
        // alone: CREATE DATABASE cannot run in the implicit transaction of a batch
        client
            .batch_execute("CREATE DATABASE gl")
            .await
            .expect("the GL's database");
        let repair_db_url = format!("postgres://ledger_repair:repair@127.0.0.1:{pg_port}/postgres");
        let gl_db_url = format!("postgres://postgres:postgres@127.0.0.1:{pg_port}/gl");

        // Connect on a fixed host port, so a restart keeps its address
        let connect_port = free_port();
        let mut connect = GenericImage::new("quay.io/debezium/connect", "3.7.1.Final")
            .with_wait_for(WaitFor::message_on_stdout("Kafka Connect started"))
            .with_env_var("BOOTSTRAP_SERVERS", format!("{kafka_name}:9093"))
            .with_env_var("GROUP_ID", "ledger-outbox")
            .with_env_var("CONFIG_STORAGE_TOPIC", "connect_configs")
            .with_env_var("OFFSET_STORAGE_TOPIC", "connect_offsets")
            .with_env_var("STATUS_STORAGE_TOPIC", "connect_statuses")
            .with_env_var("CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR", "1")
            .with_env_var("CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR", "1")
            .with_env_var("CONNECT_STATUS_STORAGE_REPLICATION_FACTOR", "1")
            .with_env_var("CONNECT_CONFIG_PROVIDERS", "env")
            .with_env_var(
                "CONNECT_CONFIG_PROVIDERS_ENV_CLASS",
                "org.apache.kafka.common.config.provider.EnvVarConfigProvider",
            );
        let env = [
            ("LEDGER_DB_HOST", pg_name.as_str()),
            ("LEDGER_DB_PORT", "5432"),
            ("LEDGER_DB_USER", "postgres"),
            ("LEDGER_DB_PASSWORD", "postgres"),
            ("LEDGER_DB_NAME", "postgres"),
            ("LEDGER_EVENTS_PARTITIONS", PARTITIONS),
            ("LEDGER_EVENTS_REPLICATION", "1"),
            ("LEDGER_EVENTS_MIN_ISR", "1"),
        ];
        for (k, v) in env {
            connect = connect.with_env_var(k, v);
        }
        // `events` led before the connector's first write (KAFKA-14359; see `create_events`)
        let brokers = format!("127.0.0.1:{kafka_port}");
        create_events(&brokers, &env)
            .await
            .expect("the events topic");
        let connect = connect
            .with_mapped_port(connect_port, 8083.tcp())
            .with_network(&net)
            .with_container_name(format!("{net}-connect"))
            .with_startup_timeout(Duration::from_secs(180))
            .start()
            .await
            .expect("Kafka Connect starts");
        let connect_url = format!("http://127.0.0.1:{connect_port}");

        let product = product_path();
        let api_db_connections = profile.api_db_connections as usize;
        let (service, urls) =
            spawn_service(&admin_db_url, &product, workers, api_db_connections).await;
        let products = std::env::temp_dir().join(format!("{net}-products"));
        let local = Local {
            net,
            admin_db_url,
            repair_db_url,
            gl_db_url,
            brokers,
            connect_url,
            minio_endpoint,
            mongo: mongo_uris,
            first_day: profile.first_day,
            workers,
            api_db_connections,
            products,
            urls: RwLock::new(urls),
            service: Mutex::new(service),
            consumers: std::sync::Mutex::new(BTreeMap::new()),
            pg,
            kafka,
            connect,
            _minio: minio,
            _mongo: mongo,
        };
        local.register().await;
        for name in CONSUMERS {
            let r = spawn_consumer(name, local.settings()).expect("a consumer");
            local.running().insert(name, r);
        }
        local
    }

    fn settings(&self) -> Settings {
        Settings {
            brokers: self.brokers.clone(),
            repair_db_url: self.repair_db_url.clone(),
            gl_db_url: self.gl_db_url.clone(),
            mongo: self.mongo.clone(),
            minio_endpoint: self.minio_endpoint.clone(),
            first_day: self.first_day,
        }
    }

    fn running(&self) -> std::sync::MutexGuard<'_, BTreeMap<&'static str, Running>> {
        self.consumers.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Aborts consumer `name`'s task (close to a kill: the read store's consumer commits the
    /// offsets it stored when dropped) and starts it again.
    async fn restart_consumer_task(&self, name: &str) -> Result<(), String> {
        let name = CONSUMERS
            .into_iter()
            .find(|n| *n == name)
            .ok_or_else(|| format!("no consumer {name}"))?;
        let old = self.running().remove(name);
        if let Some(r) = old {
            r.task.abort();
            let _ = r.task.await;
        }
        let r = spawn_consumer(name, self.settings())?;
        self.running().insert(name, r);
        Ok(())
    }

    /// The Docker network the containers share.
    pub fn network(&self) -> &str {
        &self.net
    }

    /// Kafka Connect's REST API.
    pub fn connect_url(&self) -> &str {
        &self.connect_url
    }

    /// The PostgreSQL and Kafka containers, for tests that inspect them.
    pub fn containers(&self) -> (&ContainerAsync<Postgres>, &ContainerAsync<GenericImage>) {
        (&self.pg, &self.kafka)
    }

    /// Posts `deploy/debezium/ledger-outbox.json` as it is, then waits until it runs.
    async fn register(&self) {
        let url = format!("{}/connectors", self.connect_url);
        let r = reqwest::Client::new()
            .post(&url)
            .header("content-type", "application/json")
            .body(CONNECTOR)
            .send()
            .await
            .expect("Connect's REST API");
        assert!(
            r.status().is_success(),
            "{}",
            r.text().await.unwrap_or_default()
        );
        self.wait_running().await.expect("the connector runs");
    }

    /// Waits until the connector and its task report RUNNING and the slot is active.
    async fn wait_running(&self) -> Result<(), String> {
        let url = format!("{}/connectors/ledger-outbox/status", self.connect_url);
        let client = crate::db::connect(&self.admin_db_url)
            .await
            .map_err(|e| e.to_string())?;
        for _ in 0..900 {
            let running = match reqwest::get(&url).await {
                Ok(r) => r.json::<serde_json::Value>().await.is_ok_and(|s| {
                    s["connector"]["state"] == "RUNNING" && s["tasks"][0]["state"] == "RUNNING"
                }),
                Err(_) => false,
            };
            if running
                && client
                    .query_opt(
                        "SELECT 1 FROM pg_replication_slots WHERE slot_name = 'ledger_outbox' AND active",
                        &[],
                    )
                    .await
                    .map_err(|e| e.to_string())?
                    .is_some()
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        Err("the connector did not run within 180 s".into())
    }

    async fn restart_service(&self, product: Option<&Path>, graceful: bool) -> Result<(), String> {
        let mut s = self.service.lock().await;
        if graceful {
            if let Some(stop) = s.stop.take() {
                let _ = stop.send(());
            }
        } else {
            s.task.abort();
        }
        match (&mut s.task).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::warn!("the service ended: {e}"),
            Err(e) if e.is_cancelled() => {}
            Err(e) => tracing::warn!("the service task: {e}"),
        }
        let product = product.map_or_else(|| s.product.clone(), Path::to_path_buf);
        let (service, urls) = spawn_service(
            &self.admin_db_url,
            &product,
            self.workers,
            self.api_db_connections,
        )
        .await;
        *s = service;
        *self.urls.write().expect("the URLs") = urls;
        Ok(())
    }

    async fn restart_connect_container(&self) -> Result<(), String> {
        self.connect
            .stop_with_timeout(Some(0))
            .await
            .map_err(|e| format!("stop Connect: {e}"))?;
        self.connect
            .start()
            .await
            .map_err(|e| format!("start Connect: {e}"))?;
        self.wait_running().await
    }

    async fn produce(&self, key: &[u8], value: &[u8]) -> Result<(), String> {
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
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
}

impl Stack for Local {
    fn kind(&self) -> StackKind {
        StackKind::Local
    }

    fn intake_url(&self) -> String {
        self.urls.read().expect("the URLs").intake.clone()
    }

    fn operator_url(&self) -> String {
        self.urls.read().expect("the URLs").operator.clone()
    }

    fn operator_token(&self) -> String {
        OPERATOR_TOKEN.into()
    }

    fn admin_db_url(&self) -> String {
        self.admin_db_url.clone()
    }

    fn repair_db_url(&self) -> String {
        self.repair_db_url.clone()
    }

    fn gl_db_url(&self) -> String {
        self.gl_db_url.clone()
    }

    fn brokers(&self) -> String {
        self.brokers.clone()
    }

    fn objects(&self, bucket: &str) -> Arc<dyn ObjectStore> {
        objects(&self.minio_endpoint, bucket)
    }

    fn mongo(&self) -> MongoUris {
        self.mongo.clone()
    }

    fn products_dir(&self) -> PathBuf {
        self.products.clone()
    }

    fn consumer_failures(&self) -> BoxFuture<'_, Vec<String>> {
        let stopped: Vec<String> = self
            .running()
            .iter()
            .filter_map(|(name, r)| {
                let ended = r.ended.lock().unwrap_or_else(|p| p.into_inner());
                ended.as_ref().map(|why| format!("{name}: {why}"))
            })
            .collect();
        Box::pin(async move { stopped })
    }

    fn faults(&self) -> &dyn Faults {
        self
    }
}

impl Faults for Local {
    fn restart_ledger<'a>(
        &'a self,
        product: Option<&'a Path>,
        graceful: bool,
    ) -> BoxFuture<'a, Result<(), String>> {
        self.restart_service(product, graceful).boxed()
    }

    fn restart_connect(&self) -> BoxFuture<'_, Result<(), String>> {
        self.restart_connect_container().boxed()
    }

    fn restart_consumer<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<(), String>> {
        self.restart_consumer_task(name).boxed()
    }

    fn produce_raw<'a>(
        &'a self,
        key: &'a [u8],
        value: &'a [u8],
    ) -> BoxFuture<'a, Result<(), String>> {
        self.produce(key, value).boxed()
    }
}
