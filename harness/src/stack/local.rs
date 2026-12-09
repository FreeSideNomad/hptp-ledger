//! The local stack (spec, "The two stacks"): PostgreSQL with pgmq, one KRaft broker, Kafka
//! Connect with `deploy/debezium/ledger-outbox.json`, MinIO and MongoDB in containers on one
//! Docker network, and the ledger service as a task in this process.
//!
//! Built from a copy of `crates/cdc/tests/support/mod.rs` (a test module, not a library; making
//! `cdc`'s tests use this one is a later cleanup).

use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use futures::FutureExt;
use futures::future::BoxFuture;
use ledger::clock::Clock;
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use testcontainers::core::{ExecCommand, IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use testcontainers_modules::mongo::Mongo;
use testcontainers_modules::postgres::Postgres;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, oneshot};
use tokio::task::JoinHandle;
use uuid::Uuid;

use super::{ARCHIVE_BUCKET, Faults, GL_BUCKET, MongoUris, READSTORE_DB, RECON_BUCKET, Stack};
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
/// The ledger service's intake workers.
const WORKERS: usize = 4;

/// The product the service runs unless a fault says otherwise: Everyday Savings version 2.
pub fn product_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../products/everyday_savings.v2.json")
}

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
    urls: RwLock<Urls>,
    service: Mutex<Service>,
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
    }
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

/// MongoDB with contract 5's reader: a role that may only `find` in `accounts` and `postings`,
/// and a user with only that role. The container runs without `--auth`, as the `cdc` tests'
/// does, so the role is recorded but not enforced locally.
async fn mongo() -> (ContainerAsync<Mongo>, MongoUris) {
    let container = Mongo::default()
        .with_tag("7.0")
        .start()
        .await
        .expect("MongoDB starts");
    let port = container
        .get_host_port_ipv4(27017)
        .await
        .expect("MongoDB's port");
    let uri = format!("mongodb://127.0.0.1:{port}");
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

/// Starts the service on two new ports: its task, its stop signal and its URLs.
async fn spawn_service(db_url: &str, product: &Path) -> (Service, Urls) {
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
        workers: WORKERS,
        clock: Clock::Simulated,
        sweep_interval: Duration::from_secs(1),
        metrics_addr: None,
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
    pub async fn start(_profile: &Profile) -> Local {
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
        let mut client = ledger::db::connect(&admin_db_url)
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
        for (k, v) in [
            ("LEDGER_DB_HOST", pg_name.as_str()),
            ("LEDGER_DB_PORT", "5432"),
            ("LEDGER_DB_USER", "postgres"),
            ("LEDGER_DB_PASSWORD", "postgres"),
            ("LEDGER_DB_NAME", "postgres"),
            ("LEDGER_EVENTS_PARTITIONS", PARTITIONS),
            ("LEDGER_EVENTS_REPLICATION", "1"),
            ("LEDGER_EVENTS_MIN_ISR", "1"),
        ] {
            connect = connect.with_env_var(k, v);
        }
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
        let (service, urls) = spawn_service(&admin_db_url, &product).await;
        let local = Local {
            net,
            admin_db_url,
            repair_db_url,
            gl_db_url,
            brokers: format!("127.0.0.1:{kafka_port}"),
            connect_url,
            minio_endpoint,
            mongo: mongo_uris,
            urls: RwLock::new(urls),
            service: Mutex::new(service),
            pg,
            kafka,
            connect,
            _minio: minio,
            _mongo: mongo,
        };
        local.register().await;
        local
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
        let client = ledger::db::connect(&self.admin_db_url)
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
        let (service, urls) = spawn_service(&self.admin_db_url, &product).await;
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
        Arc::new(
            AmazonS3Builder::new()
                .with_endpoint(&self.minio_endpoint)
                .with_bucket_name(bucket)
                .with_access_key_id(MINIO_USER)
                .with_secret_access_key(MINIO_PASSWORD)
                .with_region("us-east-1")
                .with_allow_http(true)
                .build()
                .expect("an S3 client"),
        )
    }

    fn mongo(&self) -> MongoUris {
        self.mongo.clone()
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
        // the consumers run in this stack from Task 6
        async move { Err(format!("no consumer {name} runs in this stack yet")) }.boxed()
    }

    fn produce_raw<'a>(
        &'a self,
        key: &'a [u8],
        value: &'a [u8],
    ) -> BoxFuture<'a, Result<(), String>> {
        self.produce(key, value).boxed()
    }
}
