#![allow(dead_code)]
//! PostgreSQL, Kafka and Debezium's Kafka Connect in containers on one Docker network, with the
//! ledger migrated, `events` created with the registration's topic settings, and the connector
//! from `deploy/debezium/ledger-outbox.json` registered.

use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer, StreamConsumer};
use rdkafka::message::{Headers, Message};
use rdkafka::types::RDKafkaErrorCode;
use std::time::Duration;
use testcontainers::core::{ContainerPort, IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use testcontainers_modules::postgres::Postgres;
use tokio_postgres::Client;
use uuid::Uuid;

pub const TRANSIT: i32 = 1;
pub const TIME_ZONE: &str = "America/Toronto";
pub const PARTITIONS: i32 = 3;
const CONNECT_PORT: ContainerPort = ContainerPort::Tcp(8083);

pub struct Cluster {
    /// A connection to the ledger's database, from the host.
    pub client: Client,
    pub db_url: String,
    /// The ledger's database as the role consumers repair with (contract 3): it may only
    /// select from `account` and `ledger_entry`.
    pub repair_url: String,
    /// Kafka's bootstrap servers, from the host.
    pub brokers: String,
    pub pg: ContainerAsync<Postgres>,
    pub kafka: ContainerAsync<GenericImage>,
    pub connect: ContainerAsync<GenericImage>,
}

/// A free TCP port on the host: Kafka must advertise the port the host reaches it on, so it is
/// chosen before the container starts.
fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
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
        .with_mapped_port(port, 9092.tcp())
        .with_network(net)
        .with_container_name(name)
        .start()
        .await
}

/// The containers, the ledger migrated (with `ledger::testing::capture_outbox`, so tests can
/// compare what Kafka received with what the ledger wrote) and transit 1, and the connector
/// registered and running.
pub async fn start() -> Cluster {
    let net = format!("cdc-{}", Uuid::now_v7());
    let pg_name = format!("{net}-pg");

    let pg = Postgres::default()
        .with_tag("17-alpine")
        .with_cmd(["postgres", "-c", "wal_level=logical", "-c", "fsync=off"])
        .with_network(&net)
        .with_container_name(&pg_name)
        .start()
        .await
        .unwrap();
    let pg_port = pg.get_host_port_ipv4(5432).await.unwrap();
    let db_url = format!("postgres://postgres:postgres@127.0.0.1:{pg_port}/postgres");
    let mut client = ledger::db::connect(&db_url).await.unwrap();
    ledger::db::migrate(&mut client).await.unwrap();
    ledger::testing::capture_outbox(&client).await.unwrap();
    client
        .batch_execute(
            "CREATE ROLE ledger_repair LOGIN PASSWORD 'repair';
             GRANT SELECT ON account, ledger_entry TO ledger_repair;",
        )
        .await
        .unwrap();
    let repair_url = format!("postgres://ledger_repair:repair@127.0.0.1:{pg_port}/postgres");
    ledger::open::create_transit(&client, TRANSIT, TIME_ZONE)
        .await
        .unwrap();

    // The host port is chosen before Kafka starts, so another process can take it in between:
    // try again with another port and name.
    let mut attempt = 0;
    let (kafka, kafka_name, kafka_port) = loop {
        attempt += 1;
        let (name, port) = (format!("{net}-kafka{attempt}"), free_port());
        match kafka(&net, &name, port).await {
            Ok(k) => break (k, name, port),
            Err(e) if attempt < 3 => eprintln!("Kafka did not start ({e}); trying again"),
            Err(e) => panic!("Kafka did not start: {e}"),
        }
    };

    let mut connect = GenericImage::new("quay.io/debezium/connect", "3.7.1.Final")
        .with_exposed_port(CONNECT_PORT)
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
        ("LEDGER_EVENTS_PARTITIONS", "3"),
        ("LEDGER_EVENTS_REPLICATION", "1"),
        ("LEDGER_EVENTS_MIN_ISR", "1"),
    ];
    for (k, v) in env {
        connect = connect.with_env_var(k, v);
    }
    let connect = connect
        .with_network(&net)
        .with_container_name(format!("{net}-connect"))
        .with_startup_timeout(Duration::from_secs(180))
        .start()
        .await
        .unwrap();

    let brokers = format!("127.0.0.1:{kafka_port}");
    // `events` led before the connector's first write (KAFKA-14359; see `create_events`)
    create_events(&brokers, &env).await;

    let cluster = Cluster {
        client,
        db_url,
        repair_url,
        brokers,
        pg,
        kafka,
        connect,
    };
    cluster.register().await;
    cluster
}

/// Creates `events` with the registration's `topic.creation.default.*` settings (its `${env:…}`
/// values resolved from `env`, as the Connect worker resolves them) and waits until every
/// partition has a leader and a full in-sync replica set, as `deploy/stack/init/topics.sh` does on
/// the deployed stack and the harness's local stack does (`create_events` there).
/// Left to the connector, the topic is created by its first write: an idempotent producer whose
/// first batch to a partition fails while the new partition's leader settles
/// (`NOT_LEADER_OR_FOLLOWER`) and a later batch is written retries `OUT_OF_ORDER_SEQUENCE_NUMBER`
/// for ever (KAFKA-14359; the connector sets delivery.timeout.ms to its maximum). That batch's
/// events never arrive, and the slot falls behind.
async fn create_events(brokers: &str, env: &[(&str, &str)]) {
    const TOPIC: &str = "events";
    let registration = cdc::connector();
    let config = registration["config"]
        .as_object()
        .expect("the registration has a config");
    let resolve = |v: &str| -> String {
        v.strip_prefix("${env:")
            .and_then(|v| v.strip_suffix('}'))
            .map(|name| {
                env.iter()
                    .find(|(k, _)| *k == name)
                    .unwrap_or_else(|| panic!("{name} is not set"))
                    .1
                    .to_string()
            })
            .unwrap_or_else(|| v.to_string())
    };
    let mut partitions = None;
    let mut replication = None;
    let mut settings = Vec::new();
    for (k, v) in config {
        let Some(setting) = k.strip_prefix("topic.creation.default.") else {
            continue;
        };
        let v = resolve(v.as_str().expect("a string setting"));
        match setting {
            "partitions" => partitions = Some(v.parse::<i32>().unwrap()),
            "replication.factor" => replication = Some(v.parse::<i32>().unwrap()),
            _ => settings.push((setting.to_string(), v)),
        }
    }
    let partitions = partitions.expect("topic.creation.default.partitions");
    let replication = replication.expect("topic.creation.default.replication.factor");
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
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
        .unwrap();
    for r in created {
        match r {
            Ok(_) | Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
            Err((t, e)) => panic!("create {t}: {e}"),
        }
    }
    let brokers = brokers.to_string();
    eventually("every partition of events is led and its ISR full", || {
        let b = brokers.clone();
        async move {
            tokio::task::spawn_blocking(move || {
                let c: BaseConsumer = ClientConfig::new()
                    .set("bootstrap.servers", &b)
                    .create()
                    .unwrap();
                c.fetch_metadata(Some(TOPIC), Duration::from_secs(5))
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
                    .unwrap_or(false)
            })
            .await
            .unwrap()
        }
    })
    .await;
}

impl Cluster {
    /// Kafka Connect's REST API, from the host.
    pub async fn connect_url(&self) -> String {
        let port = self.connect.get_host_port_ipv4(CONNECT_PORT).await.unwrap();
        format!("http://127.0.0.1:{port}")
    }

    /// Post `deploy/debezium/ledger-outbox.json` as it is, then wait until its task runs and its
    /// replication slot is active.
    pub async fn register(&self) {
        let url = format!("{}/connectors", self.connect_url().await);
        let r = reqwest::Client::new()
            .post(&url)
            .header("content-type", "application/json")
            .body(cdc::CONNECTOR)
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success(), "{}", r.text().await.unwrap());
        self.wait_running().await;
    }

    /// Wait until the connector and its task report RUNNING and the slot is active.
    pub async fn wait_running(&self) {
        let url = format!(
            "{}/connectors/ledger-outbox/status",
            self.connect_url().await
        );
        eventually("the connector runs and holds its slot", || async {
            let Ok(r) = reqwest::get(&url).await else {
                return false;
            };
            let Ok(s) = r.json::<serde_json::Value>().await else {
                return false;
            };
            s["connector"]["state"] == "RUNNING"
                && s["tasks"][0]["state"] == "RUNNING"
                && self
                    .client
                    .query_opt(
                        "SELECT 1 FROM pg_replication_slots WHERE slot_name = 'ledger_outbox' AND active",
                        &[],
                    )
                    .await
                    .unwrap()
                    .is_some()
        })
        .await;
    }
}

/// Poll `check` every 200 ms for up to 120 s.
pub async fn eventually<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    for _ in 0..600 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("not within 120 s: {what}");
}

/// A message as a consumer reads it.
#[derive(Debug, Clone, PartialEq)]
pub struct Received {
    pub key: String,
    /// The value's bytes, as text.
    pub value: String,
    pub partition: i32,
    /// The `id` header Debezium's outbox router adds: the row's `event_id`.
    pub id: Option<String>,
    /// Every header of the record, with its raw bytes (`None` for a null value).
    pub headers: Vec<(String, Option<Vec<u8>>)>,
}

impl Received {
    /// The raw bytes of the header `name`: `None` if it is absent or null.
    pub fn header(&self, name: &str) -> Option<&[u8]> {
        self.headers
            .iter()
            .find(|(k, _)| k == name)
            .and_then(|(_, v)| v.as_deref())
    }

    /// The headers as `stages::EventStamps::from_headers` takes them.
    pub fn header_refs(&self) -> Vec<(&str, Option<&[u8]>)> {
        self.headers
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_deref()))
            .collect()
    }
}

/// Read `topic` from its start until `done` holds for what was read; panics after 120 s.
pub async fn consume_until(
    brokers: &str,
    topic: &str,
    done: impl Fn(&[Received]) -> bool,
) -> Vec<Received> {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", Uuid::now_v7().to_string())
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    consumer.subscribe(&[topic]).unwrap();
    let mut got = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    while !done(&got) {
        let m = match tokio::time::timeout_at(deadline, consumer.recv())
            .await
            .unwrap_or_else(|_| panic!("after 120 s, read {} messages", got.len()))
        {
            Ok(m) => m,
            // `events` is created before the connector runs, but a consumer's first metadata
            // can still miss it
            Err(rdkafka::error::KafkaError::MessageConsumption(
                rdkafka::types::RDKafkaErrorCode::UnknownTopicOrPartition,
            )) => {
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            }
            Err(e) => panic!("{e}"),
        };
        let id = m.headers().and_then(|h| {
            h.iter()
                .find(|h| h.key == "id")
                .and_then(|h| h.value)
                .map(|v| String::from_utf8_lossy(v).into_owned())
        });
        let headers = m
            .headers()
            .map(|h| {
                h.iter()
                    .map(|h| (h.key.to_string(), h.value.map(<[u8]>::to_vec)))
                    .collect()
            })
            .unwrap_or_default();
        got.push(Received {
            headers,
            key: String::from_utf8(m.key().unwrap().to_vec()).unwrap(),
            value: String::from_utf8(m.payload().unwrap().to_vec()).unwrap(),
            partition: m.partition(),
            id,
        });
    }
    got
}

/// What the ledger wrote, from `test.outbox`: (account_id, the payload's bytes), in id order.
pub async fn written(c: &Client) -> Vec<(i64, String)> {
    c.query(
        "SELECT account_id, payload FROM test.outbox ORDER BY id",
        &[],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| (r.get(0), r.get(1)))
    .collect()
}

/// Everyday Savings version 2 with a broken accrual: its day-end fails while the balance is
/// over 900,000.00. Same version and shape, so version 2 loads its accounts: that is the
/// operator's fix.
pub fn broken_v2() -> transaction_rules::AccountTypeRuntime {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../products/everyday_savings.v2.json");
    let mut p: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    for s in p["scheduled_transactions"].as_array_mut().unwrap() {
        if s["transaction_type"] == "accrual" {
            let e = s["amount_expression"].as_str().unwrap().to_string();
            s["amount_expression"] = format!("{e} / (account.balance > 900000 ? 0 : 1)").into();
        }
    }
    let p: transaction_rules::AccountType = serde_json::from_value(p).unwrap();
    transaction_rules::AccountTypeRuntime::new(p).unwrap()
}
