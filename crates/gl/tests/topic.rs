//! The GL started before `events` exists (Debezium creates it with the first event): it reads
//! the topic once it is created, not at librdkafka's next metadata refresh (5 minutes by
//! default), and a stop while it waits ends it. PostgreSQL and Kafka in containers.
use gl::config::Config;
use gl::consumer;
use gl::state::{Io, LedgerRead, Outcome};
use jiff::Timestamp;
use jiff::civil::Date;
use ledger::LedgerError;
use ledger::repair::AccountSnapshot;
use object_store::memory::InMemory;
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use testcontainers_modules::postgres::Postgres;
use transaction_rules::AccountType;

/// Well under librdkafka's 300 s metadata refresh.
const PROMPTLY: Duration = Duration::from_secs(30);
/// How long the topic is missing: past `topic.metadata.propagation.max.ms` (30 s), after which
/// librdkafka marks a subscribed topic missing.
const MISSING: Duration = Duration::from_secs(40);

/// The ledger is never read: the message the test writes is not an account's.
struct NoLedger;

impl LedgerRead for NoLedger {
    async fn read(&mut self, _: i64, _: Date) -> Result<Option<AccountSnapshot>, LedgerError> {
        panic!("the ledger is not read here")
    }
}

fn product() -> AccountType {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../products/everyday_savings.v2.json");
    ledger::product::load(&path).unwrap().product().clone()
}

/// A rules file mapping every posting type of `product`.
fn rules_file(product: &AccountType) -> PathBuf {
    let rules: Vec<_> = consumer::posting_types(product)
        .iter()
        .map(|t| {
            json!({ "product": product.name, "posting_type": t, "effective_from": "2020-01-01",
                    "debit": "a", "credit": "b" })
        })
        .collect();
    let dir = std::env::temp_dir().join(format!("gl-topic-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("rules.json");
    std::fs::write(&path, json!({ "rules": rules }).to_string()).unwrap();
    path
}

/// Kafka in KRaft mode on a free host port, with `auto.create.topics.enable` false as the
/// deployment has it. The container and its brokers.
async fn kafka() -> (ContainerAsync<GenericImage>, String) {
    // the host port is chosen before Kafka starts (it must advertise it), so another process
    // can take it in between: try again with another
    let mut attempt = 0;
    loop {
        attempt += 1;
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let started = GenericImage::new("apache/kafka-native", "3.8.0")
            .with_wait_for(WaitFor::message_on_stdout("Kafka Server started"))
            .with_env_var("KAFKA_NODE_ID", "1")
            .with_env_var("KAFKA_PROCESS_ROLES", "broker,controller")
            .with_env_var(
                "KAFKA_LISTENERS",
                "PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093",
            )
            .with_env_var(
                "KAFKA_ADVERTISED_LISTENERS",
                format!("PLAINTEXT://127.0.0.1:{port}"),
            )
            .with_env_var(
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
            )
            .with_env_var("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
            .with_env_var("KAFKA_INTER_BROKER_LISTENER_NAME", "PLAINTEXT")
            .with_env_var("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
            .with_env_var("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
            .with_env_var("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
            .with_env_var("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
            .with_mapped_port(port, 9092.tcp())
            .start()
            .await;
        match started {
            Ok(k) => return (k, format!("127.0.0.1:{port}")),
            Err(e) if attempt < 3 => eprintln!("Kafka did not start ({e}); trying again"),
            Err(e) => panic!("Kafka did not start: {e}"),
        }
    }
}

/// Create `events` with three partitions, then write one message whose key is not an account
/// id. When it was written.
async fn create_and_write(brokers: &str) -> Instant {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
    let created = admin
        .create_topics(
            &[NewTopic::new(
                consumer::TOPIC,
                3,
                TopicReplication::Fixed(1),
            )],
            &AdminOptions::new(),
        )
        .await
        .unwrap();
    for r in created {
        r.unwrap_or_else(|(t, e)| panic!("creating {t}: {e}"));
    }
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
    producer
        .send(
            FutureRecord::to(consumer::TOPIC)
                .key("not-an-account")
                .payload("{}"),
            Duration::from_secs(10),
        )
        .await
        .map_err(|(e, _)| e)
        .unwrap();
    Instant::now()
}

#[tokio::test]
async fn the_gl_waits_for_the_topic() {
    let pg = Postgres::default()
        .with_tag("17-alpine")
        .with_cmd(["postgres", "-c", "fsync=off"])
        .start()
        .await
        .unwrap();
    let port = pg.get_host_port_ipv4(5432).await.unwrap();
    let (_kafka, brokers) = kafka().await;
    let product = product();
    let url = |db: &str| format!("postgres://postgres:postgres@127.0.0.1:{port}/{db}");
    let admin = ledger::db::connect(&url("postgres")).await.unwrap();
    let config = |group: &str| Config {
        database_url: url(group),
        ledger_repair_url: String::new(),
        product_path: PathBuf::new(),
        brokers: brokers.clone(),
        group: group.into(),
        rules_path: rules_file(&product),
        bucket: "gl".into(),
        batch: 10,
        first_day: None,
        metrics_addr: None,
    };
    let io = async |group: &str| {
        admin
            .batch_execute(&format!("CREATE DATABASE {group}"))
            .await
            .unwrap();
        Io {
            gl: ledger::db::connect(&url(group)).await.unwrap(),
            ledger: NoLedger,
            objects: Arc::new(InMemory::new()),
        }
    };

    // a stop while it waits for the topic ends it
    let (config_stopped, mut io_stopped) = (config("stopped"), io("stopped").await);
    let stop = AtomicBool::new(false);
    let stopping = async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        stop.store(true, Ordering::Relaxed);
        Instant::now()
    };
    let (started, stopped_at) = tokio::join!(
        consumer::start(&config_stopped, &mut io_stopped, &product, &stop),
        stopping
    );
    assert!(started.unwrap().is_none(), "it started without the topic");
    assert!(
        stopped_at.elapsed() < Duration::from_secs(10),
        "a stop while waiting for the topic ends it"
    );

    // started before the topic exists, it reads the topic's first message promptly
    let (config, mut io) = (config("gl"), io("gl").await);
    let stop = AtomicBool::new(false);
    let read = async {
        let mut gl = consumer::start(&config, &mut io, &product, &stop)
            .await
            .unwrap()
            .expect("not stopped");
        loop {
            let turn = gl.turn(&mut io, Timestamp::now()).await.unwrap();
            if !turn.outcomes.is_empty() {
                return (turn.outcomes, Instant::now());
            }
        }
    };
    let write = async {
        tokio::time::sleep(MISSING).await;
        create_and_write(&brokers).await
    };
    let ((outcomes, read_at), written_at) =
        tokio::time::timeout(MISSING + 2 * PROMPTLY, async { tokio::join!(read, write) })
            .await
            .unwrap_or_else(|_| panic!("the message was not read within {PROMPTLY:?}"));
    assert_eq!(outcomes, vec![Outcome::Malformed]);
    assert!(
        read_at - written_at < PROMPTLY,
        "the message was read {:?} after the topic's creation",
        read_at - written_at
    );
}
