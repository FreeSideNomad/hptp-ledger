//! PostgreSQL 17 (the ledger, migrated, with `test.outbox` and the repair role) and MongoDB 7.0
//! in containers, a `Handler` and its store. Events are written by the ledger itself.
#![allow(dead_code)]
use jiff::Timestamp;
use ledger::clock::{self, Clock};
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use readstore::handler::{Handler, Msg, Outcome};
use readstore::store::ReadStore;
use rust_decimal::Decimal;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::mongo::Mongo;
use testcontainers_modules::postgres::Postgres;
use tokio_postgres::Client;
use transaction_rules::AccountTypeRuntime;
use uuid::Uuid;

pub const TRANSIT: i32 = 1;
pub const TIME_ZONE: &str = "America/Toronto";
pub const SIM: Clock = Clock::Simulated;

pub struct Env {
    /// The ledger, as its owner.
    pub client: Client,
    pub repair_url: String,
    pub mongo_uri: String,
    pub rt: Arc<AccountTypeRuntime>,
    pub store: ReadStore,
    pub handler: Handler,
    _pg: ContainerAsync<Postgres>,
    _mongo: ContainerAsync<Mongo>,
}

pub fn product() -> Arc<AccountTypeRuntime> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../products/everyday_savings.v2.json");
    Arc::new(ledger::product::load(&path).unwrap())
}

pub async fn start() -> Env {
    let (pg, mongo) = tokio::join!(
        Postgres::default().with_tag("17-alpine").start(),
        Mongo::default().with_tag("7.0").start()
    );
    let (pg, mongo) = (pg.unwrap(), mongo.unwrap());
    let port = pg.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    let mut client = ledger::db::connect(&url).await.unwrap();
    ledger::db::migrate(&mut client).await.unwrap();
    ledger::testing::capture_outbox(&client).await.unwrap();
    client
        .batch_execute(
            "CREATE ROLE ledger_repair LOGIN PASSWORD 'repair';
             GRANT SELECT ON account, ledger_entry TO ledger_repair;",
        )
        .await
        .unwrap();
    open::create_transit(&client, TRANSIT, TIME_ZONE)
        .await
        .unwrap();
    let repair_url = format!("postgres://ledger_repair:repair@127.0.0.1:{port}/postgres");
    let mongo_port = mongo.get_host_port_ipv4(27017).await.unwrap();
    let mongo_uri = format!("mongodb://127.0.0.1:{mongo_port}");
    let store = store(&mongo_uri).await;
    let rt = product();
    let handler = Handler::new(store.clone(), &repair_url, rt.product().clone())
        .await
        .unwrap();
    Env {
        client,
        repair_url,
        mongo_uri,
        rt,
        store,
        handler,
        _pg: pg,
        _mongo: mongo,
    }
}

pub async fn store(uri: &str) -> ReadStore {
    let client = mongodb::Client::with_uri_str(uri).await.unwrap();
    ReadStore::new(client, "readstore").await.unwrap()
}

/// The store in `database` of the MongoDB at `uri`: another store on the same server.
pub async fn store_named(uri: &str, database: &str) -> ReadStore {
    let client = mongodb::Client::with_uri_str(uri).await.unwrap();
    ReadStore::new(client, database).await.unwrap()
}

/// `database` of the MongoDB at `uri`, for raw commands.
pub async fn db(uri: &str, database: &str) -> mongodb::Database {
    mongodb::Client::with_uri_str(uri)
        .await
        .unwrap()
        .database(database)
}

/// Statements sent in `update` commands, by collection.
pub type Sent = Arc<Mutex<BTreeMap<String, usize>>>;

/// The store in `database`, on a client that counts the statements of every `update` command
/// it sends to `database`, by collection.
pub async fn counted_store(uri: &str, database: &str) -> (ReadStore, Sent) {
    use mongodb::event::EventHandler;
    use mongodb::event::command::CommandEvent;
    let sent: Sent = Arc::default();
    let mut options = mongodb::options::ClientOptions::parse(uri).await.unwrap();
    let (counter, name) = (sent.clone(), database.to_string());
    options.command_event_handler = Some(EventHandler::callback(move |e: CommandEvent| {
        if let CommandEvent::Started(s) = e
            && s.command_name == "update"
            && s.db == name
        {
            let collection = s.command.get_str("update").unwrap().to_string();
            let n = s.command.get_array("updates").map_or(0, |u| u.len());
            *counter.lock().unwrap().entry(collection).or_default() += n;
        }
    }));
    let client = mongodb::Client::with_options(options).unwrap();
    (ReadStore::new(client, database).await.unwrap(), sent)
}

/// Another handler, on `store`, repairing from the same ledger.
pub async fn handler_for(env: &Env, store: ReadStore) -> Handler {
    Handler::new(store, &env.repair_url, env.rt.product().clone())
        .await
        .unwrap()
}

/// A message of `key` and `value`, seen at `t0`, at `offset` of partition 0.
pub fn msg(key: &str, value: &[u8], offset: usize) -> Msg {
    Msg {
        key: key.to_string(),
        value: value.to_vec(),
        seen: t0(),
        partition: 0,
        offset: offset as i64,
        stamps: stages::EventStamps::default(),
        received_us: 0,
    }
}

/// Set the simulated clock to `local` (`YYYY-MM-DDTHH:MM`) in Toronto.
pub async fn at(c: &Client, local: &str) {
    let instant = format!("{local}:00[{TIME_ZONE}]")
        .parse::<jiff::ZonedDateTime>()
        .unwrap()
        .timestamp();
    clock::set(c, instant).await.unwrap();
}

pub async fn open_account(env: &mut Env) -> i64 {
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: TRANSIT,
    };
    open::open_account(&mut env.client, &env.rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id
}

pub async fn post(env: &mut Env, account_id: i64, kind: Kind, amount: Decimal, value_date: &str) {
    let cmd = Posting {
        txn_id: Uuid::now_v7(),
        account_id,
        kind,
        amount,
        value_date: value_date.parse().unwrap(),
        accepted_on: None,
    };
    commands::post(&mut env.client, &env.rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap();
}

pub async fn sweep(env: &mut Env, account_id: i64) {
    ledger::catch_up::catch_up(&mut env.client, &env.rt, SIM, account_id)
        .await
        .unwrap();
}

/// The account's events from `test.outbox`, in version order.
pub async fn outbox(c: &Client, account: i64) -> Vec<Vec<u8>> {
    c.query(
        "SELECT payload FROM test.outbox WHERE account_id = $1
         ORDER BY (payload::jsonb->>'version')::bigint",
        &[&account],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| r.get::<_, String>(0).into_bytes())
    .collect()
}

/// The account's version in the ledger.
pub async fn ledger_version(c: &Client, account: i64) -> i64 {
    c.query_one("SELECT version FROM account WHERE id = $1", &[&account])
        .await
        .unwrap()
        .get(0)
}

/// An ordinary instant for `seen` and `now`.
pub fn t0() -> Timestamp {
    "2027-01-04T15:00:00Z".parse().unwrap()
}

/// Hand `events` of `account` to `handler`, each at `t0`, returning the outcomes.
pub async fn hand(handler: &mut Handler, account: i64, events: &[Vec<u8>]) -> Vec<Outcome> {
    let mut out = Vec::new();
    for e in events {
        out.push(
            handler
                .handle(&account.to_string(), e, t0(), t0())
                .await
                .unwrap(),
        );
    }
    out
}

/// A copy of `event` with `field` set to `value`.
pub fn with(event: &[u8], field: &str, value: serde_json::Value) -> Vec<u8> {
    let mut v: serde_json::Value = serde_json::from_slice(event).unwrap();
    v[field] = value;
    v.to_string().into_bytes()
}

/// Kafka in KRaft mode on a free host port, with `auto.create.topics.enable` false as the
/// deployment has it: a topic exists only once created. The container and its brokers.
pub async fn kafka() -> (ContainerAsync<testcontainers::GenericImage>, String) {
    use testcontainers::core::{IntoContainerPort, WaitFor};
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
        let started = testcontainers::GenericImage::new("apache/kafka-native", "3.8.0")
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

/// Create `topic` with three partitions; panics if it exists already.
pub async fn create_topic(brokers: &str, topic: &str) {
    use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
    use rdkafka::client::DefaultClientContext;
    let admin: AdminClient<DefaultClientContext> = rdkafka::ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
    let created = admin
        .create_topics(
            &[NewTopic::new(topic, 3, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .unwrap();
    for r in created {
        r.unwrap_or_else(|(t, e)| panic!("creating {t}: {e}"));
    }
}

/// Write one message to `topic`.
pub async fn produce(brokers: &str, topic: &str, key: &str, value: &[u8]) {
    use rdkafka::producer::{FutureProducer, FutureRecord};
    let producer: FutureProducer = rdkafka::ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
    producer
        .send(
            FutureRecord::to(topic).key(key).payload(value),
            std::time::Duration::from_secs(10),
        )
        .await
        .map_err(|(e, _)| e)
        .unwrap();
}

/// Install a validator that every ordinary posting breaks: stored amounts are decimal128, so
/// each upsert into `postings` fails with write error 121. The collection must exist.
pub async fn fail_postings(db: &mongodb::Database) {
    db.run_command(mongodb::bson::doc! {
        "collMod": "postings",
        "validator": { "amount": { "$type": "string" } },
        "validationAction": "error",
    })
    .await
    .unwrap();
}

/// Remove the validator `fail_postings` installed.
pub async fn allow_postings(db: &mongodb::Database) {
    db.run_command(mongodb::bson::doc! { "collMod": "postings", "validator": {} })
        .await
        .unwrap();
}

/// Write `msgs` (key, value) to `topic` in order, with one producer: each to `partition`, or
/// to the partition of its key when `None`.
pub async fn produce_all(
    brokers: &str,
    topic: &str,
    partition: Option<i32>,
    msgs: &[(String, Vec<u8>)],
) {
    use rdkafka::producer::{FutureProducer, FutureRecord};
    let producer: FutureProducer = rdkafka::ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
    for (key, value) in msgs {
        let mut record = FutureRecord::to(topic).key(key).payload(value);
        if let Some(p) = partition {
            record = record.partition(p);
        }
        producer
            .send(record, std::time::Duration::from_secs(10))
            .await
            .map_err(|(e, _)| e)
            .unwrap();
    }
}

/// The offsets `group` has committed for partitions `0..partitions` of `topic`: `None` where
/// it has committed none.
pub fn committed(brokers: &str, group: &str, topic: &str, partitions: i32) -> Vec<Option<i64>> {
    use rdkafka::consumer::{BaseConsumer, Consumer};
    use rdkafka::{Offset, TopicPartitionList};
    let c: BaseConsumer = rdkafka::ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut asked = TopicPartitionList::new();
    for p in 0..partitions {
        asked.add_partition(topic, p);
    }
    let got = c
        .committed_offsets(asked, std::time::Duration::from_secs(10))
        .unwrap();
    (0..partitions)
        .map(|p| match got.find_partition(topic, p).unwrap().offset() {
            Offset::Offset(o) => Some(o),
            _ => None,
        })
        .collect()
}

/// The end (high watermark) of partitions `0..partitions` of `topic`.
pub fn ends(brokers: &str, topic: &str, partitions: i32) -> Vec<i64> {
    use rdkafka::consumer::{BaseConsumer, Consumer};
    let c: BaseConsumer = rdkafka::ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
    (0..partitions)
        .map(|p| {
            c.fetch_watermarks(topic, p, std::time::Duration::from_secs(10))
                .unwrap()
                .1
        })
        .collect()
}

/// Everyday Savings version 2 with a broken accrual: its day-end fails while the balance is
/// over 900,000.00. Same version and shape, so `product()` is the operator's fix.
pub fn broken_v2() -> AccountTypeRuntime {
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
    AccountTypeRuntime::new(p).unwrap()
}
