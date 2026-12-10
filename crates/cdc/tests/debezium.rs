mod support;

use ledger::clock::Clock;
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, ResourceSpecifier};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rust_decimal_macros::dec;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use support::{Cluster, Received, TIME_ZONE, consume_until, written};
use tokio_postgres::Client;
use transaction_rules::AccountTypeRuntime;
use uuid::Uuid;

/// Set the simulated clock to `local` (`YYYY-MM-DDTHH:MM`) in Toronto.
async fn at(c: &Client, local: &str) {
    let instant = format!("{local}:00[{TIME_ZONE}]")
        .parse::<jiff::ZonedDateTime>()
        .unwrap()
        .timestamp();
    ledger::clock::set(c, instant).await.unwrap();
}

fn product() -> Arc<AccountTypeRuntime> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../products/everyday_savings.v2.json");
    Arc::new(ledger::product::load(&path).unwrap())
}

/// Open `n` accounts.
async fn open_accounts(cl: &mut Cluster, rt: &AccountTypeRuntime, n: usize) -> Vec<i64> {
    let mut accounts = Vec::new();
    for _ in 0..n {
        let cmd = OpenAccount {
            txn_id: Uuid::now_v7(),
            transit_id: support::TRANSIT,
        };
        let opened = open::open_account(&mut cl.client, rt, Clock::Simulated, &cmd, Stamps::NONE)
            .await
            .unwrap();
        accounts.push(opened.account_id);
    }
    accounts
}

/// `per_task` deposits from each of four connections at once, spread over `accounts`.
async fn deposit_concurrently(
    db_url: &str,
    rt: &Arc<AccountTypeRuntime>,
    accounts: &[i64],
    per_task: usize,
) {
    let mut tasks = Vec::new();
    for _ in 0..4 {
        let (url, rt, accounts) = (db_url.to_string(), rt.clone(), accounts.to_vec());
        tasks.push(tokio::spawn(async move {
            let mut c = ledger::db::connect(&url).await.unwrap();
            for i in 0..per_task {
                let deposit = Posting {
                    txn_id: Uuid::now_v7(),
                    account_id: accounts[i % accounts.len()],
                    kind: Kind::Deposit,
                    amount: dec!(100),
                    value_date: "2027-01-04".parse().unwrap(),
                    accepted_on: None,
                };
                commands::post(&mut c, &rt, Clock::Simulated, &deposit, Stamps::NONE)
                    .await
                    .unwrap();
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
}

fn parsed(value: &str) -> serde_json::Value {
    serde_json::from_str(value).unwrap()
}

fn version(m: &Received) -> i64 {
    parsed(&m.value)["version"].as_i64().unwrap()
}

/// Kafka holds every event the ledger wrote and nothing else: each value is the stored bytes,
/// keyed by its account, with the event id as header, and each account's events are in
/// version order on one partition. The outbox table is empty.
#[tokio::test]
async fn debezium_publishes_the_ledgers_events_byte_for_byte_each_account_in_version_order() {
    let mut cl = support::start().await;
    let rt = product();
    at(&cl.client, "2027-01-04T10:00").await;
    let accounts = open_accounts(&mut cl, &rt, 3).await;
    deposit_concurrently(&cl.db_url, &rt, &accounts, 15).await;
    at(&cl.client, "2027-01-06T09:00").await;
    for id in &accounts {
        ledger::catch_up::catch_up(&mut cl.client, &rt, Clock::Simulated, *id)
            .await
            .unwrap();
    }
    let stored = written(&cl.client).await;
    let got = consume_until(&cl.brokers, "events", |m| m.len() >= stored.len()).await;
    // give anything else on the topic a moment to show
    tokio::time::sleep(Duration::from_secs(2)).await;
    let all = consume_until(&cl.brokers, "events", |m| m.len() >= stored.len()).await;
    assert_eq!(
        all.len(),
        stored.len(),
        "only the ledger's events, no duplicates without a failure"
    );
    for id in &accounts {
        let published: Vec<&str> = got
            .iter()
            .filter(|m| m.key == id.to_string())
            .map(|m| m.value.as_str())
            .collect();
        let mut expected: Vec<&str> = stored
            .iter()
            .filter(|(a, _)| a == id)
            .map(|(_, p)| p.as_str())
            .collect();
        expected.sort_by_key(|p| parsed(p)["version"].as_i64().unwrap());
        assert_eq!(published, expected, "account {id}");
    }
    let partitions: HashMap<&str, i32> =
        got.iter().map(|m| (m.key.as_str(), m.partition)).collect();
    for m in &got {
        assert_eq!(
            partitions[m.key.as_str()],
            m.partition,
            "one partition per account"
        );
        assert_eq!(m.id.as_deref(), parsed(&m.value)["event_id"].as_str());
    }
    let left: i64 = cl
        .client
        .query_one("SELECT count(*) FROM outbox", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(left, 0);
}

/// A posting handled with stamps reaches Kafka with the headers `hptp-accepted-at` and
/// `hptp-handled-at`; an event no command caused (a sweep's roll) carries them absent or null.
/// This fixes the format Debezium renders for a `timestamptz` column, which `EventStamps` reads.
#[tokio::test]
async fn stamps_reach_kafka_as_headers_and_a_sweeps_roll_carries_none() {
    const A: i64 = 1_800_000_000_123_456;
    const H: i64 = 1_800_000_000_654_321;
    let mut cl = support::start().await;
    let rt = product();
    at(&cl.client, "2027-01-04T10:00").await;
    let id = open_accounts(&mut cl, &rt, 1).await[0];
    let stamps = Stamps {
        accepted_at: Some(jiff::Timestamp::from_microsecond(A).unwrap()),
        handled_at: Some(jiff::Timestamp::from_microsecond(H).unwrap()),
    };
    let deposit = Posting {
        txn_id: Uuid::now_v7(),
        account_id: id,
        kind: Kind::Deposit,
        amount: dec!(100),
        value_date: "2027-01-04".parse().unwrap(),
        accepted_on: None,
    };
    commands::post(&mut cl.client, &rt, Clock::Simulated, &deposit, stamps)
        .await
        .unwrap();
    at(&cl.client, "2027-01-06T09:00").await;
    ledger::catch_up::catch_up(&mut cl.client, &rt, Clock::Simulated, id)
        .await
        .unwrap();
    let stored = written(&cl.client).await.len();
    let got = consume_until(&cl.brokers, "events", |m| m.len() >= stored).await;
    let event_type = |m: &Received| parsed(&m.value)["event_type"].as_str().unwrap().to_string();

    let stamped: Vec<&Received> = got
        .iter()
        .filter(|m| m.header(stages::ACCEPTED_AT_HEADER).is_some())
        .collect();
    assert_eq!(stamped.len(), 1, "only the posting's event is stamped");
    let m = stamped[0];
    assert_eq!(event_type(m), "deposited");
    // Debezium renders a timestamptz as a ZonedTimestamp: an RFC 3339 string in UTC
    // (e.g. 2027-01-04T15:00:00.123456Z), not a number
    for (name, us) in [
        (stages::ACCEPTED_AT_HEADER, A),
        (stages::HANDLED_AT_HEADER, H),
    ] {
        let raw = std::str::from_utf8(m.header(name).unwrap()).unwrap();
        let parsed: jiff::Timestamp = raw
            .trim_matches('"')
            .parse()
            .unwrap_or_else(|e| panic!("{name} = {raw:?} is not RFC 3339: {e}"));
        assert_eq!(parsed.as_microsecond(), us, "{name} = {raw:?}");
    }
    let read = stages::EventStamps::from_headers(&m.header_refs(), 0);
    assert_eq!((read.accepted_us, read.handled_us), (Some(A), Some(H)));

    // the opening and the sweep's rolls carry neither header, or a null one
    let unstamped: Vec<&Received> = got
        .iter()
        .filter(|m| !std::ptr::eq(*m, stamped[0]))
        .collect();
    assert!(
        unstamped.iter().any(|m| event_type(m) == "day_closed"),
        "the sweep rolled days"
    );
    for m in unstamped {
        for name in [stages::ACCEPTED_AT_HEADER, stages::HANDLED_AT_HEADER] {
            assert_eq!(m.header(name), None, "{} {name}", event_type(m));
        }
        let read = stages::EventStamps::from_headers(&m.header_refs(), 0);
        assert_eq!((read.accepted_us, read.handled_us), (None, None));
    }
}

/// The replication slot is a failover slot, and Kafka Connect created the topic with the
/// registration's settings.
#[tokio::test]
async fn the_slot_fails_over_and_the_topic_has_its_settings() {
    let mut cl = support::start().await;
    let r = cl
        .client
        .query_one(
            "SELECT plugin, failover FROM pg_replication_slots WHERE slot_name = 'ledger_outbox'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        (r.get::<_, String>(0), r.get::<_, bool>(1)),
        ("pgoutput".into(), true)
    );

    // the topic is created with the first event
    at(&cl.client, "2027-01-04T10:00").await;
    open_accounts(&mut cl, &product(), 1).await;
    consume_until(&cl.brokers, "events", |m| !m.is_empty()).await;
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &cl.brokers)
        .create()
        .unwrap();
    let metadata = consumer
        .fetch_metadata(Some("events"), Duration::from_secs(10))
        .unwrap();
    assert_eq!(
        metadata.topics()[0].partitions().len() as i32,
        support::PARTITIONS
    );
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &cl.brokers)
        .create()
        .unwrap();
    let configs = admin
        .describe_configs([&ResourceSpecifier::Topic("events")], &AdminOptions::new())
        .await
        .unwrap();
    let config = configs[0].as_ref().unwrap();
    let value = |k: &str| config.get(k).and_then(|e| e.value.clone());
    assert_eq!(value("retention.ms").as_deref(), Some("604800000"));
    assert_eq!(value("segment.ms").as_deref(), Some("86400000"));
    assert_eq!(value("cleanup.policy").as_deref(), Some("delete"));
    assert_eq!(
        value("message.timestamp.type").as_deref(),
        Some("LogAppendTime")
    );
    assert_eq!(value("min.insync.replicas").as_deref(), Some("1"));
}

/// Kafka Connect killed mid-stream (no clean shutdown, so its offsets lag) and started again:
/// every event arrives, duplicates allowed, and per account the first time each version arrives
/// is in version order.
#[tokio::test]
async fn a_killed_connector_loses_nothing_and_keeps_each_accounts_order() {
    let mut cl = support::start().await;
    let rt = product();
    at(&cl.client, "2027-01-04T10:00").await;
    let accounts = open_accounts(&mut cl, &rt, 4).await;
    deposit_concurrently(&cl.db_url, &rt, &accounts, 10).await;
    let before = written(&cl.client).await.len();
    consume_until(&cl.brokers, "events", |m| m.len() >= before).await;

    let writing = {
        let (url, rt, accounts) = (cl.db_url.clone(), rt.clone(), accounts.clone());
        tokio::spawn(async move { deposit_concurrently(&url, &rt, &accounts, 25).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    cl.connect.stop_with_timeout(Some(0)).await.unwrap(); // SIGKILL
    writing.await.unwrap();
    deposit_concurrently(&cl.db_url, &rt, &accounts, 5).await; // while Connect is down
    cl.connect.start().await.unwrap();
    cl.wait_running().await;
    deposit_concurrently(&cl.db_url, &rt, &accounts, 5).await;

    let stored = written(&cl.client).await;
    let wanted: HashSet<String> = stored
        .iter()
        .map(|(_, p)| parsed(p)["event_id"].as_str().unwrap().to_string())
        .collect();
    let got = consume_until(&cl.brokers, "events", |m| {
        let seen: HashSet<&str> = m.iter().filter_map(|r| r.id.as_deref()).collect();
        wanted.iter().all(|w| seen.contains(w.as_str()))
    })
    .await;
    let mut last: HashMap<&str, i64> = HashMap::new();
    for m in &got {
        let v = version(m);
        let seen = last.entry(m.key.as_str()).or_insert(0);
        assert!(
            v <= *seen + 1,
            "account {}: version {v} after {seen}",
            m.key
        );
        *seen = (*seen).max(v);
    }
    eprintln!(
        "{} events written, {} received ({} duplicates)",
        stored.len(),
        got.len(),
        got.len() - stored.len()
    );
}

/// The event chain end to end (contract 1): for each account, the hash of the bytes a consumer
/// received for version n is the `prev_hash` of version n + 1, and version 1 has none.
#[tokio::test]
async fn each_event_links_to_the_bytes_received_for_the_accounts_previous_event() {
    let mut cl = support::start().await;
    let rt = product();
    at(&cl.client, "2027-01-04T10:00").await;
    let accounts = open_accounts(&mut cl, &rt, 3).await;
    deposit_concurrently(&cl.db_url, &rt, &accounts, 12).await;
    at(&cl.client, "2027-01-06T09:00").await;
    for id in &accounts {
        ledger::catch_up::catch_up(&mut cl.client, &rt, Clock::Simulated, *id)
            .await
            .unwrap();
    }
    let stored = written(&cl.client).await;
    let got = consume_until(&cl.brokers, "events", |m| m.len() >= stored.len()).await;
    for id in &accounts {
        let mine: Vec<&Received> = got.iter().filter(|m| m.key == id.to_string()).collect();
        assert_eq!(version(mine[0]), 1);
        assert_eq!(parsed(&mine[0].value)["prev_hash"], serde_json::Value::Null);
        for w in mine.windows(2) {
            assert_eq!(
                parsed(&w[1].value)["prev_hash"],
                serde_json::json!(ledger::events::hash(w[0].value.as_bytes())),
                "account {id} version {}",
                version(w[1])
            );
        }
    }
}
