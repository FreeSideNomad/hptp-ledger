mod support;

use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, ResourceSpecifier};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use relay::kafka::{self, Publisher};
use relay::outbox::Row;
use std::time::{Duration, Instant};
use support::consume_until;

const WAIT: Duration = Duration::from_secs(30);

fn row(id: i64, account_id: i64, version: i64) -> Row {
    Row {
        id,
        account_id,
        payload: format!(r#"{{"version": {version}, "account_id": {account_id}}}"#),
    }
}

#[tokio::test]
async fn the_topic_is_created_once_with_its_partitions_retention_and_broker_time() {
    let k = support::start_kafka().await;
    assert!(
        kafka::ensure_topic(&k.brokers, "events", 3, WAIT)
            .await
            .unwrap()
    );
    assert!(
        !kafka::ensure_topic(&k.brokers, "events", 3, WAIT)
            .await
            .unwrap()
    );

    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &k.brokers)
        .create()
        .unwrap();
    let metadata = consumer
        .fetch_metadata(Some("events"), Duration::from_secs(10))
        .unwrap();
    assert_eq!(metadata.topics()[0].partitions().len(), 3);

    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &k.brokers)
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
    assert_eq!(
        value("message.timestamp.type").as_deref(),
        Some("LogAppendTime")
    );
}

/// A deployment may create the topic itself and let the relay write to it but not create
/// topics; the relay then must not ask to create it. Looking must not create it either (the
/// brokers create a topic a client asks about, by default).
#[tokio::test]
async fn the_relay_looks_for_the_topic_before_creating_it_and_looking_creates_nothing() {
    let k = support::start_kafka().await;
    assert!(
        !kafka::topic_exists(&k.brokers, "events", WAIT)
            .await
            .unwrap()
    );
    assert!(
        !kafka::topic_exists(&k.brokers, "events", WAIT)
            .await
            .unwrap()
    );
    assert!(
        kafka::ensure_topic(&k.brokers, "events", 3, WAIT)
            .await
            .unwrap()
    );
    assert!(
        kafka::topic_exists(&k.brokers, "events", WAIT)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn a_batch_arrives_keyed_by_account_each_account_in_order() {
    let k = support::start_kafka().await;
    kafka::ensure_topic(&k.brokers, "events", 3, WAIT)
        .await
        .unwrap();
    let p = Publisher::new(&k.brokers, "events", WAIT).unwrap();
    let batch: Vec<Row> = (1..=12).map(|i| row(i, 100 + i % 4, (i + 3) / 4)).collect();
    p.publish(&batch).await.unwrap();

    let got = consume_until(&k.brokers, "events", |m| m.len() == 12).await;
    for account in 100..104 {
        let key = account.to_string();
        let mine: Vec<&support::Received> = got.iter().filter(|m| m.key == key).collect();
        let expected: Vec<String> = batch
            .iter()
            .filter(|r| r.account_id == account)
            .map(|r| r.payload.clone())
            .collect();
        assert_eq!(
            mine.iter().map(|m| m.payload.clone()).collect::<Vec<_>>(),
            expected
        );
        // one account, one partition
        assert!(mine.iter().all(|m| m.partition == mine[0].partition));
    }
    p.discard();
}

#[tokio::test]
async fn an_unreachable_broker_fails_the_topic_check_within_its_timeout() {
    let started = Instant::now();
    let err = kafka::ensure_topic("127.0.0.1:1", "events", 3, Duration::from_secs(2))
        .await
        .unwrap_err();
    assert!(err.starts_with("looking for topic events"), "{err}");
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn an_unreachable_broker_fails_the_batch_within_its_timeout() {
    let p = Publisher::new("127.0.0.1:1", "events", Duration::from_secs(2)).unwrap();
    let started = Instant::now();
    let err = p.publish(&[row(1, 7, 1)]).await.unwrap_err();
    assert!(err.contains("not acknowledged within 2s"), "{err}");
    assert!(started.elapsed() < Duration::from_secs(5));
    p.discard();
}

/// No test can make Kafka lose a message, so the settings that keep a lost message from
/// becoming a gap are checked here.
#[test]
fn the_producer_is_idempotent_gapless_and_never_gives_up_on_a_message() {
    let config = Publisher::config("k1:9092");
    for (key, value) in [
        ("enable.idempotence", "true"),
        ("enable.gapless.guarantee", "true"),
        ("acks", "all"),
        ("message.timeout.ms", "0"),
    ] {
        assert_eq!(config.get(key), Some(value), "{key}");
    }
}
