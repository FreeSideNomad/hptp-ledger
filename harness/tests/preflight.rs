//! Preflight (spec, "Preflight") against one KRaft broker in a container: a topic with other
//! settings is reported setting by setting; on one broker the replication checks are not
//! covered, never passed; a missing topic is "not created yet", not a difference.
//!
//! One container for the three parts.

use std::time::Duration;

use harness::preflight::{self, Outcome};
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

async fn kafka() -> (ContainerAsync<GenericImage>, String) {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .map(|a| a.port())
        .expect("a free port");
    let c = GenericImage::new("apache/kafka-native", "3.8.0")
        .with_wait_for(WaitFor::message_on_stdout("Kafka Server started"))
        .with_env_var("KAFKA_NODE_ID", "1")
        .with_env_var("KAFKA_PROCESS_ROLES", "broker,controller")
        .with_env_var(
            "KAFKA_LISTENERS",
            "HOST://0.0.0.0:9092,CONTROLLER://0.0.0.0:9094",
        )
        .with_env_var(
            "KAFKA_ADVERTISED_LISTENERS",
            format!("HOST://127.0.0.1:{port}"),
        )
        .with_env_var(
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
            "HOST:PLAINTEXT,CONTROLLER:PLAINTEXT",
        )
        .with_env_var("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
        .with_env_var("KAFKA_INTER_BROKER_LISTENER_NAME", "HOST")
        .with_env_var("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9094")
        .with_env_var("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
        .with_env_var("KAFKA_OFFSETS_RETENTION_MINUTES", "43200")
        .with_env_var("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
        .with_mapped_port(port, 9092.tcp())
        .start()
        .await
        .expect("Kafka starts");
    (c, format!("127.0.0.1:{port}"))
}

async fn create(brokers: &str, name: &str, configs: &[(&str, &str)]) {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .expect("an admin client");
    let mut t = NewTopic::new(name, 2, TopicReplication::Fixed(1));
    for (k, v) in configs {
        t = t.set(k, v);
    }
    let r = admin
        .create_topics(
            [&t],
            &AdminOptions::new().operation_timeout(Some(Duration::from_secs(10))),
        )
        .await
        .expect("create_topics");
    for x in r {
        x.expect("the topic is created");
    }
}

/// The settings contract 2 gives `events`, but `min.insync.replicas` 2 on one replica.
const GOOD: [(&str, &str); 5] = [
    ("cleanup.policy", "delete"),
    ("retention.ms", "604800000"),
    ("segment.ms", "86400000"),
    ("message.timestamp.type", "LogAppendTime"),
    ("min.insync.replicas", "2"),
];

#[tokio::test]
async fn preflight_against_one_broker() {
    let (_kafka, brokers) = kafka().await;

    // the brokers: the retention settings pass
    let report = preflight::brokers(&brokers).await.expect("the broker part");
    assert!(report.differences().is_empty(), "{report}");
    for setting in [
        "offsets.retention.minutes",
        "unclean.leader.election.enable",
        "auto.create.topics.enable",
    ] {
        let item = report
            .items
            .iter()
            .find(|i| i.setting == setting)
            .unwrap_or_else(|| panic!("{setting} checked: {report}"));
        assert_eq!(item.outcome, Outcome::Passed, "{report}");
    }

    // a missing topic is not created yet, not a difference
    let report = preflight::topic(&brokers, "events")
        .await
        .expect("the topic part");
    assert!(report.differences().is_empty(), "{report}");
    assert!(
        report
            .items
            .iter()
            .all(|i| i.outcome == Outcome::NotCreated),
        "{report}"
    );
    assert!(report.to_string().contains("not created yet"), "{report}");

    // a topic with other settings: each named
    create(
        &brokers,
        "other",
        &[
            ("cleanup.policy", "compact"),
            ("retention.ms", "1000"),
            ("segment.ms", "3600000"),
            ("message.timestamp.type", "CreateTime"),
            ("unclean.leader.election.enable", "true"),
            ("min.insync.replicas", "1"),
        ],
    )
    .await;
    let report = preflight::topic(&brokers, "other")
        .await
        .expect("the topic part");
    let differences = report.differences();
    for setting in [
        "cleanup.policy",
        "retention.ms",
        "segment.ms",
        "message.timestamp.type",
        "unclean.leader.election.enable",
    ] {
        assert!(
            differences.iter().any(|d| d.contains(setting)),
            "{setting} in {differences:?}"
        );
    }
    assert_eq!(differences.len(), 5, "{differences:?}");

    // contract 2's settings on one broker: the replication checks are not covered, not passed
    create(&brokers, "good", &GOOD).await;
    let report = preflight::topic(&brokers, "good")
        .await
        .expect("the topic part");
    assert!(report.differences().is_empty(), "{report}");
    for setting in ["replication factor", "min.insync.replicas"] {
        let item = report
            .items
            .iter()
            .find(|i| i.setting == setting)
            .unwrap_or_else(|| panic!("{setting} checked: {report}"));
        assert!(
            matches!(item.outcome, Outcome::NotCovered(_)),
            "{setting}: {report}"
        );
    }
    // the deployed stack's reading: not covered is a difference there
    let strict = report.differences_strict();
    assert_eq!(strict.len(), 2, "{strict:?}");
    assert!(
        strict.iter().all(|d| d.contains("not covered")),
        "{strict:?}"
    );
    for (setting, _) in &GOOD[..4] {
        let item = report.items.iter().find(|i| i.setting == *setting).unwrap();
        assert_eq!(item.outcome, Outcome::Passed, "{report}");
    }
}
