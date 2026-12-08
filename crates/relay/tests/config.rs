use relay::config::Config;
use std::collections::HashMap;
use std::time::Duration;

const URL: &str = "postgres://ledger:s3cret-password@db/ledger";

fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let mut m: HashMap<String, String> =
        [("DATABASE_URL", URL), ("KAFKA_BROKERS", "k1:9092,k2:9092")]
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
    for (k, v) in pairs {
        m.insert(k.to_string(), v.to_string());
    }
    move |k| m.get(k).cloned()
}

#[test]
fn the_required_settings_and_the_defaults() {
    let c = Config::from_env(env(&[])).unwrap();
    assert_eq!(c.database_url, URL);
    assert_eq!(c.kafka_brokers, "k1:9092,k2:9092");
    assert_eq!(c.topic, "events");
    assert_eq!(c.partitions, 12);
    assert_eq!(c.batch, 1_000);
    assert_eq!(c.delivery_timeout, Duration::from_secs(30));
    assert_eq!(c.retention, Duration::from_secs(24 * 3600));
}

#[test]
fn every_setting_can_be_given() {
    let c = Config::from_env(env(&[
        ("KAFKA_TOPIC", "ledger-events"),
        ("KAFKA_PARTITIONS", "48"),
        ("RELAY_BATCH", "2000"),
        ("RELAY_DELIVERY_TIMEOUT_SECS", "5"),
        ("OUTBOX_RETENTION_HOURS", "1"),
    ]))
    .unwrap();
    assert_eq!(c.topic, "ledger-events");
    assert_eq!(c.partitions, 48);
    assert_eq!(c.batch, 2000);
    assert_eq!(c.delivery_timeout, Duration::from_secs(5));
    assert_eq!(c.retention, Duration::from_secs(3600));
}

#[test]
fn a_bad_setting_names_its_variable() {
    let missing = |k: &str| (k == "DATABASE_URL").then(|| URL.to_string());
    assert_eq!(
        Config::from_env(missing).unwrap_err(),
        "KAFKA_BROKERS is required"
    );
    for (k, v) in [
        ("KAFKA_TOPIC", ""),
        ("KAFKA_PARTITIONS", "0"),
        ("RELAY_BATCH", "0"),
        ("RELAY_BATCH", "many"),
        ("RELAY_DELIVERY_TIMEOUT_SECS", "0"),
        ("OUTBOX_RETENTION_HOURS", "-1"),
        ("RELAY_DELIVERY_TIMEOUT_SECS", "18446744073709551615"),
        ("DATABASE_URL", ""),
        ("DATABASE_URL", "not a url"),
        ("DATABASE_URL", "postgres:///ledger"),
        ("KAFKA_BROKERS", ""),
        ("KAFKA_BROKERS", " "),
        ("KAFKA_TOPIC", "a b"),
        ("KAFKA_TOPIC", "."),
        ("KAFKA_TOPIC", ".."),
        ("KAFKA_TOPIC", &"t".repeat(250)),
    ] {
        let err = Config::from_env(env(&[(k, v)])).unwrap_err();
        assert!(err.starts_with(k), "{k}={v}: {err}");
    }
}

#[test]
fn a_topic_may_use_letters_digits_dots_underscores_and_dashes() {
    for topic in ["events", "ledger.events_v2-eu", &"t".repeat(249)] {
        let c = Config::from_env(env(&[("KAFKA_TOPIC", topic)])).unwrap();
        assert_eq!(c.topic, topic);
    }
}

#[test]
fn debug_hides_the_database_url() {
    let shown = format!("{:?}", Config::from_env(env(&[])).unwrap());
    assert!(!shown.contains("s3cret"), "{shown}");
    assert!(shown.contains("k1:9092"), "{shown}");
}

#[test]
fn each_bound_is_accepted_and_one_past_it_is_not() {
    let c = Config::from_env(env(&[
        ("KAFKA_PARTITIONS", "10000"),
        ("RELAY_BATCH", "10000"),
        ("RELAY_DELIVERY_TIMEOUT_SECS", "3600"),
        ("OUTBOX_RETENTION_HOURS", "720"),
    ]))
    .unwrap();
    assert_eq!(
        (c.partitions, c.batch, c.delivery_timeout, c.retention),
        (
            10_000,
            10_000,
            Duration::from_secs(3_600),
            Duration::from_secs(720 * 3_600)
        )
    );
    let zero = Config::from_env(env(&[("OUTBOX_RETENTION_HOURS", "0")])).unwrap();
    assert_eq!(zero.retention, Duration::ZERO);
    for (k, v) in [
        ("KAFKA_PARTITIONS", "10001"),
        ("RELAY_BATCH", "10001"),
        ("RELAY_DELIVERY_TIMEOUT_SECS", "3601"),
        ("OUTBOX_RETENTION_HOURS", "721"),
    ] {
        let err = Config::from_env(env(&[(k, v)])).unwrap_err();
        assert!(err.starts_with(k), "{k}={v}: {err}");
    }
}
