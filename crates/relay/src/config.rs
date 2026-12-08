//! The relay's settings, read from the environment and checked at start.
use std::fmt;
use std::time::Duration;

#[derive(Clone, PartialEq)]
pub struct Config {
    /// The ledger's database (`DATABASE_URL`).
    pub database_url: String,
    /// `KAFKA_BROKERS`: the bootstrap servers, comma-separated.
    pub kafka_brokers: String,
    /// `KAFKA_TOPIC`, default `events`.
    pub topic: String,
    /// `KAFKA_PARTITIONS`, default 12: used only when the relay creates the topic.
    pub partitions: i32,
    /// `RELAY_BATCH`, default 1,000: outbox rows read, published and marked at a time.
    pub batch: i64,
    /// `RELAY_DELIVERY_TIMEOUT_SECS`, default 30: how long a batch may wait for Kafka.
    pub delivery_timeout: Duration,
    /// `OUTBOX_RETENTION_HOURS`, default 24: how long a sent row stays in the outbox.
    pub retention: Duration,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("database_url", &"<hidden>")
            .field("kafka_brokers", &self.kafka_brokers)
            .field("topic", &self.topic)
            .field("partitions", &self.partitions)
            .field("batch", &self.batch)
            .field("delivery_timeout", &self.delivery_timeout)
            .field("retention", &self.retention)
            .finish()
    }
}

/// The variables the relay reads.
pub const VARIABLES: [&str; 7] = [
    "DATABASE_URL",
    "KAFKA_BROKERS",
    "KAFKA_TOPIC",
    "KAFKA_PARTITIONS",
    "RELAY_BATCH",
    "RELAY_DELIVERY_TIMEOUT_SECS",
    "OUTBOX_RETENTION_HOURS",
];

/// Kafka's rule for a topic name.
fn valid_topic(t: &str) -> bool {
    (1..=249).contains(&t.len())
        && t != "."
        && t != ".."
        && t.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

/// The largest values accepted. A batch is held in librdkafka's queue at once (its default
/// limit is 100,000 messages); a longer wait or retention is a mistake, not a setting.
pub const MAX_PARTITIONS: u64 = 10_000;
pub const MAX_BATCH: u64 = 10_000;
pub const MAX_DELIVERY_TIMEOUT_SECS: u64 = 3_600;
pub const MAX_RETENTION_HOURS: u64 = 720;

impl Config {
    /// Read the settings with `var` (`std::env::var(..).ok()` in the binary).
    pub fn from_env(var: impl Fn(&str) -> Option<String>) -> Result<Config, String> {
        let required = |k: &str| var(k).ok_or_else(|| format!("{k} is required"));
        // a whole number from `min` to `max`, `default` if unset
        let number = |k: &str, default: u64, min: u64, max: u64| -> Result<u64, String> {
            match var(k) {
                None => Ok(default),
                Some(v) => match v.parse::<u64>() {
                    Ok(n) if (min..=max).contains(&n) => Ok(n),
                    _ => Err(format!(
                        "{k} must be a whole number from {min} to {max}, not {v:?}"
                    )),
                },
            }
        };
        let topic = var("KAFKA_TOPIC").unwrap_or_else(|| "events".into());
        if !valid_topic(&topic) {
            return Err(format!(
                "KAFKA_TOPIC must be 1 to 249 letters, digits, '.', '_' or '-', and not '.' or \
                 '..', not {topic:?}"
            ));
        }
        let database_url = required("DATABASE_URL")?;
        let parsed: tokio_postgres::Config = database_url
            .parse()
            .map_err(|e| format!("DATABASE_URL is not a connection string: {e}"))?;
        if database_url.trim().is_empty() || parsed.get_hosts().is_empty() {
            return Err("DATABASE_URL must name a host".into());
        }
        let kafka_brokers = required("KAFKA_BROKERS")?;
        if kafka_brokers.trim().is_empty() {
            return Err("KAFKA_BROKERS must not be empty".into());
        }
        let hours = number("OUTBOX_RETENTION_HOURS", 24, 0, MAX_RETENTION_HOURS)?;
        Ok(Config {
            database_url,
            kafka_brokers,
            topic,
            // the bounds keep both within their types
            partitions: number("KAFKA_PARTITIONS", 12, 1, MAX_PARTITIONS)? as i32,
            batch: number("RELAY_BATCH", 1_000, 1, MAX_BATCH)? as i64,
            delivery_timeout: Duration::from_secs(number(
                "RELAY_DELIVERY_TIMEOUT_SECS",
                30,
                1,
                MAX_DELIVERY_TIMEOUT_SECS,
            )?),
            retention: Duration::from_secs(hours * 3600),
        })
    }
}
