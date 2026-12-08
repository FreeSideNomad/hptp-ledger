//! Kafka: the topic, and the producer that publishes outbox rows.
use crate::outbox::Row;
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::types::RDKafkaRespErr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Kafka deletes a segment once its newest event is 7 days old (the index, item 8)...
pub const RETENTION_MS: &str = "604800000";
/// ...and starts a new segment every day, so an event is gone 7 to 8 days after it arrived
/// (the brokers' default segment is 7 days: up to 14).
pub const SEGMENT_MS: &str = "86400000";

fn admin(brokers: &str) -> Result<AdminClient<DefaultClientContext>, String> {
    ClientConfig::new()
        .set("bootstrap.servers", brokers)
        // asking about a missing topic must not create it (librdkafka's default for this
        // client, a producer, is to let the brokers create it)
        .set("allow.auto.create.topics", "false")
        .create()
        .map_err(|e| format!("kafka admin client: {e}"))
}

/// Whether the brokers know `topic`, from its metadata. Asking creates nothing. An error if the
/// brokers do not answer within `timeout` or refuse to describe the topic.
pub async fn topic_exists(brokers: &str, topic: &str, timeout: Duration) -> Result<bool, String> {
    let admin = admin(brokers)?;
    let name = topic.to_string();
    // a blocking call: librdkafka waits for the answer
    tokio::task::spawn_blocking(move || {
        let metadata = admin
            .inner()
            .fetch_metadata(Some(&name), timeout)
            .map_err(|e| format!("looking for topic {name}: {e}"))?;
        match metadata.topics().first().and_then(|t| t.error()) {
            None => Ok(true),
            Some(RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART) => Ok(false),
            Some(e) => Err(format!(
                "looking for topic {name}: {}",
                RDKafkaErrorCode::from(e)
            )),
        }
    })
    .await
    .map_err(|e| format!("looking for topic {topic}: {e}"))?
}

/// Create `topic` if its metadata shows it missing: `partitions` partitions, the brokers'
/// default replication, 7 days' retention in daily segments, and each event stamped with the
/// time the broker wrote it (`LogAppendTime`, which the archiver files events by). An existing
/// topic is left as it is, and the relay does not ask to create it, so a relay allowed to write
/// to the topic but not to create topics works. `true` if created; an error if the brokers do
/// not answer within `timeout`.
pub async fn ensure_topic(
    brokers: &str,
    topic: &str,
    partitions: i32,
    timeout: Duration,
) -> Result<bool, String> {
    if topic_exists(brokers, topic, timeout).await? {
        return Ok(false);
    }
    let admin = admin(brokers)?;
    let new = NewTopic::new(topic, partitions, TopicReplication::Fixed(-1))
        .set("retention.ms", RETENTION_MS)
        .set("segment.ms", SEGMENT_MS)
        .set("cleanup.policy", "delete")
        .set("message.timestamp.type", "LogAppendTime");
    let options = AdminOptions::new().request_timeout(Some(timeout));
    let results = admin
        .create_topics([&new], &options)
        .await
        .map_err(|e| format!("creating topic {topic}: {e}"))?;
    match results.into_iter().next() {
        Some(Ok(_)) => Ok(true),
        Some(Err((_, RDKafkaErrorCode::TopicAlreadyExists))) => Ok(false),
        Some(Err((_, code))) => Err(format!("creating topic {topic}: {code}")),
        None => Err(format!("creating topic {topic}: no result")),
    }
}

/// Producers this process has made: the relay makes one per tenure and one after each failed
/// batch. Logged, and read by a test.
static PRODUCERS_MADE: AtomicU64 = AtomicU64::new(0);

pub fn producers_made() -> u64 {
    PRODUCERS_MADE.load(Ordering::Relaxed)
}

/// An idempotent producer for one topic.
///
/// - `enable.idempotence`: the brokers write each partition's messages once, in the order sent,
///   and refuse a message whose predecessor is missing, so what lands from one producer is a
///   gapless prefix of what it sent.
/// - `message.timeout.ms=0`: librdkafka never gives up on a message (a timeout would let the
///   producer go on past it); the relay bounds the wait instead (`timeout`) and discards the
///   producer.
/// - `enable.gapless.guarantee`: an error that could leave a gap stops the producer instead.
pub struct Publisher {
    producer: FutureProducer,
    topic: String,
    timeout: Duration,
}

impl Publisher {
    /// The producer's settings. The first four are what keeps an account's events gapless; a
    /// test checks them, since no test can make Kafka lose a message.
    pub fn config(brokers: &str) -> ClientConfig {
        let mut config = ClientConfig::new();
        config
            .set("enable.idempotence", "true")
            .set("enable.gapless.guarantee", "true")
            .set("acks", "all")
            .set("message.timeout.ms", "0")
            .set("bootstrap.servers", brokers)
            .set("client.id", "hptp-relay")
            .set("linger.ms", "5");
        config
    }

    pub fn new(brokers: &str, topic: &str, timeout: Duration) -> Result<Publisher, String> {
        let producer = Publisher::config(brokers)
            .create()
            .map_err(|e| format!("kafka producer: {e}"))?;
        PRODUCERS_MADE.fetch_add(1, Ordering::Relaxed);
        Ok(Publisher {
            producer,
            topic: topic.into(),
            timeout,
        })
    }

    /// How long [`Publisher::publish`] waits for Kafka's acknowledgements.
    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    /// Publish every row, keyed by its account id, and wait until Kafka has acknowledged each
    /// one, for at most the timeout. On an error, some rows may have landed: the caller marks
    /// nothing, discards this producer and publishes the rows again with a new one.
    pub async fn publish(&self, rows: &[Row]) -> Result<(), String> {
        let mut deliveries = Vec::with_capacity(rows.len());
        for row in rows {
            let key = row.account_id.to_string();
            let record = FutureRecord::to(&self.topic)
                .key(&key)
                .payload(&row.payload);
            match self.producer.send_result(record) {
                Ok(delivery) => deliveries.push(delivery),
                Err((e, _)) => return Err(format!("outbox row {}: {e}", row.id)),
            }
        }
        let deadline = tokio::time::Instant::now() + self.timeout;
        for (delivery, row) in deliveries.into_iter().zip(rows) {
            match tokio::time::timeout_at(deadline, delivery).await {
                Ok(Ok(Ok(_))) => {}
                Ok(Ok(Err((e, _)))) => return Err(format!("outbox row {}: {e}", row.id)),
                Ok(Err(_)) => return Err(format!("outbox row {}: producer gone", row.id)),
                Err(_) => {
                    return Err(format!(
                        "outbox row {}: not acknowledged within {:?}",
                        row.id, self.timeout
                    ));
                }
            }
        }
        Ok(())
    }

    /// Drop the producer on a blocking thread: librdkafka's teardown purges what is queued and
    /// waits for its threads, which must not stall the async runtime.
    pub fn discard(self) {
        tokio::task::spawn_blocking(move || drop(self));
    }
}
