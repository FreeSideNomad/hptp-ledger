//! An event's stamps from a Kafka message (a copy in each consumer: `stages` has no rdkafka).
use rdkafka::Timestamp;
use rdkafka::message::{Header, Headers, Message};
use stages::EventStamps;

/// The stamps `m` carries: the two headers Debezium adds, and the broker's timestamp (the
/// topic's `LogAppendTime`) in milliseconds.
pub fn stamps<M: Message>(m: &M) -> EventStamps {
    let ms = match m.timestamp() {
        Timestamp::CreateTime(ms) | Timestamp::LogAppendTime(ms) => ms,
        Timestamp::NotAvailable => 0,
    };
    let headers: Vec<(&str, Option<&[u8]>)> = m
        .headers()
        .map(|h| h.iter().map(|Header { key, value }| (key, value)).collect())
        .unwrap_or_default();
    EventStamps::from_headers(&headers, ms)
}
