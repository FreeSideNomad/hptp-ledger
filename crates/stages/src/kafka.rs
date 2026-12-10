//! An event's stamps from a Kafka message (feature `kafka`).
use crate::EventStamps;
use rdkafka::Timestamp;
use rdkafka::message::{Header, Headers, Message};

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

/// Microseconds since the epoch now: the wall clock the stamps are in.
pub fn now_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as i64)
}
