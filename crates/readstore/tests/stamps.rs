//! `stamps`: a message's stamps from its headers and `LogAppendTime`. No container.
use rdkafka::Timestamp;
use rdkafka::message::{Header, OwnedHeaders, OwnedMessage};
use readstore::stamps::stamps;
use stages::EventStamps;

// the form Debezium renders (PROVISIONAL until cdc/tests/debezium.rs has run)
const ACCEPTED: &[u8] = b"2027-01-04T15:00:00.123456Z";
const HANDLED: &[u8] = b"2027-01-04T15:00:00.654321Z";

fn message(headers: Option<OwnedHeaders>, ts: Timestamp) -> OwnedMessage {
    OwnedMessage::new(None, None, "events".into(), ts, 0, 0, headers)
}

#[test]
fn stamps_come_from_a_messages_headers_and_log_append_time() {
    let headers = OwnedHeaders::new()
        .insert(Header {
            key: stages::ACCEPTED_AT_HEADER,
            value: Some(ACCEPTED),
        })
        .insert(Header {
            key: stages::HANDLED_AT_HEADER,
            value: Some(HANDLED),
        });
    let m = message(Some(headers), Timestamp::LogAppendTime(1_799_074_801_000));
    let s = stamps(&m);
    assert_eq!(
        (s.accepted_us, s.handled_us, s.log_append_us),
        (
            Some(1_799_074_800_123_456),
            Some(1_799_074_800_654_321),
            Some(1_799_074_801_000_000)
        )
    );
}

#[test]
fn a_message_without_headers_or_timestamp_has_no_stamps() {
    let m = message(None, Timestamp::NotAvailable);
    assert_eq!(stamps(&m), EventStamps::default());
}
