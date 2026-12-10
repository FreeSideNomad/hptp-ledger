use stages::*;

#[test]
fn stamps_read_iso_integer_absent_and_null() {
    let iso = b"2026-12-09T10:00:00.123456Z".as_slice();
    let s = EventStamps::from_headers(
        &[
            ("hptp-accepted-at", Some(iso)),
            ("hptp-handled-at", Some(b"1796810400500000".as_slice())),
        ],
        1_796_810_401_000,
    );
    assert_eq!(s.accepted_us, Some(1_796_810_400_123_456));
    assert_eq!(s.handled_us, Some(1_796_810_400_500_000));
    assert_eq!(s.log_append_us, Some(1_796_810_401_000_000));

    let none = EventStamps::from_headers(
        &[
            ("hptp-accepted-at", None),
            ("hptp-handled-at", Some(b"null".as_slice())),
        ],
        0,
    );
    assert_eq!(none, EventStamps::default());
    let empty = EventStamps::from_headers(
        &[
            ("hptp-accepted-at", Some(b"".as_slice())),
            ("hptp-handled-at", Some(b"0".as_slice())),
        ],
        -1,
    );
    assert_eq!(empty, EventStamps::default());
    assert!(none.legs(1, 2).is_none());
}

#[test]
fn legs_sum_exactly_in_micros() {
    let s = EventStamps {
        accepted_us: Some(1_000_001),
        handled_us: Some(2_500_003),
        log_append_us: Some(3_000_000),
    };
    let l = s.legs(3_200_007, 3_900_011).unwrap();
    assert_eq!(l.queue_wait, 1_500_002);
    assert_eq!(l.accept_to_applied, 2_900_010);
    assert_eq!(
        l.queue_wait + l.ledger_to_kafka + l.kafka_to_consumer + l.receive_to_durable,
        l.accept_to_applied
    );
}

#[test]
fn stages_are_unique_and_buckets_sorted() {
    let mut v = STAGES.to_vec();
    v.sort();
    v.dedup();
    assert_eq!(v.len(), STAGES.len());
    for s in [
        "request",
        "write_days",
        "store_offset",
        "day",
        "accept_to_applied",
    ] {
        assert!(STAGES.contains(&s), "{s}");
    }
    assert!(STAGE_BUCKETS.windows(2).all(|w| w[0] < w[1]));
    assert_eq!(*STAGE_BUCKETS.last().unwrap(), 3600.0);
    assert_eq!(*BYTES_BUCKETS.last().unwrap(), 4194304.0);
}

/// The header bytes Debezium renders for a `timestamptz` column: a `ZonedTimestamp`, an RFC 3339
/// string in UTC with microseconds (`cdc/tests/debezium.rs` asserts this form; PROVISIONAL until
/// that test has run against Debezium 3.7.1).
const ACCEPTED_FIXTURE: &[u8] = b"2027-01-04T15:00:00.123456Z";
const HANDLED_FIXTURE: &[u8] = b"2027-01-04T15:00:00.654321Z";
const A: i64 = 1_799_074_800_123_456;
const H: i64 = 1_799_074_800_654_321;

#[test]
fn stamps_read_the_header_bytes_debezium_renders() {
    let s = EventStamps::from_headers(
        &[
            ("hptp-accepted-at", Some(ACCEPTED_FIXTURE)),
            ("hptp-handled-at", Some(HANDLED_FIXTURE)),
            ("another", Some(b"x".as_slice())),
        ],
        1_799_074_801_000,
    );
    assert_eq!((s.accepted_us, s.handled_us), (Some(A), Some(H)));
    assert_eq!(s.log_append_us, Some(1_799_074_801_000_000));
    // a null header (a sweep's roll), an absent one, and a stamp with one side missing
    let none = EventStamps::from_headers(&[("hptp-accepted-at", None)], 1_799_074_801_000);
    assert_eq!((none.accepted_us, none.handled_us), (None, None));
    assert!(none.legs(A, H).is_none());
    let half = EventStamps::from_headers(&[("hptp-accepted-at", Some(ACCEPTED_FIXTURE))], 1);
    assert!(half.legs(A, H).is_none());
}

#[test]
fn legs_of_the_fixture_telescope_exactly_in_micros() {
    let s = EventStamps::from_headers(
        &[
            ("hptp-accepted-at", Some(ACCEPTED_FIXTURE)),
            ("hptp-handled-at", Some(HANDLED_FIXTURE)),
        ],
        1_799_074_801_000,
    );
    let (received, durable) = (1_799_074_801_250_000, 1_799_074_801_300_000);
    let l = s.legs(received, durable).unwrap();
    assert_eq!(l.queue_wait, H - A);
    assert_eq!(l.ledger_to_kafka, 1_799_074_801_000_000 - H);
    assert_eq!(l.kafka_to_consumer, 250_000);
    assert_eq!(l.receive_to_durable, 50_000);
    assert_eq!(
        l.queue_wait + l.ledger_to_kafka + l.kafka_to_consumer + l.receive_to_durable,
        l.accept_to_applied
    );
    assert_eq!(l.accept_to_applied, durable - A);
}

#[cfg(feature = "kafka")]
mod message {
    use super::*;
    use rdkafka::Timestamp;
    use rdkafka::message::{Header, OwnedHeaders, OwnedMessage};

    fn message(headers: Option<OwnedHeaders>, ts: Timestamp) -> OwnedMessage {
        OwnedMessage::new(None, None, "events".into(), ts, 0, 0, headers)
    }

    #[test]
    fn stamps_come_from_a_messages_headers_and_log_append_time() {
        let headers = OwnedHeaders::new()
            .insert(Header {
                key: "hptp-accepted-at",
                value: Some(ACCEPTED_FIXTURE),
            })
            .insert(Header {
                key: "hptp-handled-at",
                value: Some(HANDLED_FIXTURE),
            });
        let m = message(Some(headers), Timestamp::LogAppendTime(1_799_074_801_000));
        let s = stages::kafka::stamps(&m);
        assert_eq!(
            (s.accepted_us, s.handled_us, s.log_append_us),
            (Some(A), Some(H), Some(1_799_074_801_000_000))
        );
    }

    #[test]
    fn a_message_without_headers_or_timestamp_has_no_stamps() {
        let m = message(None, Timestamp::NotAvailable);
        assert_eq!(stages::kafka::stamps(&m), EventStamps::default());
    }
}
