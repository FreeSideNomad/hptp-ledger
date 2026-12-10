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
