//! `stages::record_durable`: the five legs, recorded together into `hptp_event_stage_seconds`.
use stages::EventStamps;

fn stamps() -> EventStamps {
    EventStamps {
        accepted_us: Some(1_799_074_800_123_456),
        handled_us: Some(1_799_074_800_654_321),
        log_append_us: Some(1_799_074_801_000_000),
    }
}

/// The value of `name{stage="<stage>"}` in rendered text, for a `_sum` or `_count` line.
fn value(text: &str, series: &str, stage: &str) -> f64 {
    let prefix = format!("hptp_event_stage_seconds_{series}{{stage=\"{stage}\"}} ");
    text.lines()
        .find_map(|l| l.strip_prefix(&prefix)?.parse().ok())
        .unwrap_or_else(|| panic!("no {prefix} in\n{text}"))
}

#[test]
fn the_five_legs_are_recorded_together_and_their_sums_telescope() {
    let (rec, handle) = telemetry::recorder(&[]);
    let (received, durable) = (1_799_074_801_250_000, 1_799_074_801_300_000);
    // the integer identity first
    let l = stamps().legs(received, durable).unwrap();
    assert_eq!(
        l.queue_wait + l.ledger_to_kafka + l.kafka_to_consumer + l.receive_to_durable,
        l.accept_to_applied
    );
    metrics::with_local_recorder(&rec, || {
        stages::record_durable(&stamps(), received, durable);
        stages::record_durable(&stamps(), received, durable);
    });
    let text = handle.render();
    for stage in [
        "queue_wait",
        "ledger_to_kafka",
        "kafka_to_consumer",
        "receive_to_durable",
        "accept_to_applied",
    ] {
        assert_eq!(value(&text, "count", stage), 2.0, "{stage}\n{text}");
        assert!(
            text.contains(&format!(
                "hptp_event_stage_seconds_bucket{{stage=\"{stage}\",le=\"+Inf\"}} 2"
            )),
            "{text}"
        );
    }
    let parts: f64 = [
        "queue_wait",
        "ledger_to_kafka",
        "kafka_to_consumer",
        "receive_to_durable",
    ]
    .iter()
    .map(|s| value(&text, "sum", s))
    .sum();
    let total = value(&text, "sum", "accept_to_applied");
    assert!(
        (parts - total).abs() <= 1e-9 * total.abs(),
        "{parts} vs {total}"
    );
    assert!((total - 2.0 * l.accept_to_applied as f64 / 1e6).abs() <= 1e-9 * total);
    assert!(telemetry::unexpected_label_values(&text).is_empty());
}

#[test]
fn an_event_without_stamps_records_nothing() {
    let (rec, handle) = telemetry::recorder(&[]);
    metrics::with_local_recorder(&rec, || {
        stages::record_durable(&EventStamps::default(), 5, 6);
        let half = EventStamps {
            accepted_us: Some(1),
            ..EventStamps::default()
        };
        stages::record_durable(&half, 5, 6);
    });
    assert!(
        !handle.render().contains("hptp_event_stage_seconds"),
        "{}",
        handle.render()
    );
}
