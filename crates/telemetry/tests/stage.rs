use std::time::Duration;

#[test]
fn stage_label_is_allowed_and_values_are_closed() {
    let ok: String = stages::STAGES
        .iter()
        .map(|s| format!("x_stage_seconds_sum{{stage=\"{s}\"}} 1\n"))
        .collect();
    assert!(telemetry::unexpected_label_names(&ok).is_empty());
    assert!(telemetry::unexpected_label_values(&ok).is_empty());
    let bad = "x_stage_seconds_sum{stage=\"nope\"} 1\n";
    assert_eq!(telemetry::unexpected_label_values(bad), vec!["stage=nope"]);
}

#[test]
fn recorder_renders_stage_and_bytes_as_histograms() {
    let (rec, handle) = telemetry::recorder(&[]);
    metrics::with_local_recorder(&rec, || {
        metrics::histogram!("x_stage_seconds", "stage" => "read").record(0.5);
        metrics::histogram!("x_bytes").record(2048.0);
        stages::record("hptp_test_stage_seconds", "read", Duration::from_millis(3));
        stages::record_worker(
            "hptp_test_stage_seconds",
            2,
            "ack",
            Duration::from_millis(3),
        );
    });
    let text = handle.render();
    assert!(
        text.contains("x_stage_seconds_bucket{stage=\"read\",le=\"3600\"}"),
        "{text}"
    );
    assert!(
        text.contains("x_stage_seconds_bucket{stage=\"read\",le=\"+Inf\"}"),
        "{text}"
    );
    assert!(text.contains("x_bytes_bucket{le=\"4194304\"}"), "{text}");
    assert!(
        text.contains("hptp_test_stage_seconds_bucket{stage=\"read\""),
        "{text}"
    );
    assert!(
        text.contains("worker=\"2\"") && text.contains("stage=\"ack\""),
        "{text}"
    );
    assert!(telemetry::unexpected_label_names(&text).is_empty());
    assert!(telemetry::unexpected_label_values(&text).is_empty());
}
