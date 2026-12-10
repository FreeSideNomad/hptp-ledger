//! The write counters: a day-end report and a check count when put; a replay, a late arrival
//! and the audit count nothing.
use object_store::memory::InMemory;
use recon::store::Store;
use std::sync::Arc;

fn counter(text: &str, name: &str) -> usize {
    text.lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or(0)
}

fn object(path: &str) -> (String, String) {
    (path.to_string(), "{}".to_string())
}

#[tokio::test]
async fn reports_and_checks_are_counted_when_put_and_not_when_replayed() {
    let (recorder, handle) = telemetry::recorder(&[]);
    let _recording = ::metrics::set_default_local_recorder(&recorder);
    let store = Store::new(Arc::new(InMemory::new()));
    let objects = [
        object("reports/dt=2027-01-04/transit=7/day-end.json"),
        object("reports/dt=2027-01-04/transit=7/checks-gl.json"),
        object("reports/dt=2027-01-04/transit=7/checks-readstore.json"),
        object("reports/dt=2027-01-04/transit=7/late/9.json"),
        object("reports/dt=2027-01-04/audit.json"),
    ];
    store.write_once(&objects).await.unwrap();
    let text = handle.render();
    assert_eq!(counter(&text, "hptp_recon_reports_total"), 1, "{text}");
    assert_eq!(counter(&text, "hptp_recon_checks_total"), 2, "{text}");
    // recon's stage family renders as a histogram, `write` once per object
    assert!(
        text.contains("hptp_recon_stage_seconds_bucket{stage=\"write\","),
        "{text}"
    );
    assert!(
        text.contains("hptp_recon_stage_seconds_count{stage=\"write\"} 5"),
        "{text}"
    );
    assert!(
        !text.contains("hptp_recon_stage_seconds{"),
        "a summary: {text}"
    );
    store.write_once(&objects).await.unwrap();
    let text = handle.render();
    assert_eq!(counter(&text, "hptp_recon_reports_total"), 1, "{text}");
    assert_eq!(counter(&text, "hptp_recon_checks_total"), 2, "{text}");
    // every stage recorded is in the closed list
    for stage in text.split("stage=\"").skip(1) {
        let stage = stage.split('"').next().unwrap();
        assert!(stages::STAGES.contains(&stage), "{stage} is not in STAGES");
    }
}
