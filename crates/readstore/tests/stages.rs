//! The read store's stage histograms, Mongo call counter, document sizes, events counter and
//! event legs (profiling Task 6).
mod support;

use ledger::commands::Kind;
use rust_decimal_macros::dec;
use stages::EventStamps;
use support::*;

/// The sum of the values of every line of `text` that starts with `prefix` and contains each
/// of `labels`.
fn sum(text: &str, prefix: &str, labels: &[&str]) -> f64 {
    text.lines()
        .filter(|l| l.starts_with(prefix) && labels.iter().all(|x| l.contains(x)))
        .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
        .sum()
}

fn count(text: &str, family: &str, labels: &[&str]) -> f64 {
    sum(text, &format!("{family}_count{{"), labels)
}

#[tokio::test]
async fn an_event_records_its_stages_mongo_calls_document_size_and_legs() {
    let (recorder, metrics) = telemetry::recorder(&[]);
    let _recording = ::metrics::set_default_local_recorder(&recorder);
    let mut env = start().await;
    at(&env.client, "2027-01-04T10:00").await;
    let a = open_account(&mut env).await;
    post(&mut env, a, Kind::Deposit, dec!(1000), "2027-01-04").await;
    let events = outbox(&env.client, a).await;
    let n = events.len() as f64;
    assert!(n >= 2.0);

    let before = stages::now_us();
    let stamps = EventStamps {
        accepted_us: Some(before - 3_000),
        handled_us: Some(before - 2_000),
        log_append_us: Some(before - 1_000),
    };
    for e in &events {
        let o = env
            .handler
            .handle_stamped(&a.to_string(), e, t0(), t0(), &stamps, stages::now_us())
            .await
            .unwrap();
        assert_eq!(o, readstore::handler::Outcome::Applied);
    }
    // a message that is not an account's records an event but writes nothing and has no legs
    env.handler
        .handle_stamped(
            "not-an-account",
            b"{}",
            t0(),
            t0(),
            &stamps,
            stages::now_us(),
        )
        .await
        .unwrap();

    let text = metrics.render();
    let stage = "hptp_readstore_stage_seconds";
    assert!(text.contains(&format!("{stage}_bucket{{")), "{text}");
    // `event` and `events_total` count every message handled, the skipped one too (n + 1);
    // `apply` once per event applied
    assert_eq!(count(&text, stage, &["stage=\"event\""]), n + 1.0);
    assert_eq!(count(&text, stage, &["stage=\"apply\""]), n);
    assert_eq!(sum(&text, "hptp_readstore_events_total ", &[]), n + 1.0);
    // `mongo` once per call, with its collection, and the counter equal to the calls
    let calls = count(&text, stage, &["stage=\"mongo\""]);
    assert!(calls >= 2.0 * n, "{calls} calls for {n} events");
    assert_eq!(sum(&text, "hptp_readstore_mongo_calls_total ", &[]), calls);
    assert!(
        count(
            &text,
            stage,
            &["stage=\"mongo\"", "collection=\"accounts\""]
        ) >= 2.0 * n,
        "{text}"
    );
    assert!(
        count(
            &text,
            stage,
            &["stage=\"mongo\"", "collection=\"postings\""]
        ) >= 1.0,
        "{text}"
    );
    // the document's size, once per account write
    let bytes = "hptp_readstore_document_bytes";
    assert!(text.contains(&format!("{bytes}_bucket{{")), "{text}");
    let writes = sum(
        &text,
        "hptp_readstore_writes_total{",
        &["collection=\"accounts\""],
    );
    assert_eq!(sum(&text, &format!("{bytes}_count "), &[]), writes);
    assert!(sum(&text, &format!("{bytes}_sum "), &[]) > 0.0);
    // the legs, once per durable event, after the write: `receive_to_durable` holds the
    // event's MongoDB calls
    let ev = "hptp_event_stage_seconds";
    for leg in [
        "queue_wait",
        "ledger_to_kafka",
        "kafka_to_consumer",
        "receive_to_durable",
        "accept_to_applied",
    ] {
        assert_eq!(count(&text, ev, &[&format!("stage=\"{leg}\"")]), n, "{leg}");
    }
    let mongo_secs = sum(&text, &format!("{stage}_sum{{"), &["stage=\"mongo\""]);
    let durable = sum(
        &text,
        &format!("{ev}_sum{{"),
        &["stage=\"receive_to_durable\""],
    );
    assert!(durable >= mongo_secs * 0.99, "{durable} < {mongo_secs}");
    assert!(
        telemetry::unexpected_label_values(&text).is_empty(),
        "{text}"
    );
    assert!(
        telemetry::unexpected_label_names(&text).is_empty(),
        "{text}"
    );
}

#[tokio::test]
async fn the_ledger_connection_is_named_readstore() {
    let mut env = start().await;
    at(&env.client, "2027-01-04T10:00").await;
    let a = open_account(&mut env).await;
    let events = outbox(&env.client, a).await;
    // a repair connects: a wrong version in the event makes the account diverge
    let bad = with(&events[0], "version", serde_json::json!(99));
    env.handler
        .handle(&a.to_string(), &bad, t0(), t0())
        .await
        .unwrap();
    let names: Vec<String> = env
        .client
        .query(
            "SELECT DISTINCT application_name FROM pg_stat_activity WHERE usename = 'ledger_repair'",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(names, ["readstore"]);
}
