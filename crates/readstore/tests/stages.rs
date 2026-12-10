//! The read store's stage histograms, MongoDB call counter, document sizes, events counter and
//! event legs, on the batched path (profiling Task 6, re-applied to plan 12's batches).
mod support;

use ledger::commands::Kind;
use readstore::handler::Outcome;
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
async fn a_batch_records_its_stages_mongo_calls_document_size_and_legs() {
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
    let mut msgs: Vec<_> = events
        .iter()
        .enumerate()
        .map(|(i, e)| {
            let mut m = msg(&a.to_string(), e, i);
            m.stamps = stamps;
            m.received_us = stages::now_us();
            m
        })
        .collect();
    // a message that is not an account's: the per-event path, counted, written nothing, no legs
    let mut skipped = msg("not-an-account", b"{}", events.len());
    skipped.stamps = stamps;
    skipped.received_us = stages::now_us();
    msgs.push(skipped);

    let batch = env.handler.handle_batch(&msgs, t0()).await.unwrap();
    assert_eq!(batch.handled, msgs.len());
    assert_eq!(batch.outcomes.last(), Some(&Outcome::Skipped));
    assert!(
        batch.outcomes[..events.len()]
            .iter()
            .all(|o| *o == Outcome::Applied)
    );

    let text = metrics.render();
    let stage = "hptp_readstore_stage_seconds";
    assert!(text.contains(&format!("{stage}_bucket{{")), "{text}");
    // `load` and `apply` once per batch; `repair` once per message through `handle`
    assert_eq!(count(&text, stage, &["stage=\"load\""]), 1.0, "{text}");
    assert_eq!(count(&text, stage, &["stage=\"apply\""]), 1.0, "{text}");
    assert_eq!(count(&text, stage, &["stage=\"repair\""]), 1.0, "{text}");
    // `write` once per write command, by collection: the account written once, its postings
    // in one command
    assert_eq!(
        count(
            &text,
            stage,
            &["stage=\"write\"", "collection=\"accounts\""]
        ),
        1.0,
        "{text}"
    );
    assert_eq!(
        count(
            &text,
            stage,
            &["stage=\"write\"", "collection=\"postings\""]
        ),
        1.0,
        "{text}"
    );
    // the consumer's stages are not the handler's, and the per-event list is gone
    for s in ["wait", "gather", "store_offset", "mongo", "event"] {
        assert_eq!(
            count(&text, stage, &[&format!("stage=\"{s}\"")]),
            0.0,
            "{s}"
        );
    }
    // every message handled, the skipped one too
    assert_eq!(sum(&text, "hptp_readstore_events_total ", &[]), n + 1.0);
    // every round trip: at least the one `find` and the two write commands
    let calls = sum(&text, "hptp_readstore_mongo_calls_total ", &[]);
    assert!(calls >= 3.0, "{calls} calls");
    // the document's size, once per account write
    let bytes = "hptp_readstore_document_bytes";
    let writes = sum(
        &text,
        "hptp_readstore_writes_total{",
        &["collection=\"accounts\""],
    );
    assert_eq!(writes, 1.0, "{text}");
    assert_eq!(sum(&text, &format!("{bytes}_count "), &[]), writes);
    assert!(sum(&text, &format!("{bytes}_sum "), &[]) > 0.0);
    // the legs, once per durable event, after the writes: `receive_to_durable` holds them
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
    let write_secs = sum(&text, &format!("{stage}_sum{{"), &["stage=\"write\""]);
    let durable = sum(
        &text,
        &format!("{ev}_sum{{"),
        &["stage=\"receive_to_durable\""],
    );
    assert!(durable >= write_secs * 0.99, "{durable} < {write_secs}");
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
