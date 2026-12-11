//! `GET /metrics` on the running service. In its own test binary: the recorder is global, and
//! installed once, as the binary's `main` does.
mod support;

use ledger::clock::Clock;
use serde_json::json;
use service::config::Config;
use std::time::Duration;
use support::{at, event, eventually};
use tokio::net::TcpListener;
use uuid::Uuid;

/// The sum of every series of `name` in `text` whose line holds `label`.
fn sum(text: &str, name: &str, label: &str) -> f64 {
    text.lines()
        .filter(|l| l.starts_with(name) && l[name.len()..].starts_with('{') && l.contains(label))
        .map(|l| l.rsplit(' ').next().unwrap().parse::<f64>().unwrap())
        .sum()
}

async fn scrape(http: &reqwest::Client, url: &str) -> String {
    http.get(format!("{url}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap()
}

#[tokio::test]
async fn metrics_count_requests_workers_and_rolls() {
    let db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let metrics_addr = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap()
    };
    service::metrics::install(Some(metrics_addr)).await.unwrap();
    let command = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let operator = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", command.local_addr().unwrap());
    let config = Config {
        database_url: db.url.clone(),
        product_path: support::product_path(),
        command_addr: command.local_addr().unwrap(),
        operator_addr: operator.local_addr().unwrap(),
        operator_token: "operator-token-0123456789".into(),
        workers: 2,
        clock: Clock::Simulated,
        // long enough that the first command after midnight is the one that rolls
        sweep_interval: Duration::from_secs(5),
        lease: service::config::Lease::default(),
        metrics_addr: Some(metrics_addr),
        api_db_connections: 1,
        prepared_statements: false,
        deadline: Duration::from_secs(5),
    };
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let service = tokio::spawn(service::app::serve(config, command, operator, async {
        let _ = stopped.await;
    }));
    let http = reqwest::Client::new();
    let metrics = format!("http://{metrics_addr}");

    // an opening and nine deposits: ten answers, all 202
    let txn = Uuid::now_v7();
    let r = http
        .post(format!("{base}/accounts"))
        .json(&json!({ "txn_id": txn, "transit_id": 1 }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 202);
    let opened = eventually(|| {
        event(&db.client, "account_opened", |e| {
            e["txn_id"] == txn.to_string()
        })
    })
    .await;
    let id = opened["account_id"].as_i64().unwrap();
    let deposit = |day: &str| {
        http.post(format!("{base}/accounts/{id}/deposits"))
            .json(&json!({ "txn_id": Uuid::now_v7(), "amount": "1.00", "value_date": day }))
            .send()
    };
    for _ in 0..9 {
        assert_eq!(deposit("2027-01-01").await.unwrap().status(), 202);
    }
    let text = eventually(|| async {
        let t = scrape(&http, &metrics).await;
        (sum(&t, "hptp_worker_commands_total", "") >= 10.0).then_some(t)
    })
    .await;
    assert!(
        text.contains("hptp_intake_requests_total{status=\"202\"} 10"),
        "{text}"
    );
    let workers: Vec<&str> = text
        .lines()
        .filter(|l| l.starts_with("hptp_worker_commands_total{"))
        .map(|l| {
            l.split("worker=\"")
                .nth(1)
                .unwrap()
                .split('"')
                .next()
                .unwrap()
        })
        .collect();
    assert!(
        !workers.is_empty() && workers.iter().all(|w| *w == "1" || *w == "2"),
        "{workers:?}"
    );
    assert!(
        text.contains("# TYPE hptp_worker_handle_seconds histogram"),
        "{text}"
    );

    // the outer stages per worker (`read` once per handled command, read after `run_once`
    // returns, so a moment after the count), the inner stages per process (no `worker` label)
    let text = eventually(|| async {
        let t = scrape(&http, &metrics).await;
        let read = sum(&t, "hptp_worker_stage_seconds_count", "stage=\"read\"");
        (read >= 10.0).then_some(t)
    })
    .await;
    let read = |w: &str| {
        sum(
            &text,
            "hptp_worker_stage_seconds_count",
            &format!("{{worker=\"{w}\",stage=\"read\"}}"),
        )
    };
    assert!(read("1") + read("2") >= 10.0, "{text}");
    assert!(
        text.contains("# TYPE hptp_worker_stage_seconds histogram"),
        "{text}"
    );
    for stage in [
        "begin",
        "lock_command",
        "outcome_lookup",
        "lock_account",
        "clock",
        "decide",
        "write",
        "commit",
    ] {
        let n = sum(
            &text,
            "hptp_worker_stage_seconds_count",
            &format!("{{stage=\"{stage}\"}}"),
        );
        let want = if stage == "lock_account" { 9.0 } else { 10.0 };
        assert!(n >= want, "{stage}: {n}\n{text}");
    }
    let host = service::db::host();
    let names: Vec<String> = db
        .client
        .query(
            "SELECT DISTINCT application_name FROM pg_stat_activity
             WHERE application_name LIKE 'worker-%' ORDER BY 1",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(
        names,
        [format!("worker-{host}-1"), format!("worker-{host}-2")],
        "{names:?}"
    );

    // the first command after midnight rolls the day
    at(&db.client, "2027-01-02T01:00").await;
    assert_eq!(deposit("2027-01-02").await.unwrap().status(), 202);
    eventually(|| event(&db.client, "day_closed", |e| e["account_id"] == id)).await;
    let t = scrape(&http, &metrics).await;
    assert!(sum(&t, "hptp_rolls_total", "by=\"command\"") >= 1.0, "{t}");
    assert!(
        sum(&t, "hptp_worker_stage_seconds_count", "{stage=\"roll\"}") >= 1.0,
        "{t}"
    );

    // the next midnight, with no command: the sweep rolls it
    at(&db.client, "2027-01-03T01:00").await;
    let t = eventually(|| async {
        let t = scrape(&http, &metrics).await;
        (sum(&t, "hptp_rolls_total", "by=\"catch_up\"") >= 1.0).then_some(t)
    })
    .await;

    let bad = service::metrics::unexpected_label_names(&t);
    assert!(bad.is_empty(), "labels outside the list: {bad:?}\n{t}");
    let bad = service::metrics::unexpected_label_values(&t);
    assert!(
        bad.is_empty(),
        "label values outside the lists: {bad:?}\n{t}"
    );
    let _ = stop.send(());
    service.await.unwrap().unwrap();
}
