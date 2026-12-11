//! The query listener on the running service (account UI spec, D1): its requests move none of
//! the command path's metrics, and its connection is read only. In its own test binary: the
//! metrics recorder is global.
mod support;

use ledger::clock::Clock;
use serde_json::json;
use service::config::Config;
use std::time::Duration;
use support::at;
use tokio::net::TcpListener;
use uuid::Uuid;

/// The sum of every series of `name` in `text`.
fn sum(text: &str, name: &str) -> f64 {
    text.lines()
        .filter(|l| l.starts_with(name) && l[name.len()..].starts_with(['{', ' ']))
        .map(|l| l.rsplit(' ').next().unwrap().parse::<f64>().unwrap())
        .sum()
}

#[tokio::test]
async fn query_requests_leave_the_command_metrics_alone_on_a_read_only_connection() {
    let db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let metrics_addr = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap()
    };
    service::metrics::install(Some(metrics_addr)).await.unwrap();
    let command = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let operator = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let query = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", command.local_addr().unwrap());
    let q = format!("http://{}", query.local_addr().unwrap());
    let config = Config {
        database_url: db.url.clone(),
        product_path: support::product_path(),
        command_addr: command.local_addr().unwrap(),
        operator_addr: operator.local_addr().unwrap(),
        operator_token: "operator-token-0123456789".into(),
        workers: 1,
        clock: Clock::Simulated,
        sweep_interval: Duration::from_secs(60),
        lease: service::config::Lease::default(),
        metrics_addr: Some(metrics_addr),
        api_db_connections: 1,
        prepared_statements: false,
        deadline: Duration::from_secs(5),
        query_addr: Some(query.local_addr().unwrap()),
        query_database_url: None,
        batch: service::config::BatchConfig::default(),
        upload: support::upload(),
    };
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let service = tokio::spawn(service::app::serve_with(
        config,
        command,
        operator,
        Some(query),
        async {
            let _ = stopped.await;
        },
    ));
    let http = reqwest::Client::new();
    let r = http
        .post(format!("{base}/accounts"))
        .json(&json!({ "txn_id": Uuid::now_v7(), "transit_id": 1 }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 201);
    let id = r.json::<serde_json::Value>().await.unwrap()["account_id"]
        .as_i64()
        .unwrap();
    let scrape = || async {
        http.get(format!("http://{metrics_addr}/metrics"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap()
    };
    let before = scrape().await;
    for path in [
        "/product".to_string(),
        "/accounts".into(),
        format!("/accounts/{id}"),
        format!("/accounts/{id}/postings"),
    ] {
        let r = http.get(format!("{q}{path}")).send().await.unwrap();
        assert_eq!(r.status(), 200, "{path}");
    }
    let r = http
        .post(format!("{q}/accounts/{id}/deposits/preview"))
        .json(&json!({ "txn_id": Uuid::now_v7(), "amount": "10.00", "value_date": "2027-01-01" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let after = scrape().await;
    for name in ["hptp_intake_requests_total", "hptp_api_commands_total"] {
        assert!(sum(&before, name) > 0.0, "{name} is not counted at all");
        assert_eq!(sum(&before, name), sum(&after, name), "{name} moved");
    }

    let c = service::db::query(&db.url).await.unwrap();
    let ro: String = c
        .query_one("SHOW default_transaction_read_only", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(ro, "on");

    stop.send(()).unwrap();
    service.await.unwrap().unwrap();
}
