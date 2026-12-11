mod support;

use ledger::clock::Clock;
use serde_json::json;
use service::config::Config;
use std::time::Duration;
use support::{at, event, eventually, queued};
use tokio::net::TcpListener;
use uuid::Uuid;

const TOKEN: &str = "operator-token-0123456789";

/// The service on two free ports: its command and operator base URLs, a sender that shuts it
/// down, and its outcome.
struct Running {
    base: String,
    ops: String,
    stop: tokio::sync::oneshot::Sender<()>,
    service: tokio::task::JoinHandle<Result<(), String>>,
}

async fn start(url: &str) -> Running {
    let command = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let operator = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", command.local_addr().unwrap());
    let ops = format!("http://{}", operator.local_addr().unwrap());
    let config = Config {
        database_url: url.into(),
        product_path: support::product_path(),
        command_addr: command.local_addr().unwrap(),
        operator_addr: operator.local_addr().unwrap(),
        operator_token: TOKEN.into(),
        workers: 2,
        clock: Clock::Simulated,
        sweep_interval: Duration::from_millis(200),
        lease: service::config::Lease::default(),
        metrics_addr: None,
        api_db_connections: 1,
        prepared_statements: false,
        deadline: Duration::from_secs(5),
    };
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let service = tokio::spawn(service::app::serve(config, command, operator, async {
        let _ = stopped.await;
    }));
    Running {
        base,
        ops,
        stop,
        service,
    }
}

/// Kill the connections whose names match one of `names` (`LIKE` patterns); how many there
/// were.
async fn kill(c: &tokio_postgres::Client, names: &[&str]) -> i64 {
    let names: Vec<String> = names.iter().map(|n| n.to_string()).collect();
    c.query_one(
        "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
         WHERE application_name LIKE ANY($1)",
        &[&names],
    )
    .await
    .unwrap()
    .get(0)
}

/// The whole process against one database: commands through HTTP to events, workers and the
/// sweep whose connections are killed coming back, the sweep rolling after midnight, the
/// operator listener, and a clean shutdown.
#[tokio::test]
async fn the_service_runs_commands_rolls_days_and_shuts_down_cleanly() {
    let db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let Running {
        base,
        ops,
        stop,
        service,
    } = start(&db.url).await;
    let http = reqwest::Client::new();

    // an opening, then a deposit, each ending in its event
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
    let deposit = |amount: &str| {
        http.post(format!("{base}/accounts/{id}/deposits"))
            .json(
                &json!({ "txn_id": Uuid::now_v7(), "amount": amount, "value_date": "2027-01-01" }),
            )
            .send()
    };
    assert_eq!(deposit("10.00").await.unwrap().status(), 202);
    eventually(|| event(&db.client, "deposited", |e| e["amount"] == "10.00")).await;

    // the workers' and the sweep's connections are killed (between commands): they reconnect
    // and go on
    eventually(|| async { (queued(&db.client).await == 0).then_some(()) }).await;
    assert_eq!(kill(&db.client, &["worker-%", "sweep"]).await, 3);
    assert_eq!(deposit("20.00").await.unwrap().status(), 202);
    eventually(|| event(&db.client, "deposited", |e| e["amount"] == "20.00")).await;

    // after midnight the sweep, on its new connection, closes the day
    at(&db.client, "2027-01-02T01:00").await;
    eventually(|| event(&db.client, "day_closed", |e| e["account_id"] == id)).await;

    // the operator API needs its token, on its own listener
    assert_eq!(
        http.get(format!("{ops}/tsq"))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let r = http
        .get(format!("{ops}/tsq"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(
        http.get(format!("{base}/tsq"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );

    assert_eq!(
        http.get(format!("{base}/health"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );

    stop.send(()).unwrap();
    let done = tokio::time::timeout(Duration::from_secs(10), service).await;
    assert!(matches!(done, Ok(Ok(Ok(())))), "{done:?}");
}

/// The API's connections are not renewed in place: losing either ends the process with an
/// error, for its supervisor to restart it.
#[tokio::test]
async fn losing_an_api_connection_ends_the_process() {
    let db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let http = reqwest::Client::new();
    for (name, lost) in [
        (
            service::db::api_name(1),
            "the API's database connection was lost",
        ),
        (
            service::db::OPERATOR_NAME.to_string(),
            "the operator database connection was lost",
        ),
    ] {
        let Running {
            base,
            stop: _stop,
            service,
            ..
        } = start(&db.url).await;
        eventually(|| async {
            let r = http.get(format!("{base}/health")).send().await.ok()?;
            (r.status() == 200).then_some(())
        })
        .await;
        assert_eq!(kill(&db.client, &[name.as_str()]).await, 1);
        let done = tokio::time::timeout(Duration::from_secs(10), service).await;
        assert_eq!(done.unwrap().unwrap(), Err(lost.to_string()));
    }
}

/// The binary refuses to start without its settings, and says which is missing.
#[test]
fn the_binary_exits_non_zero_without_its_settings() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_hptp-ledger"))
        .env_clear()
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("is required"), "{stderr}");
}
