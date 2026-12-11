mod support;

use ledger::clock::Clock;
use serde_json::json;
use service::config::{BatchConfig, Config};
use std::time::Duration;
use support::{at, event, eventually};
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
        clock: Clock::Simulated,
        sweep_interval: Duration::from_millis(200),
        lease: service::config::Lease::default(),
        metrics_addr: None,
        api_db_connections: 1,
        prepared_statements: false,
        deadline: Duration::from_secs(5),
        query_addr: None,
        query_database_url: None,
        batch: BatchConfig {
            poll: Duration::from_millis(100),
            ..BatchConfig::default()
        },
        upload: support::upload(),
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

/// The whole process against one database: commands through HTTP, each decided in its answer
/// (mechanism A), to events; the pool's and the sweep's connections killed and coming back, the
/// sweep rolling after midnight, the operator listener, and a clean shutdown.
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
    assert_eq!(r.status(), 201);
    let id = r.json::<serde_json::Value>().await.unwrap()["account_id"]
        .as_i64()
        .unwrap();
    let opened = eventually(|| {
        event(&db.client, "account_opened", |e| {
            e["txn_id"] == txn.to_string()
        })
    })
    .await;
    assert_eq!(opened["account_id"], id);
    let deposit = |amount: &str| {
        http.post(format!("{base}/accounts/{id}/deposits"))
            .json(
                &json!({ "txn_id": Uuid::now_v7(), "amount": amount, "value_date": "2027-01-01" }),
            )
            .send()
    };
    assert_eq!(deposit("10.00").await.unwrap().status(), 200);
    assert!(
        event(&db.client, "deposited", |e| e["amount"] == "10.00")
            .await
            .is_some()
    );

    // the pool's and the sweep's connections are killed (between commands; no worker runs):
    // they reconnect and go on
    assert_eq!(kill(&db.client, &["worker-%", "api-%", "sweep"]).await, 2);
    let decided = eventually(|| async {
        let r = deposit("20.00").await.ok()?;
        (r.status() == 200).then_some(())
    });
    // a fresh txn_id each try: the earlier tries were answered `unknown` before reaching the
    // ledger (a closed connection), so none of them deposited
    decided.await;
    assert!(
        event(&db.client, "deposited", |e| e["amount"] == "20.00")
            .await
            .is_some()
    );

    // after midnight the sweep, on its new connection, closes the day
    at(&db.client, "2027-01-02T01:00").await;
    eventually(|| event(&db.client, "day_closed", |e| e["account_id"] == id)).await;

    // the operator API needs its token, on its own listener
    assert_eq!(
        http.get(format!("{ops}/accounts/flagged"))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let r = http
        .get(format!("{ops}/accounts/flagged"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(
        http.get(format!("{base}/accounts/flagged"))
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

/// The operator connection is not renewed in place: losing it ends the process with an error,
/// for its supervisor to restart it. A pool connection is replaced in the background, so the
/// process ends only when the pool has had no connection for 10 s (here: the database refusing
/// new connections after the pool's is killed).
#[tokio::test]
async fn losing_the_operator_connection_or_the_whole_pool_ends_the_process() {
    let db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let http = reqwest::Client::new();
    let healthy = |base: String| {
        let http = http.clone();
        async move {
            eventually(|| async {
                let r = http.get(format!("{base}/health")).send().await.ok()?;
                (r.status() == 200).then_some(())
            })
            .await
        }
    };

    let Running {
        base,
        stop: _stop,
        service,
        ..
    } = start(&db.url).await;
    healthy(base).await;
    assert_eq!(kill(&db.client, &[service::db::OPERATOR_NAME]).await, 1);
    let done = tokio::time::timeout(Duration::from_secs(10), service).await;
    assert_eq!(
        done.unwrap().unwrap(),
        Err("the operator database connection was lost".to_string())
    );

    let Running {
        base,
        stop: _stop,
        service,
        ..
    } = start(&db.url).await;
    healthy(base).await;
    // PostgreSQL refuses to disallow connections to the database a session is on: from
    // template1
    let template1 = format!("{}/template1", db.url.strip_suffix("/postgres").unwrap());
    let admin = ledger::db::connect(&template1).await.unwrap();
    admin
        .batch_execute("ALTER DATABASE postgres ALLOW_CONNECTIONS false")
        .await
        .unwrap();
    let killed: i64 = admin
        .query_one(
            "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
             WHERE application_name LIKE 'api-%'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(killed, 1);
    let t0 = std::time::Instant::now();
    let done = tokio::time::timeout(Duration::from_secs(20), service).await;
    let took = t0.elapsed();
    admin
        .batch_execute("ALTER DATABASE postgres ALLOW_CONNECTIONS true")
        .await
        .unwrap();
    assert_eq!(
        done.unwrap().unwrap(),
        Err("no API pool connection has been open for 10 s".to_string())
    );
    assert!(took >= service::app::POOL_LOST_AFTER, "{took:?}");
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

/// The `all` role runs the batch workers too: a file uploaded on its command listener is
/// decided in the same process.
#[tokio::test]
async fn the_all_role_decides_an_uploaded_file() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let a = ledger::open::open_account(
        &mut db.client,
        &support::v2(),
        support::SIM,
        &ledger::open::OpenAccount {
            txn_id: Uuid::now_v7(),
            transit_id: 1,
        },
        ledger::store::Stamps::NONE,
    )
    .await
    .unwrap()
    .account_id;
    let Running {
        base,
        stop,
        service,
        ..
    } = start(&db.url).await;
    let id = Uuid::now_v7();
    let body = format!(
        r#"{{"txn_id":"{}","account_id":{a},"kind":"deposit","amount":"1.00","value_date":"2027-01-01"}}{}"#,
        Uuid::now_v7(),
        "\n"
    );
    let http = reqwest::Client::new();
    let r = http
        .put(format!("{base}/batches/{id}"))
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 202);
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let s: serde_json::Value = http
            .get(format!("{base}/batches/{id}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if s["state"] == "finished" {
            assert_eq!(s["counts"]["accepted"], 1, "{s}");
            break;
        }
        assert!(std::time::Instant::now() < deadline, "{s}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    stop.send(()).unwrap();
    let done = tokio::time::timeout(Duration::from_secs(10), service).await;
    assert!(matches!(done, Ok(Ok(Ok(())))), "{done:?}");
}
