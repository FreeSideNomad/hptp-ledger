//! The `batch-worker` role as a process, with the `api` role serving the batch routes: a file
//! uploaded through the api is decided by the role and read back (batch intake spec, "The batch
//! worker", "The API").
mod support;

use std::time::{Duration, Instant};
use support::process::OPERATOR_TOKEN;
use support::{Proc, at};
use uuid::Uuid;

fn url(db: &support::Db) -> (&'static str, String) {
    ("DATABASE_URL", db.url.clone())
}

#[tokio::test]
async fn a_file_uploaded_through_the_api_is_decided_by_the_batch_worker_role() {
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
    let mut api = Proc::start("api", &[url(&db), ("CLOCK", "simulated".into())]);
    let mut worker = Proc::start(
        "batch-worker",
        &[
            url(&db),
            ("CLOCK", "simulated".into()),
            ("BATCH_WORKERS", "2".into()),
            ("BATCH_POLL_MS", "100".into()),
        ],
    );
    let base = format!("http://{}", api.addr("command").await);
    let ops = format!("http://{}", api.addr("operator").await);
    let _ = worker.addr("health").await;
    let id = Uuid::now_v7();
    let body: String = (0..20)
        .map(|_| {
            format!(
                r#"{{"txn_id":"{}","account_id":{a},"kind":"deposit","amount":"1.00","value_date":"2027-01-01"}}{}"#,
                Uuid::now_v7(),
                "\n"
            )
        })
        .collect();
    let http = reqwest::Client::new();
    let r = http
        .put(format!("{base}/batches/{id}"))
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 202);
    let deadline = Instant::now() + Duration::from_secs(30);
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
            assert_eq!(s["counts"]["accepted"], 20);
            break;
        }
        assert!(Instant::now() < deadline, "{s}; {}", worker.stderr());
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let listed: Vec<serde_json::Value> = http
        .get(format!("{ops}/batches?state=finished"))
        .bearer_auth(OPERATOR_TOKEN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    // the batch routes on the operator listener are behind the token
    let r = http
        .get(format!("{ops}/batches?state=finished"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    // the resume route is wired behind the operator token: a finished partition is not parked
    let p = intake::batch::partition(a);
    let r = http
        .post(format!("{ops}/batches/{id}/partitions/{p}/resume"))
        .bearer_auth(OPERATOR_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 409);
    let names: Vec<String> = db
        .client
        .query(
            "SELECT application_name FROM pg_stat_activity
             WHERE application_name LIKE 'batch-%' ORDER BY 1",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert!(
        names
            .iter()
            .any(|n| n.starts_with("batch-worker-") && n.ends_with("-1")),
        "{names:?}"
    );
    assert!(
        names.iter().any(|n| n.starts_with("batch-monitor-")),
        "{names:?}"
    );
    assert!(
        names.iter().any(|n| n.starts_with("batch-upload-")),
        "{names:?}"
    );
    assert!(
        names.iter().any(|n| n.starts_with("batch-read-")),
        "{names:?}"
    );
    worker.term();
    api.term();
}

async fn show(c: &tokio_postgres::Client, what: &str) -> String {
    c.query_one(&format!("SHOW {what}"), &[])
        .await
        .unwrap()
        .get(0)
}

/// The connectors' session settings: a connection from `service::batch::connect_worker` (the
/// connector the batch-worker role hands its workers, for each pass and for counting a failed
/// pass) carries the worker session (timeouts, keepalive, its name); one from the api's upload
/// and read connectors carries the api's statement timeout, and a read connection its name.
/// That each worker connection comes from this connector is the role's wiring, not tested here.
#[tokio::test]
async fn the_batch_connections_carry_their_session_settings() {
    let db = support::start().await;
    let c = service::batch::connect_worker(&db.url)(3).await.unwrap();
    assert_eq!(show(&c, "statement_timeout").await, "20s");
    assert_eq!(show(&c, "idle_in_transaction_session_timeout").await, "20s");
    assert_eq!(show(&c, "idle_session_timeout").await, "1min");
    assert_eq!(show(&c, "tcp_user_timeout").await, "30000");
    assert_eq!(
        show(&c, "application_name").await,
        service::db::batch_worker_name(3)
    );
    for connect in [
        service::app::upload_connect(&db.url, 7),
        service::app::read_connect(&db.url, 7),
    ] {
        let c = connect(2).await.unwrap();
        assert_eq!(show(&c, "statement_timeout").await, "7s");
        assert_eq!(show(&c, "idle_in_transaction_session_timeout").await, "20s");
    }
    let c = service::app::read_connect(&db.url, 7)(2).await.unwrap();
    assert_eq!(
        show(&c, "application_name").await,
        service::db::batch_read_name(2)
    );
}

#[tokio::test]
async fn the_batch_worker_role_waits_for_the_schema_and_stops_on_sigterm() {
    let db = support::start_empty().await;
    let mut worker = Proc::start(
        "batch-worker",
        &[url(&db), ("SCHEMA_WAIT_SECS", "60".into())],
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(worker.health().await.is_none());
    let mut m = Proc::start("migrate", &[url(&db)]);
    assert!(m.wait(Duration::from_secs(30)).await.unwrap().success());
    let _ = worker.addr("health").await;
    worker.term();
    assert!(
        worker
            .wait(Duration::from_secs(10))
            .await
            .unwrap()
            .success()
    );
}
