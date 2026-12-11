//! Batch helpers shared by the batch suites.
#![allow(dead_code)]
use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use http_body_util::BodyExt;
use intake::batch::Limits;
use intake::batch::http::{BatchApi, router};
use intake::batch::spool::Spooler;
use intake::direct::{Connect, Pool};
use ledger::clock::Clock;
use serde_json::Value;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio_postgres::Client;
use tower::ServiceExt;
use uuid::Uuid;

/// Transit 2, in Tokyo.
pub const TOKYO: i32 = 2;

pub async fn tokyo(c: &Client) {
    c.execute(
        "INSERT INTO transit (id, time_zone) VALUES (2, 'Asia/Tokyo') ON CONFLICT DO NOTHING",
        &[],
    )
    .await
    .unwrap();
}

/// Connections named `{prefix}-{i}`.
pub fn named(url: &str, prefix: &'static str) -> Connect {
    let url = url.to_string();
    Arc::new(move |i| {
        let url = url.clone();
        Box::pin(async move {
            let mut cfg: tokio_postgres::Config = url
                .parse()
                .map_err(|e: tokio_postgres::Error| e.to_string())?;
            cfg.application_name(format!("{prefix}-{i}"));
            ledger::db::connect_with(&cfg)
                .await
                .map_err(|e| e.to_string())
        })
    })
}

/// A fresh spool directory under the system's temp directory.
pub fn spooler() -> Arc<Spooler> {
    let dir = std::env::temp_dir().join(format!("hptp-batch-test-{}", Uuid::now_v7()));
    Arc::new(Spooler::open(dir).unwrap())
}

pub async fn api_with(
    url: &str,
    limits: Limits,
    max_uploads: usize,
    deadline: Duration,
) -> BatchApi {
    let pool = Pool::open(
        2,
        false,
        Duration::from_millis(200),
        named(url, "batch-upload-test"),
    )
    .await
    .unwrap();
    BatchApi::new(
        pool,
        spooler(),
        limits,
        max_uploads,
        deadline,
        Clock::Simulated,
    )
}

pub async fn app(url: &str) -> (Router, BatchApi) {
    let api = api_with(url, Limits::default(), 2, Duration::from_secs(1800)).await;
    (router(api.clone()), api)
}

/// One NDJSON line.
pub fn line(txn_id: Uuid, account_id: i64, kind: &str, amount: &str, value_date: &str) -> String {
    format!(
        r#"{{"txn_id":"{txn_id}","account_id":{account_id},"kind":"{kind}","amount":"{amount}","value_date":"{value_date}"}}"#
    )
}

/// Lines joined, with a newline after each.
pub fn file(lines: &[String]) -> String {
    lines.iter().map(|l| format!("{l}\n")).collect()
}

pub async fn put(app: &Router, id: Uuid, body: impl Into<Body>) -> (StatusCode, HeaderMap, Value) {
    let req = Request::builder()
        .method("PUT")
        .uri(format!("/batches/{id}"))
        .header("content-type", "application/x-ndjson")
        .body(body.into())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let (status, headers) = (res.status(), res.headers().clone());
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, headers, json)
}

pub async fn get(app: &Router, uri: &str) -> (StatusCode, HeaderMap, String) {
    let req = Request::builder().uri(uri).body(Body::empty()).unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let (status, headers) = (res.status(), res.headers().clone());
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (status, headers, String::from_utf8(bytes.to_vec()).unwrap())
}

/// Rows in the batch tables, all batches.
pub async fn rows(c: &Client) -> [i64; 4] {
    let mut out = [0; 4];
    for (i, t) in [
        "batches",
        "batch_line",
        "batch_partition",
        "batch_failed_accounts",
    ]
    .iter()
    .enumerate()
    {
        out[i] = c
            .query_one(&format!("SELECT count(*) FROM {t}"), &[])
            .await
            .unwrap()
            .get(0);
    }
    out
}

/// Wait up to `within` for `f` to hold.
pub async fn until<F, Fut>(within: Duration, what: &str, mut f: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = Instant::now() + within;
    while !f().await {
        assert!(Instant::now() < deadline, "not within {within:?}: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// An account opened in `transit` at the simulated clock.
pub async fn open_account(c: &mut Client, transit: i32) -> i64 {
    let cmd = ledger::open::OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: transit,
    };
    ledger::open::open_account(
        c,
        &super::v2(),
        Clock::Simulated,
        &cmd,
        ledger::store::Stamps::NONE,
    )
    .await
    .unwrap()
    .account_id
}
