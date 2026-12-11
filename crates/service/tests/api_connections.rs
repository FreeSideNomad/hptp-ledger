//! `API_DB_CONNECTIONS`: the api holds N named connections for submissions and hands each
//! submission to the next, round-robin; each connection still pipelines concurrent queries.
mod support;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use intake::handler::LedgerHandler;
use intake::http::{Api, QueuePath, command_router};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use support::{SIM, at, queued, v2};
use tokio_postgres::Client;
use tower::ServiceExt;
use uuid::Uuid;

async fn api(url: &str, n: usize, prepared: bool) -> Api {
    let mut dbs = Vec::new();
    for i in 1..=n {
        dbs.push(service::db::api_at(url, i).await.unwrap());
    }
    Api::new(
        dbs,
        prepared,
        service::db::operator(url).await.unwrap(),
        Arc::new(LedgerHandler {
            rt: v2(),
            clock: SIM,
        }),
    )
}

/// The command API on the base's queueing path.
fn router(api: &Api) -> axum::Router {
    command_router(
        api.clone(),
        Arc::new(QueuePath::new(api.clone())),
        std::time::Duration::from_secs(5),
    )
}

/// The `application_name`s of this database's sessions that start with `api-`.
async fn api_sessions(c: &Client) -> Vec<String> {
    c.query(
        "SELECT application_name FROM pg_stat_activity WHERE application_name LIKE 'api-%'
         ORDER BY application_name",
        &[],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| r.get(0))
    .collect()
}

async fn opened(db: &mut support::Db) -> i64 {
    at(&db.client, "2027-01-01T09:00").await;
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    open::open_account(&mut db.client, &v2(), SIM, &cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id
}

/// 30 concurrent deposits through the command API.
async fn thirty_deposits(app: &axum::Router, id: i64) {
    let sends = (0..30).map(|_| {
        let app = app.clone();
        async move {
            let body = json!({
                "txn_id": Uuid::now_v7(),
                "amount": "10.00",
                "value_date": "2027-01-01",
            });
            let req = Request::post(format!("/accounts/{id}/deposits"))
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap();
            app.oneshot(req).await.unwrap().status()
        }
    });
    let statuses = futures_join_all(sends).await;
    assert!(
        statuses.iter().all(|s| *s == StatusCode::ACCEPTED),
        "{statuses:?}"
    );
}

/// `join_all` without a dependency: spawn each and await them in order.
async fn futures_join_all<F>(fs: impl Iterator<Item = F>) -> Vec<F::Output>
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    let handles: Vec<_> = fs.map(tokio::spawn).collect();
    let mut out = Vec::new();
    for h in handles {
        out.push(h.await.unwrap());
    }
    out
}

#[tokio::test]
async fn three_connections_named_1_to_3_share_30_concurrent_submissions() {
    let mut db = support::start().await;
    let id = opened(&mut db).await;
    let api = api(&db.url, 3, false).await;
    let host = service::db::host();
    assert_eq!(
        api_sessions(&db.client).await,
        (1..=3)
            .map(|i| format!("api-{host}-{i}"))
            .collect::<Vec<_>>()
    );
    // each connection is handed out every third time: 10 of 30 each
    let mut per: HashMap<*const Client, usize> = HashMap::new();
    for _ in 0..30 {
        let (c, _) = api.next();
        *per.entry(c as *const Client).or_default() += 1;
    }
    assert_eq!(per.len(), 3);
    assert!(per.values().all(|n| *n == 10), "{per:?}");
    // 30 concurrent submissions finish with the 3 connections open, each pipelined
    let app = router(&api);
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        thirty_deposits(&app, id),
    )
    .await
    .expect("30 concurrent submissions finish");
    assert_eq!(queued(&db.client).await, 30);
    assert_eq!(api_sessions(&db.client).await.len(), 3);
}

#[tokio::test]
async fn one_connection_is_todays_behaviour_and_the_cache_works_with_three() {
    let mut db = support::start().await;
    let id = opened(&mut db).await;
    let one = api(&db.url, 1, false).await;
    let host = service::db::host();
    assert_eq!(api_sessions(&db.client).await, [format!("api-{host}-1")]);
    let (a, pa) = one.next();
    let (b, _) = one.next();
    assert!(std::ptr::eq(a, b));
    assert!(!pa.is_on());
    thirty_deposits(&router(&one), id).await;
    assert_eq!(queued(&db.client).await, 30);
    drop(one);

    // with the cache on, each connection has its own
    let three = api(&db.url, 3, true).await;
    thirty_deposits(&router(&three), id).await;
    assert_eq!(queued(&db.client).await, 60);
    for _ in 0..3 {
        let (_, p) = three.next();
        assert!(p.is_on());
        assert!(p.cached(intake::submit::OUTCOME_LOOKUP).is_some());
    }
}
