//! `API_DB_CONNECTIONS` on mechanism A: the api's pool holds N named connections, each with the
//! transaction settings and its own statement cache, and each serves one request at a time.
mod support;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use intake::direct::{DirectPath, Pool};
use intake::handler::LedgerHandler;
use intake::http::{Api, command_router};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use support::{SIM, at, v2};
use tokio_postgres::Client;
use tower::ServiceExt;
use uuid::Uuid;

async fn pool(url: &str, n: usize, prepared: bool) -> Pool {
    Pool::open(
        n,
        prepared,
        Duration::from_secs(1),
        service::app::pool_connect(url, 20),
    )
    .await
    .unwrap()
}

/// The command API on A's path over `pool`.
async fn router(url: &str, pool: &Pool) -> axum::Router {
    let handler = Arc::new(LedgerHandler {
        rt: v2(),
        clock: SIM,
    });
    let api = Api::new(
        pool.clone(),
        service::db::operator(url).await.unwrap(),
        handler.clone(),
    );
    command_router(
        api,
        Arc::new(DirectPath::new(pool.clone(), handler)),
        Duration::from_secs(5),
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

/// 30 concurrent deposits through the command API, to `accounts` in turn: each decided.
async fn thirty_deposits(app: &axum::Router, accounts: &[i64]) {
    let sends: Vec<_> = (0..30)
        .map(|i| {
            let app = app.clone();
            let id = accounts[i % accounts.len()];
            tokio::spawn(async move {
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
            })
        })
        .collect();
    for s in sends {
        assert_eq!(s.await.unwrap(), StatusCode::OK);
    }
}

async fn decided(c: &Client) -> i64 {
    c.query_one("SELECT count(*) FROM command_outcome", &[])
        .await
        .unwrap()
        .get(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_connections_named_1_to_3_decide_30_concurrent_deposits() {
    let mut db = support::start().await;
    let mut accounts = Vec::new();
    for _ in 0..3 {
        accounts.push(opened(&mut db).await);
    }
    let pool = pool(&db.url, 3, false).await;
    let host = service::db::host();
    assert_eq!(
        api_sessions(&db.client).await,
        (1..=3)
            .map(|i| format!("api-{host}-{i}"))
            .collect::<Vec<_>>()
    );
    // each lease holds its own slot: three at once, a fourth waits
    let leases = [
        pool.get(None).await,
        pool.get(None).await,
        pool.get(None).await,
    ];
    let mut slots: Vec<usize> = leases.iter().map(|l| l.slot()).collect();
    slots.sort();
    assert_eq!(slots, [0, 1, 2]);
    assert_eq!(pool.free(), 0);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), pool.get(None))
            .await
            .is_err()
    );
    // the transaction settings, and no lock_timeout
    for l in &leases {
        let show = |name: &'static str| async move {
            l.client()
                .query_one(&format!("SHOW {name}"), &[])
                .await
                .unwrap()
                .get::<_, String>(0)
        };
        assert_eq!(show("statement_timeout").await, "20s");
        assert_eq!(show("idle_in_transaction_session_timeout").await, "20s");
        assert_eq!(show("lock_timeout").await, "0");
    }
    // given back unended, each rolls back first, then is free again
    drop(leases);
    support::concurrency::within(Duration::from_secs(5), "the slots free", || async {
        (pool.free() == 3).then_some(())
    })
    .await;

    let before = decided(&db.client).await;
    let app = router(&db.url, &pool).await;
    tokio::time::timeout(Duration::from_secs(30), thirty_deposits(&app, &accounts))
        .await
        .expect("30 concurrent deposits finish");
    assert_eq!(decided(&db.client).await - before, 30);
    assert_eq!(api_sessions(&db.client).await.len(), 3);
    assert_eq!(pool.free(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_connection_has_its_own_statement_cache() {
    let mut db = support::start().await;
    let id = opened(&mut db).await;
    let off = pool(&db.url, 1, false).await;
    assert!(!off.get(None).await.prepared().is_on());
    drop(off);

    let three = pool(&db.url, 3, true).await;
    let app = router(&db.url, &three).await;
    thirty_deposits(&app, &[id]).await;
    let leases = [
        three.get(None).await,
        three.get(None).await,
        three.get(None).await,
    ];
    let mut warm = 0;
    for l in &leases {
        assert!(l.prepared().is_on());
        if l.prepared()
            .cached("SELECT command, outcome FROM command_outcome WHERE txn_id = $1")
            .is_some()
        {
            warm += 1;
        }
    }
    assert!(
        warm >= 1,
        "a slot that decided commands caches their statements"
    );
}
