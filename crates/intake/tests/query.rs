//! The query router (account UI spec, D1 and T6): every route, its errors as `{problems}`, the
//! dry-run limit, and a lost connection replaced.
mod support;

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use intake::handler::LedgerHandler;
use intake::query::{ConnectQuery, QueryApi, query_router};
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use std::sync::Arc;
use support::{SIM, d, v2};
use tokio_postgres::{Client, NoTls};
use tower::ServiceExt;
use uuid::Uuid;

fn connector(url: &str) -> ConnectQuery {
    let url = url.to_string();
    Arc::new(move || {
        let url = url.clone();
        Box::pin(async move {
            let (c, conn) = tokio_postgres::connect(&url, NoTls)
                .await
                .map_err(|e| e.to_string())?;
            tokio::spawn(conn);
            c.batch_execute(
                "SET application_name = 'query'; SET default_transaction_read_only = on",
            )
            .await
            .map_err(|e| e.to_string())?;
            Ok(c)
        })
    })
}

fn router(url: &str, dry_runs: usize) -> Router {
    let handler = Arc::new(LedgerHandler {
        rt: v2(),
        clock: SIM,
    });
    query_router(QueryApi::with(handler, connector(url), dry_runs, 100))
}

async fn call(r: &Router, method: Method, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    let mut req = Request::builder().method(method).uri(uri);
    let body = match body {
        Some(b) => {
            req = req.header("content-type", "application/json");
            Body::from(b.to_string())
        }
        None => Body::empty(),
    };
    let res = r.clone().oneshot(req.body(body).unwrap()).await.unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn get(r: &Router, uri: &str) -> (StatusCode, Value) {
    call(r, Method::GET, uri, None).await
}

/// An account opened on 1 January 2027 with 1,000.00 deposited, the clock on 3 January.
async fn account(c: &mut Client) -> i64 {
    support::at(c, "2027-01-01T09:00").await;
    let rt = v2();
    let id = open::open_account(
        c,
        &rt,
        SIM,
        &OpenAccount {
            txn_id: Uuid::now_v7(),
            transit_id: 1,
        },
        Stamps::NONE,
    )
    .await
    .unwrap()
    .account_id;
    let cmd = Posting {
        txn_id: Uuid::now_v7(),
        account_id: id,
        kind: Kind::Deposit,
        amount: dec!(1000.00),
        value_date: d(2027, 1, 1),
        accepted_on: None,
    };
    commands::post(c, &rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap();
    support::at(c, "2027-01-03T09:00").await;
    id
}

fn has_problems(v: &Value) -> bool {
    v["problems"].as_array().is_some_and(|p| !p.is_empty())
}

#[tokio::test]
async fn every_route_answers_from_the_ledger() {
    let mut db = support::start().await;
    let id = account(&mut db.client).await;
    let r = router(&db.url, 2);

    let (s, p) = get(&r, "/product").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(p["product"]["name"], "everyday_savings");
    assert_eq!(p["request_window_days"], 5);

    let (s, page) = get(&r, "/accounts?limit=10").await;
    assert_eq!(s, StatusCode::OK, "{page}");
    assert_eq!(page["accounts"][0]["id"], id);
    assert_eq!(page["accounts"][0]["balance"]["name"], "balance");
    let (s, page) = get(&r, "/accounts?status=day_end_failed").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(page["accounts"], json!([]));

    let (s, a) = get(&r, &format!("/accounts/{id}")).await;
    assert_eq!(s, StatusCode::OK, "{a}");
    assert_eq!(a["business_date"], "2027-01-03");
    assert_eq!(a["state"]["positions"][0]["amount"], "1000");

    let (s, ps) = get(&r, &format!("/accounts/{id}/postings?limit=5")).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(ps["postings"][0]["transaction_type"], "deposit");

    let body = json!({"txn_id": Uuid::now_v7(), "amount": "250.00", "value_date": "2027-01-02"});
    let (s, pv) = call(
        &r,
        Method::POST,
        &format!("/accounts/{id}/deposits/preview"),
        Some(body),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{pv}");
    assert_eq!(pv["outcome"]["status"], "accepted");
    assert_eq!(pv["rolled"].as_array().unwrap().len(), 2);
    let body = json!({"txn_id": Uuid::now_v7(), "amount": "5000.00", "value_date": "2027-01-03"});
    let (s, pv) = call(
        &r,
        Method::POST,
        &format!("/accounts/{id}/withdrawals/preview"),
        Some(body),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{pv}");
    assert_eq!(pv["outcome"]["reason"], "insufficient_funds");

    let (s, f) = get(&r, &format!("/accounts/{id}/forecast?to=2027-02-02")).await;
    assert_eq!(s, StatusCode::OK, "{f}");
    assert_eq!(f["days"].as_array().unwrap().len(), 32);

    // the account is as it was: nothing above wrote
    let version: i64 = db
        .client
        .query_one("SELECT version FROM account WHERE id = $1", &[&id])
        .await
        .unwrap()
        .get(0);
    assert_eq!(version, a["version"].as_i64().unwrap());
}

#[tokio::test]
async fn errors_are_problems_with_the_right_status() {
    let mut db = support::start().await;
    let id = account(&mut db.client).await;
    let v1: i64 = db
        .client
        .query_one(
            "INSERT INTO account (transit_id, product, product_version, opened_on, open_day,
                                  engine_state, pending, version)
             SELECT transit_id, product, 1, opened_on, open_day, engine_state, pending, version
             FROM account WHERE id = $1 RETURNING id",
            &[&id],
        )
        .await
        .unwrap()
        .get(0);
    let r = router(&db.url, 2);
    let preview = |account: i64, amount: &str| {
        (
            format!("/accounts/{account}/deposits/preview"),
            json!({"txn_id": Uuid::now_v7(), "amount": amount, "value_date": "2027-01-03"}),
        )
    };
    let cases: Vec<(Method, String, Option<Value>, StatusCode)> = vec![
        (
            Method::GET,
            "/accounts/999999".into(),
            None,
            StatusCode::NOT_FOUND,
        ),
        (
            Method::GET,
            "/accounts/abc".into(),
            None,
            StatusCode::BAD_REQUEST,
        ),
        (
            Method::GET,
            "/accounts/0".into(),
            None,
            StatusCode::BAD_REQUEST,
        ),
        (
            Method::GET,
            "/accounts?limit=0".into(),
            None,
            StatusCode::BAD_REQUEST,
        ),
        (
            Method::GET,
            "/accounts?status=closed".into(),
            None,
            StatusCode::BAD_REQUEST,
        ),
        (
            Method::GET,
            "/accounts?colour=red".into(),
            None,
            StatusCode::BAD_REQUEST,
        ),
        (Method::GET, "/nowhere".into(), None, StatusCode::NOT_FOUND),
        (
            Method::DELETE,
            "/accounts".into(),
            None,
            StatusCode::METHOD_NOT_ALLOWED,
        ),
        (
            Method::POST,
            "/accounts/1/deposits".into(),
            Some(json!({})),
            StatusCode::NOT_FOUND,
        ),
        (
            Method::GET,
            format!("/accounts/{id}/forecast?to=nope"),
            None,
            StatusCode::BAD_REQUEST,
        ),
        (
            Method::GET,
            format!("/accounts/{id}/forecast?to=2029-01-01"),
            None,
            StatusCode::BAD_REQUEST,
        ),
        (
            Method::GET,
            format!("/accounts/{v1}/forecast?to=2027-01-05"),
            None,
            StatusCode::CONFLICT,
        ),
        (
            Method::GET,
            "/accounts/999999/postings".into(),
            None,
            StatusCode::NOT_FOUND,
        ),
    ];
    for (method, uri, body, want) in cases {
        let (s, v) = call(&r, method.clone(), &uri, body).await;
        assert_eq!(s, want, "{method} {uri}: {v}");
        assert!(has_problems(&v), "{method} {uri}: {v}");
    }
    // the commit's own checks: a malformed amount is 400 before anything is read
    for amount in ["0", "1.234", "1e2", "-5"] {
        let (uri, body) = preview(id, amount);
        let (s, v) = call(&r, Method::POST, &uri, Some(body)).await;
        assert_eq!(s, StatusCode::BAD_REQUEST, "{amount}: {v}");
        assert!(has_problems(&v), "{amount}: {v}");
    }
    let (uri, body) = preview(v1, "1.00");
    let (s, v) = call(&r, Method::POST, &uri, Some(body)).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    // a v1 account is listed, unnamed
    let (_, a) = get(&r, &format!("/accounts/{v1}")).await;
    assert_eq!(a["matches"], false);
    assert_eq!(a["state"]["positions"][0]["name"], "p0");
}

#[tokio::test]
async fn a_dry_run_waits_for_a_permit_then_is_refused() {
    let mut db = support::start().await;
    let id = account(&mut db.client).await;
    let r = router(&db.url, 0);
    let (s, v) = get(&r, &format!("/accounts/{id}/forecast?to=2027-01-10")).await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE, "{v}");
    assert!(has_problems(&v));
    assert!(
        v["problems"][0].as_str().unwrap().starts_with("0 previews"),
        "{v}"
    );
    // the views need no permit
    assert_eq!(get(&r, "/accounts").await.0, StatusCode::OK);
}

#[tokio::test]
async fn a_lost_query_connection_is_replaced() {
    let mut db = support::start().await;
    let id = account(&mut db.client).await;
    let r = router(&db.url, 2);
    assert_eq!(get(&r, &format!("/accounts/{id}")).await.0, StatusCode::OK);
    db.client
        .execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'query'",
            &[],
        )
        .await
        .unwrap();
    let mut answers = Vec::new();
    for _ in 0..3 {
        answers.push(get(&r, &format!("/accounts/{id}")).await.0);
    }
    assert_eq!(answers.last(), Some(&StatusCode::OK), "{answers:?}");
}

/// A database that cannot be reached is a 503 with problems, not a conflict: a retry may work.
#[tokio::test]
async fn an_unreachable_database_answers_503() {
    let r = router("postgres://postgres:postgres@127.0.0.1:9/postgres", 2);
    let (s, v) = get(&r, "/accounts").await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE, "{v}");
    assert!(has_problems(&v), "{v}");
}
