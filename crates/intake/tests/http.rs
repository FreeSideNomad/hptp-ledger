mod support;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use intake::db;
use intake::handler::LedgerHandler;
use intake::http::{Api, command_router, operator_router};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use reliable_command::worker;
use serde_json::{Value, json};
use std::sync::Arc;
use support::{SIM, at, queued, v2};
use tower::ServiceExt;
use uuid::Uuid;

async fn api(url: &str) -> Api {
    Api::new(
        vec![ledger::db::connect(url).await.unwrap()],
        false,
        ledger::db::connect(url).await.unwrap(),
        Arc::new(LedgerHandler {
            rt: v2(),
            clock: SIM,
        }),
    )
}

/// The command API.
async fn app(url: &str) -> axum::Router {
    command_router(api(url).await)
}

/// The operator API.
async fn ops(url: &str) -> axum::Router {
    operator_router(api(url).await)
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

async fn queued_kinds(c: &tokio_postgres::Client) -> Vec<String> {
    c.query(
        "SELECT message->>'kind' FROM pgmq.q_ledger_commands ORDER BY msg_id",
        &[],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| r.get(0))
    .collect()
}

async fn call(app: &axum::Router, method: &str, uri: &str, body: &str) -> (StatusCode, Value) {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, json)
}

#[tokio::test]
async fn well_formed_deposits_and_withdrawals_are_accepted_and_queued() {
    let mut db = support::start().await;
    let id = opened(&mut db).await;
    let app = app(&db.url).await;
    let txn = Uuid::now_v7();
    let body = json!({ "txn_id": txn, "amount": "10.00", "value_date": "2027-01-01" });
    let (status, json) = call(
        &app,
        "POST",
        &format!("/accounts/{id}/deposits"),
        &body.to_string(),
    )
    .await;
    assert_eq!(
        (status, json),
        (StatusCode::ACCEPTED, json!({ "txn_id": txn }))
    );
    let body = json!({
        "txn_id": Uuid::now_v7(),
        "amount": "4.00",
        "value_date": "2027-01-01"
    });
    let (status, _) = call(
        &app,
        "POST",
        &format!("/accounts/{id}/withdrawals"),
        &body.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(queued_kinds(&db.client).await, ["deposit", "withdrawal"]);
    let accepted_on: String = db
        .client
        .query_one(
            "SELECT message->>'accepted_on' FROM pgmq.q_ledger_commands WHERE message->>'kind' = 'withdrawal'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(accepted_on, "2027-01-01");
}

#[tokio::test]
async fn a_txn_id_that_ran_as_another_command_is_a_conflict() {
    let mut db = support::start().await;
    let id = opened(&mut db).await;
    let app = app(&db.url).await;
    let txn = Uuid::now_v7();
    let body = json!({ "txn_id": txn, "amount": "10.00", "value_date": "2027-01-01" });
    call(
        &app,
        "POST",
        &format!("/accounts/{id}/deposits"),
        &body.to_string(),
    )
    .await;
    let h = LedgerHandler {
        rt: v2(),
        clock: SIM,
    };
    while worker::run_once(&mut db.client, &db::queue(), &h, &worker::Config::default())
        .await
        .unwrap()
    {}
    let (status, json) = call(
        &app,
        "POST",
        &format!("/accounts/{id}/withdrawals"),
        &body.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(
        json["problems"][0]
            .as_str()
            .unwrap()
            .contains(&txn.to_string())
    );
}

#[tokio::test]
async fn a_malformed_or_out_of_range_command_is_a_bad_request() {
    let db = support::start().await;
    let app = app(&db.url).await;
    let txn = Uuid::now_v7();
    for body in [
        "not json".to_string(),
        json!({ "txn_id": txn, "amount": "10.00" }).to_string(),
        json!({ "txn_id": txn, "amount": "10.00", "value_date": "2027-02-30" }).to_string(),
        json!({ "txn_id": txn, "amount": "10.00", "value_date": "2027-01-01", "extra": 1 })
            .to_string(),
        json!({ "txn_id": txn, "amount": "10.001", "value_date": "2027-01-01" }).to_string(),
        json!({ "txn_id": txn, "amount": "-5", "value_date": "2027-01-01" }).to_string(),
        json!({ "txn_id": txn, "amount": "10.000", "value_date": "2027-01-01" }).to_string(),
        // the accepted day is the intake's
        json!({ "txn_id": txn, "amount": "10.00", "value_date": "2027-01-01", "accepted_on": "2027-01-01" }).to_string(),
        // 29 significant digits: Decimal would round it to 10^27
        json!({ "txn_id": txn, "amount": "999999999999999999999999999.99", "value_date": "2027-01-01" }).to_string(),
        // forms Decimal would take and round
        json!({ "txn_id": txn, "amount": "1.0000000000000000000000000000001", "value_date": "2027-01-01" }).to_string(),
        json!({ "txn_id": txn, "amount": "1e2", "value_date": "2027-01-01" }).to_string(),
        json!({ "txn_id": txn, "amount": "1_000.00", "value_date": "2027-01-01" }).to_string(),
        json!({ "txn_id": txn, "amount": "10.", "value_date": "2027-01-01" }).to_string(),
        json!({ "txn_id": txn, "amount": ".5", "value_date": "2027-01-01" }).to_string(),
        // a JSON number would pass through a binary float
        r#"{"txn_id": "01a24cbc-3dda-7005-a547-c066ad053836", "amount": 1234567890123456.78, "value_date": "2027-01-01"}"#.to_string(),
        json!({ "txn_id": txn, "amount": 10, "value_date": "2027-01-01" }).to_string(),
    ] {
        let (status, json) = call(&app, "POST", "/accounts/1/deposits", &body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(
            json["problems"].as_array().is_some_and(|p| !p.is_empty()),
            "{body}"
        );
    }
    // a malformed account id is a bad request too, with problems
    let body = json!({ "txn_id": txn, "amount": "1.00", "value_date": "2027-01-01" }).to_string();
    for uri in [
        "/accounts/abc/deposits",
        "/accounts/99999999999999999999/withdrawals",
    ] {
        let (status, json) = call(&app, "POST", uri, &body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
        assert!(
            json["problems"].as_array().is_some_and(|p| !p.is_empty()),
            "{uri}"
        );
    }
    assert_eq!(queued(&db.client).await, 0);
}

#[tokio::test]
async fn an_unknown_account_or_transit_is_not_found() {
    let db = support::start().await;
    let app = app(&db.url).await;
    let body = json!({ "txn_id": Uuid::now_v7(), "amount": "1.00", "value_date": "2027-01-01" });
    let (status, _) = call(&app, "POST", "/accounts/99/deposits", &body.to_string()).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let open = json!({ "txn_id": Uuid::now_v7(), "transit_id": 9 });
    let (status, _) = call(&app, "POST", "/accounts", &open.to_string()).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let open = json!({ "txn_id": Uuid::now_v7(), "transit_id": 1 });
    let (status, _) = call(&app, "POST", "/accounts", &open.to_string()).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(queued(&db.client).await, 1);
}

#[tokio::test]
async fn operators_list_retry_and_cancel_tsq_entries() {
    let mut db = support::start().await;
    let app = ops(&db.url).await;
    // the two APIs are apart: clients cannot reach the TSQ, operators cannot send commands
    let commands = self::app(&db.url).await;
    assert_eq!(
        call(&commands, "GET", "/tsq", "").await.0,
        StatusCode::NOT_FOUND
    );
    let open = json!({ "txn_id": Uuid::now_v7(), "transit_id": 1 }).to_string();
    assert_eq!(
        call(&app, "POST", "/accounts", &open).await.0,
        StatusCode::NOT_FOUND
    );
    // two malformed messages in two groups: both parked
    for group in ["account:7", "account:8"] {
        let body = json!({ "command": "teleport", "group": group });
        db::queue().send(&db.client, &body, group).await.unwrap();
    }
    let h = LedgerHandler {
        rt: v2(),
        clock: SIM,
    };
    while worker::run_once(&mut db.client, &db::queue(), &h, &worker::Config::default())
        .await
        .unwrap()
    {}
    let (status, json) = call(&app, "GET", "/tsq", "").await;
    assert_eq!(status, StatusCode::OK);
    let items = json.as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["fifo_group"], "account:7");
    assert!(items[0]["failed_at"].as_str().unwrap().ends_with('Z'));
    let (a, b) = (
        items[0]["id"].as_i64().unwrap(),
        items[1]["id"].as_i64().unwrap(),
    );

    let (status, _) = call(&app, "POST", &format!("/tsq/{a}/retry"), "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let (status, _) = call(&app, "POST", &format!("/tsq/{a}/retry"), "").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, json) = call(&app, "POST", "/tsq/x/retry", "").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(json["problems"].is_array());
    let (status, _) = call(
        &app,
        "POST",
        &format!("/tsq/{b}/cancel"),
        r#"{"note":"junk"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = call(
        &app,
        "POST",
        &format!("/tsq/{b}/cancel"),
        r#"{"note":"junk"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, json) = call(&app, "GET", "/tsq", "").await;
    assert_eq!((status, json), (StatusCode::OK, json!([])));
    // the retried message is waiting to run again; the cancelled one is gone
    assert_eq!(queued(&db.client).await, 1);
}

#[tokio::test]
async fn a_clock_that_cannot_be_read_is_a_clock_error_not_a_database_error() {
    let mut db = support::start().await;
    let id = opened(&mut db).await;
    let app = app(&db.url).await;
    db.client
        .execute("UPDATE platform_clock SET instant = NULL", &[])
        .await
        .unwrap();
    let body = json!({ "txn_id": Uuid::now_v7(), "amount": "1.00", "value_date": "2027-01-01" });
    let (status, json) = call(
        &app,
        "POST",
        &format!("/accounts/{id}/deposits"),
        &body.to_string(),
    )
    .await;
    assert_eq!(
        (status, json),
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            json!({ "problems": ["clock or time zone error"] })
        )
    );
}

#[tokio::test]
async fn an_amount_of_29_significant_digits_is_refused_naming_the_cap() {
    let db = support::start().await;
    let app = app(&db.url).await;
    let body = json!({
        "txn_id": Uuid::now_v7(),
        "amount": "999999999999999999999999999.99",
        "value_date": "2027-01-01"
    });
    let (status, json) = call(&app, "POST", "/accounts/1/deposits", &body.to_string()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        json.to_string().contains("at most 28 significant digits"),
        "{json}"
    );
}

/// `API_DB_CONNECTIONS`: submissions are handed to the connections round-robin, so 30 over 3
/// connections are 10 each, from any number of threads.
#[test]
fn the_round_robin_spreads_submissions_evenly() {
    use intake::http::round_robin;
    use std::sync::atomic::AtomicUsize;
    let next = AtomicUsize::new(0);
    let mut counts = [0usize; 3];
    for _ in 0..30 {
        counts[round_robin(&next, 3)] += 1;
    }
    assert_eq!(counts, [10, 10, 10]);
    // one connection: always the first (API_DB_CONNECTIONS=1, today's behaviour)
    let one = AtomicUsize::new(0);
    assert!((0..10).all(|_| round_robin(&one, 1) == 0));
    // concurrent callers
    let next = Arc::new(AtomicUsize::new(0));
    let picks: Vec<usize> = std::thread::scope(|s| {
        let handles: Vec<_> = (0..6)
            .map(|_| {
                let next = next.clone();
                s.spawn(move || (0..5).map(|_| round_robin(&next, 3)).collect::<Vec<_>>())
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect()
    });
    let mut counts = [0usize; 3];
    for i in picks {
        counts[i] += 1;
    }
    assert_eq!(counts, [10, 10, 10]);
}
