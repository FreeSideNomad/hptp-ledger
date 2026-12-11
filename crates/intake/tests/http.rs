//! The command API over the direct path: parse and check a command, decide it in the request,
//! answer what the ledger decided.
mod support;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use intake::direct::DirectPath;
use intake::handler::LedgerHandler;
use intake::http::command_router;
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;
use support::{SIM, at, v2};
use tower::ServiceExt;
use uuid::Uuid;

/// The direct path over a pool of one connection.
async fn path(url: &str) -> DirectPath {
    let url_ = url.to_string();
    let connect: intake::direct::Connect = Arc::new(move |_| {
        let url = url_.clone();
        Box::pin(async move { ledger::db::connect(&url).await.map_err(|e| e.to_string()) })
    });
    let pool = intake::direct::Pool::open(1, false, Duration::from_secs(1), connect)
        .await
        .unwrap();
    DirectPath::new(
        pool,
        Arc::new(LedgerHandler {
            rt: v2(),
            clock: SIM,
        }),
    )
}

/// The command API over the direct path, with `deadline`.
async fn app_with(url: &str, deadline: Duration) -> axum::Router {
    command_router(Arc::new(path(url).await), deadline)
}

/// The command API over the direct path.
async fn app(url: &str) -> axum::Router {
    app_with(url, Duration::from_secs(5)).await
}

/// Commands decided: `command_outcome` rows.
async fn outcomes(c: &tokio_postgres::Client) -> i64 {
    c.query_one("SELECT count(*) FROM command_outcome", &[])
        .await
        .unwrap()
        .get(0)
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

async fn call(app: &axum::Router, method: &str, uri: &str, body: &str) -> (StatusCode, Value) {
    let (status, _, json) = call_full(app, method, uri, body).await;
    (status, json)
}

async fn call_full(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: &str,
) -> (StatusCode, axum::http::HeaderMap, Value) {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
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

#[tokio::test]
async fn a_txn_id_that_ran_as_another_command_is_a_conflict() {
    let mut db = support::start().await;
    let id = opened(&mut db).await;
    let app = app(&db.url).await;
    let txn = Uuid::now_v7();
    let body = json!({ "txn_id": txn, "amount": "10.00", "value_date": "2027-01-01" });
    let (status, _) = call(
        &app,
        "POST",
        &format!("/accounts/{id}/deposits"),
        &body.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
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
    assert_eq!(outcomes(&db.client).await, 0);
}

#[tokio::test]
async fn an_unknown_account_or_transit_is_not_found() {
    let db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let app = app(&db.url).await;
    let body = json!({ "txn_id": Uuid::now_v7(), "amount": "1.00", "value_date": "2027-01-01" });
    let (status, _) = call(&app, "POST", "/accounts/99/deposits", &body.to_string()).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let open = json!({ "txn_id": Uuid::now_v7(), "transit_id": 9 });
    let (status, _) = call(&app, "POST", "/accounts", &open.to_string()).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let open = json!({ "txn_id": Uuid::now_v7(), "transit_id": 1 });
    let (status, _) = call(&app, "POST", "/accounts", &open.to_string()).await;
    assert_eq!(status, StatusCode::CREATED);
}

/// A resend of a command that ran is answered from its stored outcome, as the ledger would
/// answer it: the same status and the same bytes, now or later.
#[tokio::test]
async fn a_resend_of_a_command_that_ran_gets_its_stored_answer() {
    let mut db = support::start().await;
    let id = opened(&mut db).await;
    let app = app(&db.url).await;
    let txn = Uuid::now_v7();
    let body = json!({ "txn_id": txn, "amount": "10.00", "value_date": "2027-01-01" }).to_string();
    let uri = format!("/accounts/{id}/deposits");
    let (status, json) = call(&app, "POST", &uri, &body).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["status"], "accepted");
    assert_eq!(json["txn_id"], json!(txn));
    let decided = outcomes(&db.client).await;
    // 10.0 is 10.00: the same command, the same answer, a day later
    at(&db.client, "2027-01-02T09:00").await;
    let again = json!({ "txn_id": txn, "amount": "10.0", "value_date": "2027-01-01" });
    let (status2, json2) = call(&app, "POST", &uri, &again.to_string()).await;
    assert_eq!((status2, &json2), (status, &json));
    assert_eq!(outcomes(&db.client).await, decided);
    // a reused txn_id is a conflict even for an account that does not exist
    let (status, json) = call(&app, "POST", "/accounts/9999/withdrawals", &body).await;
    assert_eq!(
        (status, json["status"].as_str()),
        (StatusCode::CONFLICT, Some("txn_id_conflict"))
    );
}

/// An opening that ran is answered `201` with its `Location`, again on a resend.
#[tokio::test]
async fn a_resend_of_an_opening_that_ran_is_201_with_its_location() {
    let db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let app = app(&db.url).await;
    let txn = Uuid::now_v7();
    let body = json!({ "txn_id": txn, "transit_id": 1 }).to_string();
    let first = call_full(&app, "POST", "/accounts", &body).await;
    assert_eq!(first.0, StatusCode::CREATED);
    let (status, headers, json) = call_full(&app, "POST", "/accounts", &body).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(json, first.2);
    let account_id = json["account_id"].as_i64().unwrap();
    assert_eq!(
        headers["location"],
        format!("/accounts/{account_id}").as_str()
    );
    assert_eq!(
        json,
        json!({ "txn_id": txn, "status": "opened", "account_id": account_id, "opened_on": "2027-01-01" })
    );
}

#[tokio::test]
async fn an_unknown_route_or_method_is_a_json_404_or_405() {
    let db = support::start().await;
    let app = app(&db.url).await;
    let (status, json) = call(&app, "GET", "/nope", "").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(
        json["problems"].as_array().is_some_and(|p| !p.is_empty()),
        "{json}"
    );
    let (status, json) = call(&app, "PUT", "/accounts", "{}").await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert!(
        json["problems"].as_array().is_some_and(|p| !p.is_empty()),
        "{json}"
    );
}

/// The deadline covers the whole request: a command that waits past it on its account's row
/// (another session holds it `FOR UPDATE`) is answered `unknown`.
#[tokio::test]
async fn a_command_slower_than_the_deadline_is_answered_unknown() {
    let mut db = support::start().await;
    let id = opened(&mut db).await;
    let app = app_with(&db.url, Duration::from_millis(200)).await;
    let mut holder = ledger::db::connect(&db.url).await.unwrap();
    let tx = holder.transaction().await.unwrap();
    tx.execute("SELECT 1 FROM account WHERE id = $1 FOR UPDATE", &[&id])
        .await
        .unwrap();
    let txn = Uuid::now_v7();
    let body = json!({ "txn_id": txn, "amount": "1.00", "value_date": "2027-01-01" }).to_string();
    let t0 = std::time::Instant::now();
    let (status, headers, json) =
        call_full(&app, "POST", &format!("/accounts/{id}/deposits"), &body).await;
    assert!(t0.elapsed() < Duration::from_secs(2), "{:?}", t0.elapsed());
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers["retry-after"], "1");
    assert_eq!(
        (json["status"].as_str(), &json["txn_id"]),
        (Some("unknown"), &json!(txn))
    );
    tx.rollback().await.unwrap();
}

/// A command with problems is answered `400` without being decided (no `command_outcome`), and
/// every `400` is counted under `hptp_api_commands_total{kind,status="invalid"}`.
#[tokio::test]
async fn a_command_with_problems_is_never_run_and_every_answer_is_counted() {
    let (recorder, handle) = telemetry::recorder(&[]);
    let _guard = metrics::set_default_local_recorder(&recorder);
    let mut db = support::start().await;
    let id = opened(&mut db).await;
    let app = app(&db.url).await;
    let before = outcomes(&db.client).await;
    let zero = json!({ "txn_id": Uuid::now_v7(), "amount": "0", "value_date": "2027-01-01" });
    let (status, json) = call(
        &app,
        "POST",
        &format!("/accounts/{id}/deposits"),
        &zero.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json["txn_id"], zero["txn_id"]);
    assert!(json["problems"].as_array().is_some_and(|p| !p.is_empty()));
    let nil = json!({ "txn_id": Uuid::nil(), "amount": "1.00", "value_date": "2027-01-01" });
    let (status, _) = call(
        &app,
        "POST",
        &format!("/accounts/{id}/withdrawals"),
        &nil.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(outcomes(&db.client).await, before);
    let text = handle.render();
    for series in [
        "hptp_api_commands_total{kind=\"deposit\",status=\"invalid\"} 1",
        "hptp_api_commands_total{kind=\"withdrawal\",status=\"invalid\"} 1",
        "hptp_intake_requests_total{status=\"400\"} 2",
    ] {
        assert!(text.contains(series), "missing {series} in:\n{text}");
    }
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
