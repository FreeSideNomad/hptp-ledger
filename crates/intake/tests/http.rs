mod support;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use intake::answer::Answer;
use intake::command::Command;
use intake::db;
use intake::handler::LedgerHandler;
use intake::http::{Api, CommandPath, QueuePath, command_router, operator_router};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use reliable_command::worker;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;
use support::{SIM, at, queued, v2};
use tower::ServiceExt;
use uuid::Uuid;

async fn api(url: &str) -> Api {
    let url_ = url.to_string();
    let connect: intake::direct::Connect = Arc::new(move |_| {
        let url = url_.clone();
        Box::pin(async move { ledger::db::connect(&url).await.map_err(|e| e.to_string()) })
    });
    let pool = intake::direct::Pool::open(1, false, Duration::from_secs(1), connect)
        .await
        .unwrap();
    Api::new(
        pool,
        ledger::db::connect(url).await.unwrap(),
        Arc::new(LedgerHandler {
            rt: v2(),
            clock: SIM,
        }),
    )
}

/// The command API, on the base's queueing path.
async fn app(url: &str) -> axum::Router {
    let api = api(url).await;
    command_router(
        api.clone(),
        Arc::new(QueuePath::new(api)),
        Duration::from_secs(5),
    )
}

/// A path that must not be reached.
struct Never;

impl CommandPath for Never {
    async fn run(&self, cmd: Command) -> Answer {
        panic!("run was called for {cmd:?}")
    }
}

/// A path that takes this long to answer.
struct Slow(Duration);

impl CommandPath for Slow {
    async fn run(&self, cmd: Command) -> Answer {
        tokio::time::sleep(self.0).await;
        intake::answer::deadline_passed(&cmd)
    }
}

/// The command API over `path`, with `deadline`.
async fn app_with<P: CommandPath>(url: &str, path: P, deadline: Duration) -> axum::Router {
    command_router(api(url).await, Arc::new(path), deadline)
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
    // queued without an accepted day: the one that decides it sets it
    let accepted_on: Option<String> = db
        .client
        .query_one(
            "SELECT message->>'accepted_on' FROM pgmq.q_ledger_commands WHERE message->>'kind' = 'withdrawal'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(accepted_on, None);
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

/// A resend of a command that ran is answered from its stored outcome, as the ledger would
/// answer it: the same status and the same bytes, now or later, and nothing is queued.
#[tokio::test]
async fn a_resend_of_a_command_that_ran_gets_its_stored_answer() {
    let mut db = support::start().await;
    let id = opened(&mut db).await;
    let app = app(&db.url).await;
    let txn = Uuid::now_v7();
    let body = json!({ "txn_id": txn, "amount": "10.00", "value_date": "2027-01-01" }).to_string();
    let uri = format!("/accounts/{id}/deposits");
    assert_eq!(
        call(&app, "POST", &uri, &body).await.0,
        StatusCode::ACCEPTED
    );
    let h = LedgerHandler {
        rt: v2(),
        clock: SIM,
    };
    while worker::run_once(&mut db.client, &db::queue(), &h, &worker::Config::default())
        .await
        .unwrap()
    {}
    let (status, json) = call(&app, "POST", &uri, &body).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["status"], "accepted");
    assert_eq!(json["txn_id"], json!(txn));
    // 10.0 is 10.00: the same command, the same answer, a day later
    at(&db.client, "2027-01-02T09:00").await;
    let again = json!({ "txn_id": txn, "amount": "10.0", "value_date": "2027-01-01" });
    let (status2, json2) = call(&app, "POST", &uri, &again.to_string()).await;
    assert_eq!((status2, &json2), (status, &json));
    assert_eq!(queued(&db.client).await, 0);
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
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let app = app(&db.url).await;
    let txn = Uuid::now_v7();
    let body = json!({ "txn_id": txn, "transit_id": 1 }).to_string();
    assert_eq!(
        call(&app, "POST", "/accounts", &body).await.0,
        StatusCode::ACCEPTED
    );
    let h = LedgerHandler {
        rt: v2(),
        clock: SIM,
    };
    while worker::run_once(&mut db.client, &db::queue(), &h, &worker::Config::default())
        .await
        .unwrap()
    {}
    let (status, headers, json) = call_full(&app, "POST", "/accounts", &body).await;
    assert_eq!(status, StatusCode::CREATED);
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

/// The deadline covers the whole request: a path that is slower than it is answered `unknown`.
#[tokio::test]
async fn a_path_slower_than_the_deadline_is_answered_unknown() {
    let db = support::start().await;
    let app = app_with(
        &db.url,
        Slow(Duration::from_millis(500)),
        Duration::from_millis(100),
    )
    .await;
    let txn = Uuid::now_v7();
    let body = json!({ "txn_id": txn, "amount": "1.00", "value_date": "2027-01-01" }).to_string();
    let t0 = std::time::Instant::now();
    let (status, headers, json) = call_full(&app, "POST", "/accounts/1/deposits", &body).await;
    assert!(
        t0.elapsed() < Duration::from_millis(400),
        "{:?}",
        t0.elapsed()
    );
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers["retry-after"], "1");
    assert_eq!(
        (json["status"].as_str(), &json["txn_id"]),
        (Some("unknown"), &json!(txn))
    );
}

/// The base's path gives its lease back as it is only once its statements have finished: one
/// cut short by the deadline still runs on its connection, which is not handed to the next
/// request until it ends (review M6).
#[tokio::test]
async fn a_statement_cut_short_keeps_its_connection_until_it_ends() {
    let mut db = support::start().await;
    let id = opened(&mut db).await;
    let api = api(&db.url).await;
    let app = command_router(
        api.clone(),
        Arc::new(QueuePath::new(api.clone())),
        Duration::from_millis(300),
    );
    // a second session holds the queue's table, so the send waits on it
    let mut holder = ledger::db::connect(&db.url).await.unwrap();
    let tx = holder.transaction().await.unwrap();
    tx.batch_execute("LOCK TABLE pgmq.q_ledger_commands IN ACCESS EXCLUSIVE MODE")
        .await
        .unwrap();
    let body = json!({ "txn_id": Uuid::now_v7(), "amount": "1.00", "value_date": "2027-01-01" });
    let (status, _) = call(
        &app,
        "POST",
        &format!("/accounts/{id}/deposits"),
        &body.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        api.pool.free(),
        0,
        "the cut statement's connection was given back"
    );
    tx.commit().await.unwrap();
    let t0 = std::time::Instant::now();
    while api.pool.free() == 0 {
        assert!(
            t0.elapsed() < Duration::from_secs(10),
            "the connection never came back"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let body = json!({ "txn_id": Uuid::now_v7(), "amount": "1.00", "value_date": "2027-01-01" });
    let (status, _) = call(
        &app,
        "POST",
        &format!("/accounts/{id}/deposits"),
        &body.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
}

/// A command with problems is answered `400` before the path is called, and the `400` and
/// the `unknown` are counted under `hptp_api_commands_total{kind,status}`.
#[tokio::test]
async fn a_command_with_problems_is_never_run_and_every_answer_is_counted() {
    let db = support::start().await;
    let (recorder, handle) = telemetry::recorder(&[]);
    let _guard = metrics::set_default_local_recorder(&recorder);
    let never = app_with(&db.url, Never, Duration::from_secs(5)).await;
    let zero = json!({ "txn_id": Uuid::now_v7(), "amount": "0", "value_date": "2027-01-01" });
    let (status, json) = call(&never, "POST", "/accounts/1/deposits", &zero.to_string()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json["txn_id"], zero["txn_id"]);
    assert!(json["problems"].as_array().is_some_and(|p| !p.is_empty()));
    let nil = json!({ "txn_id": Uuid::nil(), "amount": "1.00", "value_date": "2027-01-01" });
    let (status, _) = call(&never, "POST", "/accounts/1/withdrawals", &nil.to_string()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let open = json!({ "txn_id": Uuid::now_v7(), "transit_id": 0 });
    let (status, _) = call(&never, "POST", "/accounts", &open.to_string()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    // not json at all
    let (status, _) = call(&never, "POST", "/accounts/1/deposits", "nope").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    // and one the deadline cuts off
    let slow = app_with(
        &db.url,
        Slow(Duration::from_millis(300)),
        Duration::from_millis(50),
    )
    .await;
    let ok = json!({ "txn_id": Uuid::now_v7(), "amount": "1.00", "value_date": "2027-01-01" });
    let (status, _) = call(&slow, "POST", "/accounts/1/deposits", &ok.to_string()).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let text = handle.render();
    for series in [
        "hptp_api_commands_total{kind=\"deposit\",status=\"invalid\"} 2",
        "hptp_api_commands_total{kind=\"withdrawal\",status=\"invalid\"} 1",
        "hptp_api_commands_total{kind=\"open\",status=\"invalid\"} 1",
        "hptp_api_commands_total{kind=\"deposit\",status=\"unknown\"} 1",
        "hptp_intake_requests_total{status=\"400\"} 4",
        "hptp_intake_requests_total{status=\"503\"} 1",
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
