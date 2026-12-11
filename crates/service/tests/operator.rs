mod support;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use intake::handler::LedgerHandler;
use intake::http::Api;
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use service::sweep::{self, PAGE};
use std::sync::Arc;
use support::{SIM, at, broken_v2, d, running, v2};
use tower::ServiceExt;
use transaction_rules::AccountTypeRuntime;
use uuid::Uuid;

const TOKEN: &str = "operator-token-0123456789";

async fn ops(url: &str, rt: AccountTypeRuntime) -> axum::Router {
    let pool = intake::direct::Pool::open(
        1,
        false,
        std::time::Duration::from_secs(1),
        service::app::pool_connect(url, 20),
    )
    .await
    .unwrap();
    let api = Api::new(
        pool,
        service::db::operator(url).await.unwrap(),
        Arc::new(LedgerHandler { rt, clock: SIM }),
    );
    let batch = service::app::open_batch_api(
        url,
        &support::upload(),
        service::config::Lease::default(),
        SIM,
    )
    .await
    .unwrap();
    service::operator::router(api, batch, TOKEN.into())
}

async fn call(
    app: &axum::Router,
    method: &str,
    uri: &str,
    token: Option<&str>,
) -> (StatusCode, Value) {
    let mut req = Request::builder().method(method).uri(uri);
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    let res = app
        .clone()
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn every_operator_endpoint_needs_the_token() {
    let db = support::start().await;
    let app = ops(&db.url, v2()).await;
    for uri in ["/batches", "/accounts/flagged"] {
        // too short, and the right length with two characters swapped
        for token in [
            None,
            Some("wrong"),
            Some("operator-token-012345678"),
            Some("operator-token-0123456798"),
        ] {
            let (status, body) = call(&app, "GET", uri, token).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri} {token:?}");
            assert_eq!(body, json!({ "problems": ["operator token required"] }));
        }
        assert_eq!(call(&app, "GET", uri, Some(TOKEN)).await.0, StatusCode::OK);
        // the scheme is case-insensitive (RFC 9110, 11.1)
        let req = Request::get(uri)
            .header("authorization", format!("bearer {TOKEN}"))
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(req).await.unwrap().status(),
            StatusCode::OK
        );
    }
    for uri in [
        "/accounts/1/roll",
        "/batches/00000000-0000-0000-0000-000000000000/partitions/1/resume",
    ] {
        assert_eq!(
            call(&app, "POST", uri, None).await.0,
            StatusCode::UNAUTHORIZED
        );
    }
}

/// An account whose day-end fails is listed; after the fix, the operator rolls it: its day is
/// booked late and it leaves the list.
#[tokio::test]
async fn a_flagged_account_is_listed_and_rolled_after_the_fix() {
    let mut db = support::start().await;
    let broken = broken_v2();
    at(&db.client, "2027-01-01T09:00").await;
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    let id = open::open_account(&mut db.client, &broken, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id;
    let deposit = Posting {
        txn_id: Uuid::now_v7(),
        account_id: id,
        kind: Kind::Deposit,
        amount: dec!(950000.00),
        value_date: d(2027, 1, 1),
        accepted_on: None,
    };
    commands::post(&mut db.client, &broken, SIM, &deposit, Stamps::NONE)
        .await
        .unwrap();
    let still_broken = ops(&db.url, broken_v2()).await;
    let listed = json!([{
        "account_id": id, "transit_id": 1, "open_day": "2027-01-01",
        "day_end_failed": "2027-01-01", "announced": false, "failed_through": null
    }]);
    assert_eq!(
        call(&still_broken, "GET", "/accounts/flagged", Some(TOKEN)).await,
        (StatusCode::OK, listed)
    );
    at(&db.client, "2027-01-02T01:00").await;
    sweep::pass(&mut db.client, &broken, SIM, PAGE, &running())
        .await
        .unwrap();
    let (_, flagged) = call(&still_broken, "GET", "/accounts/flagged", Some(TOKEN)).await;
    assert_eq!(flagged[0]["announced"], true);
    assert_eq!(flagged[0]["failed_through"], "2027-01-01");
    // the next page, after this account, is empty
    assert_eq!(
        call(
            &still_broken,
            "GET",
            &format!("/accounts/flagged?after={id}"),
            Some(TOKEN)
        )
        .await,
        (StatusCode::OK, json!([]))
    );
    assert_eq!(
        call(
            &still_broken,
            "GET",
            "/accounts/flagged?after=x",
            Some(TOKEN)
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
    // rolling before the fix retries and fails again
    assert_eq!(
        call(
            &still_broken,
            "POST",
            &format!("/accounts/{id}/roll"),
            Some(TOKEN)
        )
        .await,
        (
            StatusCode::OK,
            json!({ "rolled": [], "failed": "2027-01-01", "announced_now": false })
        )
    );

    let fixed = ops(&db.url, v2()).await;
    assert_eq!(
        call(&fixed, "POST", &format!("/accounts/{id}/roll"), Some(TOKEN)).await,
        (
            StatusCode::OK,
            json!({ "rolled": ["2027-01-01"], "failed": null, "announced_now": false })
        )
    );
    let closed = support::events(&db.client, id).await.pop().unwrap();
    assert_eq!(
        (&closed["event_type"], &closed["day"], &closed["late"]),
        (&json!("day_closed"), &json!("2027-01-01"), &json!(true))
    );
    assert_eq!(
        call(&fixed, "GET", "/accounts/flagged", Some(TOKEN)).await,
        (StatusCode::OK, json!([]))
    );
    assert_eq!(
        call(&fixed, "POST", "/accounts/999/roll", Some(TOKEN))
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(&fixed, "POST", "/accounts/abc/roll", Some(TOKEN))
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
}

#[tokio::test]
async fn the_operator_connection_waits_at_most_ten_seconds_a_statement() {
    let db = support::start().await;
    let c = service::db::operator(&db.url).await.unwrap();
    let timeout: String = c
        .query_one("SHOW statement_timeout", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(timeout, "10s");
}

/// A roll on an account another transaction holds gives up after the statement timeout: busy, not 500.
#[tokio::test]
async fn a_roll_on_a_held_account_answers_busy() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    let id = open::open_account(&mut db.client, &v2(), SIM, &cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id;
    let app = ops(&db.url, v2()).await;
    let mut holder = ledger::db::connect(&db.url).await.unwrap();
    let tx = holder.transaction().await.unwrap();
    tx.query("SELECT 1 FROM account WHERE id = $1 FOR UPDATE", &[&id])
        .await
        .unwrap();
    assert_eq!(
        call(&app, "POST", &format!("/accounts/{id}/roll"), Some(TOKEN)).await,
        (
            StatusCode::CONFLICT,
            json!({ "problems": [format!("account {id} is busy; try again")] })
        )
    );
    tx.rollback().await.unwrap();
}

/// A roll that fails for any reason but a busy account answers 500, not 409.
#[tokio::test]
async fn a_roll_on_a_lost_connection_answers_500() {
    let db = support::start().await;
    let app = ops(&db.url, v2()).await;
    let killed = db
        .client
        .execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
             WHERE application_name = 'operator'",
            &[],
        )
        .await
        .unwrap();
    assert!(killed >= 1, "no operator connection to kill");
    let (status, _) = call(&app, "POST", "/accounts/1/roll", Some(TOKEN)).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}
