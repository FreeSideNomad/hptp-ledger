//! The api's stage timings (`hptp_api_stage_seconds`): the `request` layer without a container,
//! and the per-statement `prepare` / `execute` / `send` counts of a submission with one.
mod support;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::routing::get;
use intake::command::Command;
use intake::http::time_requests;
use intake::submit;
use ledger::clock;
use ledger::commands::{Kind, Posting};
use ledger::open::{self, OpenAccount};
use ledger::prepared::Prepared;
use ledger::store::Stamps;
use metrics::set_default_local_recorder;
use rust_decimal_macros::dec;
use support::{SIM, at, d, v2};
use tower::ServiceExt;
use uuid::Uuid;

/// The count of the api histogram's `stage` series in `text` (0 when it has none).
fn count(text: &str, stage: &str) -> f64 {
    let series = format!("hptp_api_stage_seconds_count{{stage=\"{stage}\"}}");
    text.lines()
        .find_map(|l| {
            l.strip_prefix(series.as_str())
                .and_then(|r| r.trim().parse().ok())
        })
        .unwrap_or(0.0)
}

#[tokio::test]
async fn the_request_layer_records_once_per_request() {
    let (recorder, handle) = telemetry::recorder(&[]);
    let _guard = set_default_local_recorder(&recorder);
    let app = time_requests(
        Router::new()
            .route("/ok", get(|| async { StatusCode::ACCEPTED }))
            .route("/bad", get(|| async { StatusCode::BAD_REQUEST })),
    );
    for (uri, want) in [
        ("/ok", StatusCode::ACCEPTED),
        ("/ok", StatusCode::ACCEPTED),
        ("/bad", StatusCode::BAD_REQUEST),
        ("/missing", StatusCode::NOT_FOUND),
    ] {
        let r = app
            .clone()
            .oneshot(Request::get(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(r.status(), want);
    }
    let text = handle.render();
    assert_eq!(count(&text, "request"), 4.0, "{text}");
    for other in ["prepare", "execute", "send"] {
        assert_eq!(count(&text, other), 0.0, "{text}");
    }
}

fn deposit(account_id: i64) -> Command {
    Command::Post(Posting {
        txn_id: Uuid::now_v7(),
        account_id,
        kind: Kind::Deposit,
        amount: dec!(10.00),
        value_date: d(2027, 1, 1),
        accepted_on: None,
    })
}

#[tokio::test]
async fn a_submission_records_its_prepares_executes_and_send() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let open_cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    let id = open::open_account(&mut db.client, &v2(), SIM, &open_cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id;

    // a posting: the outcome lookup, the account lookup, then send (no clock read)
    {
        let (recorder, handle) = telemetry::recorder(&[]);
        let _guard = set_default_local_recorder(&recorder);
        submit::submit(&db.client, &deposit(id)).await.unwrap();
        let text = handle.render();
        assert_eq!(count(&text, "prepare"), 2.0, "{text}");
        assert_eq!(count(&text, "execute"), 2.0, "{text}");
        assert_eq!(count(&text, "send"), 1.0, "{text}");
    }
    // an opening: the outcome lookup, the transit lookup, then send
    {
        let (recorder, handle) = telemetry::recorder(&[]);
        let _guard = set_default_local_recorder(&recorder);
        let open = Command::Open(OpenAccount {
            txn_id: Uuid::now_v7(),
            transit_id: 1,
        });
        submit::submit(&db.client, &open).await.unwrap();
        let text = handle.render();
        assert_eq!(count(&text, "prepare"), 2.0, "{text}");
        assert_eq!(count(&text, "execute"), 2.0, "{text}");
        assert_eq!(count(&text, "send"), 1.0, "{text}");
    }
}

#[tokio::test]
async fn the_clock_and_a_workers_post_record_no_api_stage() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let open_cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    let id = open::open_account(&mut db.client, &v2(), SIM, &open_cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id;
    let (recorder, handle) = telemetry::recorder(&[]);
    let _guard = set_default_local_recorder(&recorder);
    clock::now(&db.client, &ledger::prepared::Prepared::off(), SIM)
        .await
        .unwrap();
    let Command::Post(p) = deposit(id) else {
        unreachable!()
    };
    ledger::commands::post(&mut db.client, &v2(), SIM, &p, Stamps::NONE)
        .await
        .unwrap();
    let text = handle.render();
    assert!(!text.contains("hptp_api_stage_seconds"), "{text}");
}

/// The clock's statement text and row reader, which the intake prepares and times itself,
/// read what `clock::now` reads.
#[tokio::test]
async fn the_clock_statement_is_split_from_its_row_reader() {
    let db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let row = db.client.query_one(clock::sql(SIM), &[]).await.unwrap();
    assert_eq!(
        clock::from_row(&row).unwrap(),
        clock::now(&db.client, &ledger::prepared::Prepared::off(), SIM)
            .await
            .unwrap()
    );
    let row = db
        .client
        .query_one(clock::sql(clock::Clock::Wall), &[])
        .await
        .unwrap();
    let wall = clock::from_row(&row).unwrap();
    let now = clock::now(
        &db.client,
        &ledger::prepared::Prepared::off(),
        clock::Clock::Wall,
    )
    .await
    .unwrap();
    assert!((now.as_second() - wall.as_second()).abs() < 5);
}

/// `PREPARED_STATEMENTS=on`: the first submission on a connection prepares its statements; a
/// second one of the same kind prepares none and executes the cached statements. Off, every
/// submission prepares each statement (`a_submission_records_its_prepares_executes_and_send`).
#[tokio::test]
async fn with_the_cache_on_a_second_submission_records_no_prepare() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let open_cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    let id = open::open_account(&mut db.client, &v2(), SIM, &open_cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id;
    let api = ledger::db::connect(&db.url).await.unwrap();
    let p = Prepared::new(true);
    for (round, prepares) in [(1, 2.0), (2, 0.0), (3, 0.0)] {
        let (recorder, handle) = telemetry::recorder(&[]);
        let _guard = set_default_local_recorder(&recorder);
        submit::submit_with(&api, &p, &deposit(id)).await.unwrap();
        let text = handle.render();
        assert_eq!(count(&text, "prepare"), prepares, "round {round}: {text}");
        assert_eq!(count(&text, "execute"), 2.0, "round {round}: {text}");
        assert_eq!(count(&text, "send"), 1.0, "round {round}: {text}");
    }
    // off: every submission prepares again, on the same connection
    let off = Prepared::new(false);
    for round in 1..=2 {
        let (recorder, handle) = telemetry::recorder(&[]);
        let _guard = set_default_local_recorder(&recorder);
        submit::submit_with(&api, &off, &deposit(id)).await.unwrap();
        let text = handle.render();
        assert_eq!(count(&text, "prepare"), 2.0, "off round {round}: {text}");
        assert_eq!(count(&text, "execute"), 2.0, "off round {round}: {text}");
    }
}

/// Mechanism A: the wait for a pool connection is recorded as `pool_wait` even when the
/// deadline ends it before a connection is free (review M2).
#[tokio::test]
async fn a_pool_wait_cut_short_by_the_deadline_is_recorded() {
    use intake::direct::{DirectPath, Pool};
    use intake::handler::LedgerHandler;
    use intake::http::CommandPath;
    use std::sync::Arc;
    use std::time::Duration;

    let (recorder, handle) = telemetry::recorder(&[]);
    let _guard = set_default_local_recorder(&recorder);
    let db = support::start().await;
    let url = db.url.clone();
    let connect: intake::direct::Connect = Arc::new(move |_| {
        let url = url.clone();
        Box::pin(async move { ledger::db::connect(&url).await.map_err(|e| e.to_string()) })
    });
    let pool = Pool::open(1, false, Duration::from_secs(1), connect)
        .await
        .unwrap();
    let path = DirectPath::new(
        pool.clone(),
        Arc::new(LedgerHandler {
            rt: v2(),
            clock: SIM,
        }),
    );
    // the only connection is out: the request waits in the pool until the deadline
    let held = pool.get(None).await;
    let cut = tokio::time::timeout(Duration::from_millis(200), path.run(deposit(1))).await;
    assert!(cut.is_err(), "the request was not cut short");
    drop(held);
    let text = handle.render();
    assert_eq!(count(&text, "pool_wait"), 1.0, "{text}");
}
