//! The service's metrics without a database: the wrapper on the workers' handler, the recorder's
//! buckets, the status layer, and the label rule. Each test records into its own local recorder.
use ::metrics::set_default_local_recorder;
use axum::Router;
use axum::http::{Request, StatusCode};
use axum::routing::get;
use ledger::commands::Outcome;
use ledger::dayend::RolledBy;
use reliable_command::worker::{Failure, Handler};
use serde_json::Value;
use service::metrics::{self, BUCKETS};
use service::workers::{Counted, Run};
use std::sync::Arc;
use std::time::Duration;
use tokio_postgres::Client;
use tower::ServiceExt;

/// The answers a fake handler gives, in turn.
struct Fake;

impl Handler for Fake {
    async fn handle(&self, _: &mut Client, _: &Value) -> Result<(), Failure> {
        unreachable!("Counted calls run")
    }
}

impl Run for Fake {
    async fn run(
        &self,
        _: &mut Client,
        _: &ledger::prepared::Prepared,
        _: &Value,
        _: jiff::Timestamp,
    ) -> (Result<(), Failure>, Option<Outcome>) {
        unreachable!("the tests record results directly")
    }
}

fn rejected() -> Option<Outcome> {
    Some(Outcome::Rejected {
        reason: "insufficient_funds".into(),
        rule: "r".into(),
        version: 1,
    })
}

fn accepted() -> Option<Outcome> {
    Some(Outcome::Accepted {
        booking_date: "2027-01-01".parse().unwrap(),
        value_date: "2027-01-01".parse().unwrap(),
        version: 1,
    })
}

/// The value of the series in `text` that starts with `series` (name and labels).
fn value(text: &str, series: &str) -> f64 {
    text.lines()
        .find_map(|l| l.strip_prefix(series).and_then(|r| r.trim().parse().ok()))
        .unwrap_or_else(|| panic!("no series {series} in:\n{text}"))
}

#[test]
fn counted_counts_each_result_under_its_outcome() {
    let (recorder, handle) = metrics::recorder();
    let _guard = set_default_local_recorder(&recorder);
    let w = Counted::new(Arc::new(Fake), 1);
    w.record(Duration::from_millis(3), &Ok(()), &accepted());
    w.record(Duration::from_millis(3), &Ok(()), &None);
    w.record(Duration::from_millis(3), &Ok(()), &rejected());
    w.record(
        Duration::from_millis(3),
        &Err(Failure::Transient("t".into())),
        &None,
    );
    w.record(
        Duration::from_millis(3),
        &Err(Failure::Permanent("p".into())),
        &None,
    );
    let t = handle.render();
    let c = |o: &str| {
        value(
            &t,
            &format!("hptp_worker_commands_total{{worker=\"1\",outcome=\"{o}\"}}"),
        )
    };
    assert_eq!(c("ok"), 2.0);
    assert_eq!(c("rejected"), 1.0);
    assert_eq!(c("transient"), 1.0);
    assert_eq!(c("permanent"), 1.0);
}

#[test]
fn counted_adds_the_time_to_the_histogram_sum_and_buckets() {
    let (recorder, handle) = metrics::recorder();
    let _guard = set_default_local_recorder(&recorder);
    let w = Counted::new(Arc::new(Fake), 1);
    w.record(Duration::from_millis(250), &Ok(()), &None);
    w.record(Duration::from_millis(250), &Ok(()), &None);
    let t = handle.render();
    let sum = value(&t, "hptp_worker_handle_seconds_sum{worker=\"1\"}");
    assert!((sum - 0.5).abs() < 1e-9, "{sum}");
    assert!(!t.contains("busy_seconds"), "{t}");
    assert_eq!(
        value(&t, "hptp_worker_handle_seconds_count{worker=\"1\"}"),
        2.0
    );
    assert_eq!(
        value(
            &t,
            "hptp_worker_handle_seconds_bucket{worker=\"1\",le=\"0.25\"}"
        ),
        2.0
    );
    assert_eq!(
        value(
            &t,
            "hptp_worker_handle_seconds_bucket{worker=\"1\",le=\"0.1\"}"
        ),
        0.0
    );
}

#[tokio::test]
async fn handle_times_the_inner_run_and_returns_its_result() {
    let (recorder, handle) = metrics::recorder();
    let _guard = set_default_local_recorder(&recorder);
    let w = Counted::new(Arc::new(Fake), 4);
    let r = w
        .observe(async {
            tokio::time::sleep(Duration::from_millis(30)).await;
            (Err(Failure::Permanent("p".into())), None)
        })
        .await;
    assert_eq!(r, Err(Failure::Permanent("p".into())));
    let ok = w.observe(async { (Ok(()), rejected()) }).await;
    assert_eq!(ok, Ok(()));
    let t = handle.render();
    assert_eq!(
        value(
            &t,
            "hptp_worker_commands_total{worker=\"4\",outcome=\"permanent\"}"
        ),
        1.0
    );
    assert_eq!(
        value(
            &t,
            "hptp_worker_commands_total{worker=\"4\",outcome=\"rejected\"}"
        ),
        1.0
    );
    assert!(value(&t, "hptp_worker_handle_seconds_sum{worker=\"4\"}") >= 0.03);
}

#[test]
fn two_workers_count_apart() {
    let (recorder, handle) = metrics::recorder();
    let _guard = set_default_local_recorder(&recorder);
    let one = Counted::new(Arc::new(Fake), 1);
    let two = Counted::new(Arc::new(Fake), 2);
    one.record(Duration::from_millis(1), &Ok(()), &None);
    two.record(Duration::from_millis(1), &Ok(()), &None);
    two.record(Duration::from_millis(1), &Ok(()), &None);
    let t = handle.render();
    let c = |n: u32| {
        value(
            &t,
            &format!("hptp_worker_commands_total{{worker=\"{n}\",outcome=\"ok\"}}"),
        )
    };
    assert_eq!((c(1), c(2)), (1.0, 2.0));
}

#[test]
fn the_handle_time_is_a_histogram_with_the_spec_buckets() {
    let (recorder, handle) = metrics::recorder();
    let _guard = set_default_local_recorder(&recorder);
    Counted::new(Arc::new(Fake), 1).record(Duration::from_millis(3), &Ok(()), &None);
    let t = handle.render();
    assert!(
        t.contains("# TYPE hptp_worker_handle_seconds histogram"),
        "{t}"
    );
    assert!(t.contains("hptp_worker_handle_seconds_bucket"), "{t}");
    for le in BUCKETS {
        let want = format!("hptp_worker_handle_seconds_bucket{{worker=\"1\",le=\"{le}\"}}");
        assert!(t.contains(&want), "missing {want} in:\n{t}");
    }
    assert_eq!(
        BUCKETS,
        [
            0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0
        ]
    );
}

#[tokio::test]
async fn the_status_layer_counts_every_answer_by_its_code() {
    let (recorder, handle) = metrics::recorder();
    let _guard = set_default_local_recorder(&recorder);
    let app = intake::http::count_statuses(
        Router::new()
            .route("/ok", get(|| async { StatusCode::ACCEPTED }))
            .route("/bad", get(|| async { StatusCode::UNPROCESSABLE_ENTITY })),
    );
    for path in ["/ok", "/ok", "/bad", "/missing"] {
        app.clone()
            .oneshot(Request::get(path).body(axum::body::Body::empty()).unwrap())
            .await
            .unwrap();
    }
    let t = handle.render();
    assert_eq!(value(&t, "hptp_intake_requests_total{status=\"202\"}"), 2.0);
    assert_eq!(value(&t, "hptp_intake_requests_total{status=\"422\"}"), 1.0);
    assert_eq!(value(&t, "hptp_intake_requests_total{status=\"404\"}"), 1.0);
}

#[tokio::test]
async fn no_label_name_outside_the_allowed_list_is_ever_rendered() {
    let (recorder, handle) = metrics::recorder();
    let _guard = set_default_local_recorder(&recorder);
    let w = Counted::new(Arc::new(Fake), 3);
    w.record(Duration::from_millis(1), &Ok(()), &rejected());
    let app = intake::http::count_statuses(Router::new().route("/", get(|| async { "x" })));
    app.oneshot(Request::get("/").body(axum::body::Body::empty()).unwrap())
        .await
        .unwrap();
    ledger::dayend::count_rolled_days(2, RolledBy::Command);
    ledger::dayend::count_rolled_days(1, RolledBy::CatchUp);
    let bad = metrics::unexpected_label_names(&handle.render());
    assert!(bad.is_empty(), "labels outside the list: {bad:?}");
    // and the checker does catch one
    let t = handle.render();
    assert!(metrics::unexpected_label_values(&t).is_empty(), "{t}");
    assert_eq!(
        metrics::unexpected_label_values(
            "a{worker=\"x\"} 1\na{outcome=\"weird\"} 1\na{by=\"me\"} 1\na{status=\"20\"} 1\na{worker=\"0\"} 1\n"
        )
        .len(),
        5
    );
    assert_eq!(
        metrics::unexpected_label_names("m{account_id=\"7\"} 1\n"),
        ["account_id"]
    );
}

/// Final review A, M2: the cell's `queue_wait` is `handled_at − accepted_at` for the very
/// `handled_at` the handler stamps (passed in, not a second clock read), so the worker's
/// `queue_wait` and the event leg `queue_wait` agree to the microsecond.
#[tokio::test]
async fn queue_wait_uses_the_handlers_handled_at() {
    let counted = Counted::new(Arc::new(Fake), 1);
    let accepted_us = 1_799_074_800_123_456_i64;
    let handled_at = jiff::Timestamp::from_microsecond(accepted_us + 500_321).unwrap();
    let body = serde_json::json!({ "accepted_at": accepted_us });
    let _ = counted
        .observe_at(&body, handled_at, async { (Ok(()), accepted()) })
        .await;
    let cell = counted.cell();
    let handled = cell.lock().unwrap().expect("the cell is set");
    assert_eq!(handled.queue_wait, Some(Duration::from_micros(500_321)));
}

/// `hptp_api_commands_total{kind, status}`: `kind` is the command's, `status` the answer's body
/// `status` (or `invalid`, or the base's `queued`): words, not ids and not codes.
#[test]
fn the_api_commands_counter_passes_the_label_rule() {
    let (recorder, handle) = metrics::recorder();
    let _guard = set_default_local_recorder(&recorder);
    for kind in ["open", "deposit", "withdrawal"] {
        for status in [
            "opened",
            "accepted",
            "rejected",
            "txn_id_conflict",
            "not_found",
            "account_under_repair",
            "unknown",
            "invalid",
            "queued",
        ] {
            ::metrics::counter!("hptp_api_commands_total", "kind" => kind, "status" => status)
                .increment(1);
        }
    }
    let t = handle.render();
    assert!(metrics::unexpected_label_names(&t).is_empty(), "{t}");
    assert!(metrics::unexpected_label_values(&t).is_empty(), "{t}");
    // an id or an unlisted word is still caught
    assert_eq!(
        metrics::unexpected_label_values(
            "a{kind=\"transfer\"} 1\na{status=\"teleported\"} 1\na{kind=\"open\",status=\"unknown\"} 1\n"
        ),
        ["kind=transfer", "status=teleported"]
    );
}

#[test]
fn the_batch_group_histogram_has_its_buckets() {
    let (recorder, handle) = service::metrics::recorder();
    ::metrics::with_local_recorder(&recorder, || {
        ::metrics::histogram!(intake::batch::metrics::GROUP_COMMANDS).record(10.0);
        ::metrics::histogram!(intake::batch::metrics::PARTITION_SECONDS).record(10.0);
    });
    let text = handle.render();
    for le in ["1", "2", "5", "10", "20", "50"] {
        assert!(
            text.contains(&format!("hptp_batch_group_commands_bucket{{le=\"{le}\"}}")),
            "{text}"
        );
    }
    for le in ["1", "5", "15", "60", "300", "900", "1800", "3600", "7200"] {
        assert!(
            text.contains(&format!(
                "hptp_batch_partition_seconds_bucket{{le=\"{le}\"}}"
            )),
            "{text}"
        );
    }
}
