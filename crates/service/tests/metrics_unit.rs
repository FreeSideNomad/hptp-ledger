//! The service's metrics without a database: the recorder's buckets, the status layer, and the
//! label rule. Each test records into its own local recorder.
use ::metrics::set_default_local_recorder;
use axum::Router;
use axum::http::{Request, StatusCode};
use axum::routing::get;
use ledger::dayend::RolledBy;
use service::metrics::{self, BUCKETS};
use tower::ServiceExt;

/// The value of the series in `text` that starts with `series` (name and labels).
fn value(text: &str, series: &str) -> f64 {
    text.lines()
        .find_map(|l| l.strip_prefix(series).and_then(|r| r.trim().parse().ok()))
        .unwrap_or_else(|| panic!("no series {series} in:\n{text}"))
}
#[test]
fn the_batch_group_time_is_a_histogram_with_the_spec_buckets() {
    let (recorder, handle) = metrics::recorder();
    ::metrics::with_local_recorder(&recorder, || {
        ::metrics::histogram!(intake::batch::metrics::GROUP_SECONDS).record(0.003);
    });
    let t = handle.render();
    assert!(
        t.contains("# TYPE hptp_batch_group_seconds histogram"),
        "{t}"
    );
    for le in BUCKETS {
        let want = format!("hptp_batch_group_seconds_bucket{{le=\"{le}\"}}");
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
            "a{outcome=\"weird\"} 1\na{by=\"me\"} 1\na{status=\"20\"} 1\n"
        )
        .len(),
        3
    );
    assert_eq!(
        metrics::unexpected_label_names("m{account_id=\"7\"} 1\n"),
        ["account_id"]
    );
}

/// `hptp_api_commands_total{kind, status}`: `kind` is the command's, `status` the answer's body
/// `status` (or `invalid`): words, not ids and not codes.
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
