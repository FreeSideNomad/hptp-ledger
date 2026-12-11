//! The shared metrics pieces: `METRICS_ADDR`, the label rules, and the endpoint.
use telemetry::{addr_from, unexpected_label_names, unexpected_label_values};

#[test]
fn an_unset_or_empty_metrics_addr_is_no_endpoint() {
    assert_eq!(addr_from(None), Ok(None));
    assert_eq!(addr_from(Some(String::new())), Ok(None));
}

#[test]
fn a_metrics_addr_is_parsed_and_a_bad_one_is_named() {
    let a = addr_from(Some("0.0.0.0:9100".into())).unwrap();
    assert_eq!(a.map(|a| a.port()), Some(9100));
    let e = addr_from(Some("nine-thousand".into())).unwrap_err();
    assert!(e.contains("METRICS_ADDR"), "{e}");
}

#[test]
fn the_collection_label_takes_four_values() {
    let ok = "hptp_readstore_writes_total{collection=\"position_history\"} 1\n";
    assert!(unexpected_label_names(ok).is_empty());
    assert!(unexpected_label_values(ok).is_empty());
    let bad = "hptp_readstore_writes_total{collection=\"accounts_2\"} 1\n";
    assert_eq!(unexpected_label_values(bad), ["collection=accounts_2"]);
    assert_eq!(
        unexpected_label_names("m{account_id=\"7\"} 1\n"),
        ["account_id"]
    );
}

#[test]
fn recons_bounded_labels_are_allowed_and_a_transit_is_not() {
    let ok = concat!(
        "hptp_recon_days_pending{object=\"checks-gl\"} 1\n",
        "hptp_recon_held_accounts{cause=\"readstore_pending\"} 2\n",
        "hptp_recon_query_seconds_bucket{store=\"ledger\",le=\"0.1\"} 3\n",
        "hptp_recon_discrepancies_total{source=\"readstore\",kind=\"posting\"} 1\n",
    );
    assert!(unexpected_label_names(ok).is_empty());
    assert!(unexpected_label_values(ok).is_empty());
    assert_eq!(
        unexpected_label_names("hptp_recon_held_accounts{transit=\"1\",cause=\"x\"} 1\n"),
        ["transit"]
    );
}

#[test]
fn recons_label_values_are_closed_lists() {
    let mut ok = String::new();
    for cause in [
        "ledger_day_end",
        "readstore_pending",
        "gl_manifest",
        "error",
    ] {
        ok += &format!("hptp_recon_held_accounts{{cause=\"{cause}\"}} 1\n");
    }
    for object in ["day-end", "checks-readstore", "checks-gl"] {
        ok += &format!("hptp_recon_days_pending{{object=\"{object}\"}} 1\n");
    }
    for store in ["ledger", "readstore", "gl"] {
        ok += &format!("hptp_recon_query_seconds_bucket{{store=\"{store}\",le=\"0.1\"}} 1\n");
    }
    for source in ["readstore", "gl"] {
        for kind in [
            "position",
            "posting",
            "unknown_account",
            "gl",
            "missing_account",
            "damaged",
            "rules",
        ] {
            ok += &format!(
                "hptp_recon_discrepancies_total{{source=\"{source}\",kind=\"{kind}\"}} 1\n"
            );
        }
    }
    assert!(unexpected_label_values(&ok).is_empty(), "{ok}");
    let bad = concat!(
        "hptp_recon_held_accounts{cause=\"1042\"} 1\n",
        "hptp_recon_days_pending{object=\"7f3a9c\"} 1\n",
        "hptp_recon_query_seconds_bucket{store=\"42\",le=\"0.1\"} 1\n",
        "hptp_recon_discrepancies_total{source=\"9001\",kind=\"123456\"} 1\n",
    );
    assert_eq!(
        unexpected_label_values(bad),
        [
            "cause=1042",
            "object=7f3a9c",
            "store=42",
            "source=9001",
            "kind=123456"
        ]
    );
}

#[test]
fn a_kind_is_checked_against_its_own_metrics_list() {
    let ok = concat!(
        "hptp_api_commands_total{kind=\"deposit\"} 1\n",
        "hptp_recon_discrepancies_total{source=\"readstore\",kind=\"position\"} 1\n",
    );
    assert!(unexpected_label_values(ok).is_empty(), "{ok}");
    let bad = concat!(
        "hptp_api_commands_total{kind=\"position\"} 1\n",
        "hptp_recon_discrepancies_total{source=\"readstore\",kind=\"deposit\"} 1\n",
    );
    assert_eq!(
        unexpected_label_values(bad),
        ["kind=position", "kind=deposit"]
    );
}

#[test]
fn the_batch_labels_and_values_pass_the_rule_and_others_do_not() {
    let ok = "hptp_batch_lines_total{status=\"failed\"} 1\n\
              hptp_batch_failed_lines_total{reason=\"earlier_line_failed\"} 1\n\
              hptp_batch_pass_restarts_total{cause=\"global\"} 1\n\
              hptp_batches{state=\"queued\"} 2\n";
    assert!(telemetry::unexpected_label_names(ok).is_empty());
    assert!(telemetry::unexpected_label_values(ok).is_empty());
    let bad = "hptp_batch_failed_lines_total{reason=\"oops\"} 1\n\
               hptp_batch_pass_restarts_total{cause=\"oom\"} 1\n\
               hptp_batches{state=\"running\"} 1\n";
    assert_eq!(
        telemetry::unexpected_label_values(bad),
        vec!["reason=oops", "cause=oom", "state=running"]
    );
}

#[test]
fn a_cause_and_a_status_are_checked_against_their_own_metrics_list() {
    // `cause` is recon's on `hptp_recon_*` and a pass restart's on `hptp_batch_*`; a batch
    // line's `status` is one of its own five words
    let ok = concat!(
        "hptp_recon_held_accounts{cause=\"error\"} 1\n",
        "hptp_batch_pass_restarts_total{cause=\"panic\"} 1\n",
        "hptp_api_commands_total{status=\"opened\"} 1\n",
    );
    assert!(unexpected_label_values(ok).is_empty(), "{ok}");
    let bad = concat!(
        "hptp_recon_held_accounts{cause=\"panic\"} 1\n",
        "hptp_batch_pass_restarts_total{cause=\"error\"} 1\n",
        "hptp_batch_lines_total{status=\"opened\"} 1\n",
    );
    assert_eq!(
        unexpected_label_values(bad),
        ["cause=panic", "cause=error", "status=opened"]
    );
}

/// The only test here that installs the global recorder.
#[tokio::test]
async fn install_serves_the_counters_on_its_own_listener() {
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = free.local_addr().unwrap();
    drop(free);
    telemetry::install(Some(addr), &[]).await.unwrap();
    metrics::counter!("hptp_test_total").increment(3);
    let text = reqwest::get(format!("http://{addr}/metrics"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(text.contains("hptp_test_total 3"), "{text}");
    assert!(telemetry::install(None, &[]).await.is_ok());
}

#[test]
fn queued_is_no_longer_an_answer_status_and_worker_no_longer_a_label() {
    assert!(!telemetry::ANSWER_STATUSES.contains(&"queued"));
    assert!(!telemetry::LABELS.contains(&"worker"));
    assert_eq!(
        telemetry::unexpected_label_values("x{status=\"queued\"} 1\n"),
        vec!["status=queued"]
    );
    assert_eq!(
        telemetry::unexpected_label_names("x{worker=\"1\"} 1\n"),
        vec!["worker"]
    );
}
