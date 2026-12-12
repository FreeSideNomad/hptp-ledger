use ledger::clock::Clock;
use service::config::{
    ApiConfig, BatchWorkerConfig, Config, Lease, MigrateConfig, Role, SweepConfig,
};
use std::collections::HashMap;
use std::time::Duration;

const TOKEN: &str = "0123456789abcdef";
const URL: &str = "postgres://ledger:s3cret-password@db/ledger";

fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let mut m: HashMap<String, String> = [
        ("DATABASE_URL", URL),
        ("PRODUCT_PATH", "/app/products/p.json"),
        ("OPERATOR_TOKEN", TOKEN),
    ]
    .iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    for (k, v) in pairs {
        m.insert(k.to_string(), v.to_string());
    }
    move |k| m.get(k).cloned()
}

#[test]
fn the_required_settings_and_the_defaults() {
    let c = Config::from_env(env(&[])).unwrap();
    assert_eq!(c.database_url, URL);
    assert_eq!(
        c.product_path,
        std::path::PathBuf::from("/app/products/p.json")
    );
    assert_eq!(c.command_addr, "0.0.0.0:8080".parse().unwrap());
    assert_eq!(c.operator_addr, "0.0.0.0:8081".parse().unwrap());
    assert_eq!(c.operator_token, TOKEN);
    assert_eq!(c.clock, Clock::Wall);
    assert_eq!(c.sweep_interval, Duration::from_secs(60));
    let c = Config::from_env(env(&[
        ("COMMAND_ADDR", "127.0.0.1:9000"),
        ("CLOCK", "simulated"),
        ("SWEEP_INTERVAL_SECS", "5"),
    ]))
    .unwrap();
    assert_eq!(
        (c.command_addr.port(), c.clock, c.sweep_interval),
        (9000, Clock::Simulated, Duration::from_secs(5))
    );
}

#[test]
fn missing_or_bad_settings_are_refused_by_name() {
    for (pairs, name) in [
        (vec![("DATABASE_URL", "")], "DATABASE_URL"),
        (vec![("PRODUCT_PATH", "")], "PRODUCT_PATH"),
        (vec![("OPERATOR_TOKEN", "")], "OPERATOR_TOKEN"),
        (vec![("OPERATOR_TOKEN", "short")], "OPERATOR_TOKEN"),
        (
            vec![("OPERATOR_TOKEN", "0123456789 abcdef")],
            "OPERATOR_TOKEN",
        ),
        (
            vec![("OPERATOR_TOKEN", "0123456789abcdeé")],
            "OPERATOR_TOKEN",
        ),
        (vec![("CLOCK", "lunar")], "CLOCK"),
        (vec![("SWEEP_INTERVAL_SECS", "0")], "SWEEP_INTERVAL_SECS"),
        (vec![("OPERATOR_ADDR", "nowhere")], "OPERATOR_ADDR"),
    ] {
        let e = Config::from_env(env(&pairs)).unwrap_err();
        assert!(e.contains(name), "{pairs:?}: {e}");
    }
}

#[test]
fn neither_the_token_nor_the_database_url_is_in_the_debug_output() {
    let c = Config::from_env(env(&[])).unwrap();
    let shown = format!("{c:?}");
    assert!(!shown.contains(TOKEN), "{shown}");
    assert!(!shown.contains("s3cret"), "{shown}");
    // the other settings are shown
    assert!(shown.contains("workers: 8"), "{shown}");
}

/// The environment of `env`, minus the named variables.
fn env_without(pairs: &[(&str, &str)], drop: &[&str]) -> impl Fn(&str) -> Option<String> {
    let inner = env(pairs);
    let drop: Vec<String> = drop.iter().map(|s| s.to_string()).collect();
    move |k| {
        if drop.iter().any(|d| d == k) {
            None
        } else {
            inner(k)
        }
    }
}

#[test]
fn a_role_is_named_or_defaults_to_all() {
    assert_eq!(Role::from_arg(None).unwrap(), Role::All);
    for (name, role) in [
        ("migrate", Role::Migrate),
        ("api", Role::Api),
        ("batch-worker", Role::BatchWorker),
        ("sweep", Role::Sweep),
        ("all", Role::All),
    ] {
        assert_eq!(Role::from_arg(Some(name)).unwrap(), role);
        assert_eq!(role.name(), name);
    }
    for bad in ["ledger", "nope"] {
        let e = Role::from_arg(Some(bad)).unwrap_err();
        for name in ["migrate", "api", "batch-worker", "sweep", "all"] {
            assert!(e.contains(name), "{bad}: {e}");
        }
    }
}

#[test]
fn migrate_needs_only_the_database_url() {
    let only_url = |k: &str| (k == "DATABASE_URL").then(|| URL.to_string());
    assert_eq!(MigrateConfig::from_env(only_url).unwrap().database_url, URL);
    let e = MigrateConfig::from_env(env_without(&[], &["DATABASE_URL"])).unwrap_err();
    assert!(e.contains("DATABASE_URL"), "{e}");
}

#[test]
fn batch_worker_and_sweep_start_without_an_operator_token() {
    let w = BatchWorkerConfig::from_env(env_without(&[], &["OPERATOR_TOKEN"])).unwrap();
    assert_eq!(w.batch.workers, 8);
    SweepConfig::from_env(env_without(&[], &["OPERATOR_TOKEN"])).unwrap();
}

#[test]
fn api_and_all_need_the_operator_token() {
    let e = ApiConfig::from_env(env_without(&[], &["OPERATOR_TOKEN"])).unwrap_err();
    assert!(e.contains("OPERATOR_TOKEN"), "{e}");
    let e = Config::from_env(env_without(&[], &["OPERATOR_TOKEN"])).unwrap_err();
    assert!(e.contains("OPERATOR_TOKEN"), "{e}");
    let e = ApiConfig::from_env(env(&[("OPERATOR_TOKEN", "short")])).unwrap_err();
    assert!(e.contains("OPERATOR_TOKEN"), "{e}");
}

#[test]
fn every_role_but_migrate_needs_the_product_path() {
    let none = || env_without(&[], &["PRODUCT_PATH"]);
    for e in [
        ApiConfig::from_env(none()).unwrap_err(),
        BatchWorkerConfig::from_env(none()).unwrap_err(),
        SweepConfig::from_env(none()).unwrap_err(),
        Config::from_env(none()).unwrap_err(),
    ] {
        assert!(e.contains("PRODUCT_PATH"), "{e}");
    }
    MigrateConfig::from_env(none()).unwrap();
}

#[test]
fn the_new_defaults() {
    let a = ApiConfig::from_env(env(&[])).unwrap();
    assert_eq!(a.schema_wait, Duration::from_secs(300));
    assert_eq!(a.command_addr, "0.0.0.0:8080".parse().unwrap());
    assert_eq!(a.operator_addr, "0.0.0.0:8081".parse().unwrap());
    assert_eq!(a.clock, Clock::Wall);
    let w = BatchWorkerConfig::from_env(env(&[])).unwrap();
    assert_eq!(w.health_addr, "0.0.0.0:8080".parse().unwrap());
    assert_eq!(w.schema_wait, Duration::from_secs(300));
    assert_eq!(w.batch.workers, 8);
    let s = SweepConfig::from_env(env(&[])).unwrap();
    assert_eq!(s.health_addr, "0.0.0.0:8080".parse().unwrap());
    assert_eq!(s.sweep_interval, Duration::from_secs(60));
    assert_eq!(s.schema_wait, Duration::from_secs(300));
    assert_eq!(
        Lease::default(),
        Lease {
            visibility_secs: 30,
            statement_timeout_secs: 20
        }
    );
    let w = BatchWorkerConfig::from_env(env(&[
        ("HEALTH_ADDR", "127.0.0.1:9100"),
        ("SCHEMA_WAIT_SECS", "7"),
        ("BATCH_WORKERS", "2"),
    ]))
    .unwrap();
    assert_eq!(
        (w.health_addr.port(), w.schema_wait, w.batch.workers),
        (9100, Duration::from_secs(7), 2)
    );
    let e = SweepConfig::from_env(env(&[("SCHEMA_WAIT_SECS", "0")])).unwrap_err();
    assert!(e.contains("SCHEMA_WAIT_SECS"), "{e}");
}

#[test]
fn the_lease_keeps_the_statement_timeout_below_the_visibility() {
    let l = Lease::from_env(env(&[])).unwrap();
    assert_eq!(l, Lease::default());
    for pairs in [
        vec![("COMMAND_STATEMENT_TIMEOUT_SECS", "30")],
        vec![("COMMAND_STATEMENT_TIMEOUT_SECS", "0")],
        vec![("COMMAND_VISIBILITY_SECS", "0")],
        vec![("COMMAND_STATEMENT_TIMEOUT_SECS", "-1")],
    ] {
        let e = Lease::from_env(env(&pairs)).unwrap_err();
        assert!(e.contains("COMMAND_"), "{pairs:?}: {e}");
    }
    let l = Lease::from_env(env(&[
        ("COMMAND_VISIBILITY_SECS", "3"),
        ("COMMAND_STATEMENT_TIMEOUT_SECS", "2"),
    ]))
    .unwrap();
    assert_eq!((l.visibility_secs, l.statement_timeout_secs), (3, 2));
    // the roles that read the lease refuse a bad one
    let bad = [("COMMAND_STATEMENT_TIMEOUT_SECS", "30")];
    assert!(ApiConfig::from_env(env(&bad)).is_err());
    assert!(Config::from_env(env(&bad)).is_err());
    assert_eq!(Config::from_env(env(&[])).unwrap().lease, Lease::default());
}

#[test]
fn the_settings_of_another_role_are_ignored() {
    BatchWorkerConfig::from_env(env(&[("COMMAND_ADDR", "garbage")])).unwrap();
    BatchWorkerConfig::from_env(env(&[("SWEEP_INTERVAL_SECS", "garbage")])).unwrap();
    // the sweep reads the batch settings (for retention), so it takes the api's pool size
    SweepConfig::from_env(env(&[("API_DB_CONNECTIONS", "garbage")])).unwrap();
    ApiConfig::from_env(env(&[("BATCH_WORKERS", "garbage"), ("HEALTH_ADDR", "x")])).unwrap();
    MigrateConfig::from_env(env(&[("CLOCK", "lunar"), ("PRODUCT_PATH", "")])).unwrap();
}

#[test]
fn no_role_shows_the_url_or_the_token_in_debug() {
    let shown = [
        format!("{:?}", MigrateConfig::from_env(env(&[])).unwrap()),
        format!("{:?}", ApiConfig::from_env(env(&[])).unwrap()),
        format!("{:?}", BatchWorkerConfig::from_env(env(&[])).unwrap()),
        format!("{:?}", SweepConfig::from_env(env(&[])).unwrap()),
        format!("{:?}", Config::from_env(env(&[])).unwrap()),
    ];
    for s in shown {
        assert!(!s.contains(TOKEN), "{s}");
        assert!(!s.contains("s3cret"), "{s}");
    }
}

#[test]
fn metrics_addr_is_optional_and_a_bad_one_is_named() {
    assert_eq!(Config::from_env(env(&[])).unwrap().metrics_addr, None);
    assert_eq!(
        Config::from_env(env(&[("METRICS_ADDR", "")]))
            .unwrap()
            .metrics_addr,
        None
    );
    assert_eq!(
        Config::from_env(env(&[("METRICS_ADDR", "0.0.0.0:9100")]))
            .unwrap()
            .metrics_addr,
        Some("0.0.0.0:9100".parse().unwrap())
    );
    let e = Config::from_env(env(&[("METRICS_ADDR", "nine-thousand")])).unwrap_err();
    assert!(e.contains("METRICS_ADDR"), "{e}");
}

#[test]
fn every_role_but_migrate_reads_the_metrics_addr() {
    let set = || env(&[("METRICS_ADDR", "127.0.0.1:9100")]);
    let addr = Some("127.0.0.1:9100".parse().unwrap());
    assert_eq!(ApiConfig::from_env(set()).unwrap().metrics_addr, addr);
    assert_eq!(
        BatchWorkerConfig::from_env(set()).unwrap().metrics_addr,
        addr
    );
    assert_eq!(SweepConfig::from_env(set()).unwrap().metrics_addr, addr);
    assert_eq!(Config::from_env(set()).unwrap().metrics_addr, addr);
    assert_eq!(ApiConfig::from_env(env(&[])).unwrap().metrics_addr, None);
    assert_eq!(
        BatchWorkerConfig::from_env(env(&[])).unwrap().metrics_addr,
        None
    );
    assert_eq!(SweepConfig::from_env(env(&[])).unwrap().metrics_addr, None);
    let bad = || env(&[("METRICS_ADDR", "nine-thousand")]);
    for e in [
        ApiConfig::from_env(bad()).unwrap_err(),
        BatchWorkerConfig::from_env(bad()).unwrap_err(),
        SweepConfig::from_env(bad()).unwrap_err(),
        Config::from_env(bad()).unwrap_err(),
    ] {
        assert!(e.contains("METRICS_ADDR"), "{e}");
    }
    MigrateConfig::from_env(bad()).unwrap();
}

#[test]
fn api_db_connections_is_1_to_64_default_8() {
    assert_eq!(ApiConfig::from_env(env(&[])).unwrap().api_db_connections, 8);
    assert_eq!(Config::from_env(env(&[])).unwrap().api_db_connections, 8);
    for n in ["1", "8", "16", "64"] {
        let pairs = [("API_DB_CONNECTIONS", n)];
        let want: usize = n.parse().unwrap();
        assert_eq!(
            ApiConfig::from_env(env(&pairs)).unwrap().api_db_connections,
            want
        );
        assert_eq!(
            Config::from_env(env(&pairs)).unwrap().api_db_connections,
            want
        );
    }
    for bad in ["0", "65", "-1", "many", ""] {
        let pairs = [("API_DB_CONNECTIONS", bad)];
        let e = ApiConfig::from_env(env(&pairs)).unwrap_err();
        assert!(e.contains("API_DB_CONNECTIONS"), "{bad:?}: {e}");
        let e = Config::from_env(env(&pairs)).unwrap_err();
        assert!(e.contains("API_DB_CONNECTIONS"), "{bad:?}: {e}");
    }
    // the api's setting only
    BatchWorkerConfig::from_env(env(&[("API_DB_CONNECTIONS", "0")])).unwrap();
}

#[test]
fn prepared_statements_is_on_or_off_default_on() {
    assert!(ApiConfig::from_env(env(&[])).unwrap().prepared_statements);
    assert!(
        BatchWorkerConfig::from_env(env(&[]))
            .unwrap()
            .prepared_statements
    );
    assert!(Config::from_env(env(&[])).unwrap().prepared_statements);
    for (v, want) in [("on", true), ("off", false)] {
        let pairs = [("PREPARED_STATEMENTS", v)];
        assert_eq!(
            ApiConfig::from_env(env(&pairs))
                .unwrap()
                .prepared_statements,
            want
        );
        assert_eq!(
            BatchWorkerConfig::from_env(env(&pairs))
                .unwrap()
                .prepared_statements,
            want
        );
        assert_eq!(
            Config::from_env(env(&pairs)).unwrap().prepared_statements,
            want
        );
    }
    for bad in ["ON", "true", "1", "yes", ""] {
        let pairs = [("PREPARED_STATEMENTS", bad)];
        for e in [
            ApiConfig::from_env(env(&pairs)).unwrap_err(),
            BatchWorkerConfig::from_env(env(&pairs)).unwrap_err(),
            Config::from_env(env(&pairs)).unwrap_err(),
        ] {
            assert!(e.contains("PREPARED_STATEMENTS"), "{bad:?}: {e}");
        }
    }
    // the sweep and migrate run no hot path
    SweepConfig::from_env(env(&[("PREPARED_STATEMENTS", "maybe")])).unwrap();
}

#[test]
fn api_request_deadline_ms_is_at_least_100_default_5000() {
    assert_eq!(
        ApiConfig::from_env(env(&[])).unwrap().deadline,
        Duration::from_millis(5000)
    );
    assert_eq!(
        Config::from_env(env(&[])).unwrap().deadline,
        Duration::from_millis(5000)
    );
    for ms in ["100", "250", "5000", "60000"] {
        let pairs = [("API_REQUEST_DEADLINE_MS", ms)];
        let want = Duration::from_millis(ms.parse().unwrap());
        assert_eq!(ApiConfig::from_env(env(&pairs)).unwrap().deadline, want);
        assert_eq!(Config::from_env(env(&pairs)).unwrap().deadline, want);
    }
    for bad in ["99", "0", "-1", "soon", "1.5", ""] {
        let pairs = [("API_REQUEST_DEADLINE_MS", bad)];
        for e in [
            ApiConfig::from_env(env(&pairs)).unwrap_err(),
            Config::from_env(env(&pairs)).unwrap_err(),
        ] {
            assert!(e.contains("API_REQUEST_DEADLINE_MS"), "{bad:?}: {e}");
        }
    }
    // the api's setting only
    BatchWorkerConfig::from_env(env(&[("API_REQUEST_DEADLINE_MS", "0")])).unwrap();
    SweepConfig::from_env(env(&[("API_REQUEST_DEADLINE_MS", "0")])).unwrap();
}

/// The api's connections run ledger transactions in the candidates, so the api reads the same
/// lease (`COMMAND_STATEMENT_TIMEOUT_SECS`) the workers do.
#[test]
fn the_api_reads_the_lease_too() {
    assert_eq!(
        ApiConfig::from_env(env(&[])).unwrap().lease,
        Lease::default()
    );
    let a = ApiConfig::from_env(env(&[
        ("COMMAND_VISIBILITY_SECS", "60"),
        ("COMMAND_STATEMENT_TIMEOUT_SECS", "15"),
    ]))
    .unwrap();
    assert_eq!(
        a.lease,
        Lease {
            visibility_secs: 60,
            statement_timeout_secs: 15
        }
    );
    let e = ApiConfig::from_env(env(&[("COMMAND_STATEMENT_TIMEOUT_SECS", "30")])).unwrap_err();
    assert!(e.contains("COMMAND_STATEMENT_TIMEOUT_SECS"), "{e}");
}

/// The query listener is opt-in, and refuses the command listener's address (account UI
/// spec, D1).
#[test]
fn the_query_listener_is_off_unless_asked() {
    let c = Config::from_env(env(&[])).unwrap();
    assert_eq!((c.query_addr, c.query_database_url), (None, None));
    let c = Config::from_env(env(&[("QUERY_ADDR", "")])).unwrap();
    assert_eq!(c.query_addr, None);
    let c = Config::from_env(env(&[
        ("QUERY_ADDR", "0.0.0.0:8082"),
        ("QUERY_DATABASE_URL", "postgres://reader@db/ledger"),
    ]))
    .unwrap();
    assert_eq!(c.query_addr, Some("0.0.0.0:8082".parse().unwrap()));
    assert_eq!(
        c.query_database_url.as_deref(),
        Some("postgres://reader@db/ledger")
    );
    assert!(!format!("{c:?}").contains("reader@db"));
    let a = ApiConfig::from_env(env(&[("QUERY_ADDR", "127.0.0.1:8082")])).unwrap();
    assert_eq!(a.query_addr, Some("127.0.0.1:8082".parse().unwrap()));
    let e = Config::from_env(env(&[("QUERY_ADDR", "0.0.0.0:8080")])).unwrap_err();
    assert!(e.contains("QUERY_ADDR"), "{e}");
    let e = Config::from_env(env(&[("QUERY_ADDR", "nonsense")])).unwrap_err();
    assert!(e.contains("QUERY_ADDR"), "{e}");
    // port 0 asks the kernel for a port: never the same as the command listener's
    let c = Config::from_env(env(&[
        ("COMMAND_ADDR", "127.0.0.1:0"),
        ("QUERY_ADDR", "127.0.0.1:0"),
    ]))
    .unwrap();
    assert!(c.query_addr.is_some());
}

#[test]
fn batch_settings_default_to_the_spec_and_refuse_values_outside_their_ranges() {
    use service::config::{BatchConfig, UploadConfig};
    let none = |_: &str| None;
    let b = BatchConfig::from_env(none).unwrap();
    assert_eq!(
        (b.workers, b.group, b.lock_retries, b.max_failed_passes),
        (8, 10, 5, 5)
    );
    assert_eq!(b.poll, std::time::Duration::from_secs(1));
    assert_eq!(b.backoff, std::time::Duration::from_secs(5));
    assert_eq!(b.retention_days, 30);
    let u = UploadConfig::from_env(none).unwrap();
    assert_eq!((u.connections, u.max_uploads), (2, 2));
    assert_eq!(u.limits, intake::batch::Limits::default());
    assert_eq!(u.limits.max_bytes, 256 * 1024 * 1024);
    assert_eq!(u.deadline, std::time::Duration::from_secs(30 * 60));
    for (name, bad) in [
        ("BATCH_GROUP", "51"),
        ("BATCH_GROUP", "0"),
        ("BATCH_WORKERS", "0"),
        ("BATCH_LOCK_RETRIES", "0"),
        ("BATCH_MAX_FAILED_PASSES", "0"),
        ("BATCH_POLL_MS", "5"),
        ("BATCH_BACKOFF_MS", "5"),
        ("BATCH_RETENTION_DAYS", "0"),
    ] {
        let var = |k: &str| (k == name).then(|| bad.to_string());
        let e = BatchConfig::from_env(var).unwrap_err();
        assert!(e.contains(name), "{name}={bad}: {e}");
    }
    for (name, bad) in [
        ("BATCH_UPLOAD_CONNECTIONS", "0"),
        ("BATCH_MAX_UPLOADS", "0"),
        ("BATCH_MAX_LINE_BYTES", "10"),
    ] {
        let var = |k: &str| (k == name).then(|| bad.to_string());
        assert!(UploadConfig::from_env(var).unwrap_err().contains(name));
    }
}

#[test]
fn the_batch_worker_role_is_named_batch_worker() {
    assert_eq!(
        Role::from_arg(Some("batch-worker")).unwrap(),
        Role::BatchWorker
    );
    assert_eq!(Role::BatchWorker.name(), "batch-worker");
}

/// More uploads than upload connections would leave an upload waiting for a connection while it
/// holds its permit: the settings are refused at start-up.
#[test]
fn more_uploads_than_upload_connections_is_refused() {
    use service::config::UploadConfig;
    let var = |k: &str| match k {
        "BATCH_UPLOAD_CONNECTIONS" => Some("2".to_string()),
        "BATCH_MAX_UPLOADS" => Some("3".to_string()),
        _ => None,
    };
    let e = UploadConfig::from_env(var).unwrap_err();
    assert!(
        e.contains("BATCH_MAX_UPLOADS") && e.contains("BATCH_UPLOAD_CONNECTIONS"),
        "{e}"
    );
}

#[test]
fn the_batch_worker_role_reads_the_batch_settings_and_the_api_its_uploads() {
    use service::config::{BatchConfig, BatchWorkerConfig, UploadConfig};
    let c = BatchWorkerConfig::from_env(env(&[("BATCH_WORKERS", "3")])).unwrap();
    assert_eq!(c.batch.workers, 3);
    assert_eq!(c.health_addr, "0.0.0.0:8080".parse().unwrap());
    assert!(!format!("{c:?}").contains("s3cret"));
    let a = ApiConfig::from_env(env(&[("BATCH_MAX_UPLOADS", "1")])).unwrap();
    assert_eq!(a.upload.max_uploads, 1);
    let all = Config::from_env(env(&[])).unwrap();
    assert_eq!(all.batch, BatchConfig::default());
    assert_eq!(all.upload, UploadConfig::default());
    let s = SweepConfig::from_env(env(&[("BATCH_RETENTION_DAYS", "7")])).unwrap();
    assert_eq!(s.batch_retention_days, 7);
}

#[test]
fn the_batch_rate_cap_is_off_by_default_and_shared_by_the_workers() {
    use service::config::BatchConfig;
    let b = BatchConfig::from_env(|_| None).unwrap();
    assert_eq!((b.max_lines_per_s, b.pace()), (0, Duration::ZERO));
    let cap =
        |v: &'static str| move |k: &str| (k == "BATCH_MAX_LINES_PER_S").then(|| v.to_string());
    // 8 workers share 800 lines/s: 10 ms a line each
    assert_eq!(
        BatchConfig::from_env(cap("800"))
            .unwrap()
            .pace()
            .as_micros(),
        10_000
    );
    // a group's sleep at most 10 s: group 10 × 8 workers ≤ 10 × the cap
    assert!(BatchConfig::from_env(cap("8")).is_ok());
    let e = BatchConfig::from_env(cap("7")).unwrap_err();
    assert!(e.contains("BATCH_MAX_LINES_PER_S"), "{e}");
}
