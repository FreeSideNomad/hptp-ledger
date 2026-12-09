use ledger::clock::Clock;
use service::config::Config;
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
    assert_eq!(c.workers, 4);
    assert_eq!(c.clock, Clock::Wall);
    assert_eq!(c.sweep_interval, Duration::from_secs(60));
    let c = Config::from_env(env(&[
        ("COMMAND_ADDR", "127.0.0.1:9000"),
        ("WORKERS", "8"),
        ("CLOCK", "simulated"),
        ("SWEEP_INTERVAL_SECS", "5"),
    ]))
    .unwrap();
    assert_eq!(
        (c.command_addr.port(), c.workers, c.clock, c.sweep_interval),
        (9000, 8, Clock::Simulated, Duration::from_secs(5))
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
        (vec![("WORKERS", "0")], "WORKERS"),
        (vec![("WORKERS", "many")], "WORKERS"),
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
    assert!(shown.contains("workers: 4"), "{shown}");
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
