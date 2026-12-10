//! The settings of `hptp-readstore`, from its environment.
use std::fmt;

/// `READSTORE_BATCH` when unset.
pub const DEFAULT_BATCH: usize = 5_000;

#[derive(Clone)]
pub struct Config {
    pub brokers: String,
    pub topic: String,
    pub group_id: String,
    pub mongodb_uri: String,
    pub mongodb_database: String,
    /// The ledger's primary, as the read-only role (contract 3).
    pub ledger_repair_url: String,
    pub product_path: String,
    /// `METRICS_ADDR`: where `GET /metrics` is served; unset or empty, no endpoint.
    pub metrics_addr: Option<std::net::SocketAddr>,
    /// `READSTORE_BATCH`: the most messages one batch handles; at least 1.
    pub batch: usize,
}

impl fmt::Debug for Config {
    /// Leaves out both URLs, which may hold passwords.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("brokers", &self.brokers)
            .field("topic", &self.topic)
            .field("group_id", &self.group_id)
            .field("mongodb_database", &self.mongodb_database)
            .field("product_path", &self.product_path)
            .field("batch", &self.batch)
            .finish_non_exhaustive()
    }
}

impl Config {
    pub fn from_env() -> Result<Config, String> {
        Config::from_vars(|k| std::env::var(k).ok())
    }

    /// The settings from `get`; an empty value counts as missing.
    pub fn from_vars(get: impl Fn(&str) -> Option<String>) -> Result<Config, String> {
        let value = |k: &str| get(k).filter(|v| !v.is_empty());
        let required = |k: &str| value(k).ok_or_else(|| format!("{k} is not set"));
        let or = |k: &str, default: &str| value(k).unwrap_or_else(|| default.to_string());
        Ok(Config {
            brokers: required("KAFKA_BROKERS")?,
            topic: or("KAFKA_TOPIC", "events"),
            group_id: or("KAFKA_GROUP_ID", "readstore"),
            mongodb_uri: required("MONGODB_URI")?,
            mongodb_database: or("MONGODB_DATABASE", "readstore"),
            ledger_repair_url: required("LEDGER_REPAIR_URL")?,
            product_path: required("PRODUCT_PATH")?,
            metrics_addr: telemetry::addr_from(value("METRICS_ADDR"))?,
            batch: match value("READSTORE_BATCH") {
                None => DEFAULT_BATCH,
                Some(v) => {
                    v.parse().ok().filter(|n: &usize| *n >= 1).ok_or_else(|| {
                        format!("READSTORE_BATCH is not a count of at least 1: {v}")
                    })?
                }
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn vars(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let m: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |k| m.get(k).cloned()
    }

    const REQUIRED: [(&str, &str); 4] = [
        ("KAFKA_BROKERS", "kafka:9092"),
        ("MONGODB_URI", "mongodb://user:secret@mongo"),
        ("LEDGER_REPAIR_URL", "postgres://repair:secret@pg/ledger"),
        ("PRODUCT_PATH", "/products/v2.json"),
    ];

    #[test]
    fn the_defaults() {
        let c = Config::from_vars(vars(&REQUIRED)).unwrap();
        assert_eq!(c.brokers, "kafka:9092");
        assert_eq!(c.topic, "events");
        assert_eq!(c.group_id, "readstore");
        assert_eq!(c.mongodb_database, "readstore");
        assert_eq!(c.mongodb_uri, "mongodb://user:secret@mongo");
        assert_eq!(c.ledger_repair_url, "postgres://repair:secret@pg/ledger");
        assert_eq!(c.product_path, "/products/v2.json");
        let mut all = REQUIRED.to_vec();
        all.extend([
            ("KAFKA_TOPIC", "t"),
            ("KAFKA_GROUP_ID", "g"),
            ("MONGODB_DATABASE", "d"),
        ]);
        let c = Config::from_vars(vars(&all)).unwrap();
        assert_eq!((c.topic.as_str(), c.group_id.as_str()), ("t", "g"));
        assert_eq!(c.mongodb_database, "d");
    }

    #[test]
    fn metrics_addr_is_optional_and_a_bad_one_is_named() {
        let c = Config::from_vars(vars(&REQUIRED)).unwrap();
        assert_eq!(c.metrics_addr, None);
        let mut v = REQUIRED.to_vec();
        v.push(("METRICS_ADDR", ""));
        assert_eq!(Config::from_vars(vars(&v)).unwrap().metrics_addr, None);
        v.push(("METRICS_ADDR", "0.0.0.0:9100"));
        let c = Config::from_vars(vars(&v)).unwrap();
        assert_eq!(c.metrics_addr.map(|a| a.port()), Some(9100));
        let mut v = REQUIRED.to_vec();
        v.push(("METRICS_ADDR", "x"));
        assert!(
            Config::from_vars(vars(&v))
                .unwrap_err()
                .contains("METRICS_ADDR")
        );
    }

    #[test]
    fn a_missing_or_empty_setting_is_an_error_naming_it() {
        for (name, _) in REQUIRED {
            let without: Vec<_> = REQUIRED
                .iter()
                .copied()
                .filter(|(k, _)| *k != name)
                .collect();
            let e = Config::from_vars(vars(&without)).unwrap_err();
            assert!(e.contains(name), "{e}");
            let mut empty = without.clone();
            empty.push((name, ""));
            let e = Config::from_vars(vars(&empty)).unwrap_err();
            assert!(e.contains(name), "{e}");
        }
        let mut empty_default = REQUIRED.to_vec();
        empty_default.push(("KAFKA_TOPIC", ""));
        assert_eq!(
            Config::from_vars(vars(&empty_default)).unwrap().topic,
            "events"
        );
    }

    #[test]
    fn batch_defaults_to_5000_and_a_bad_one_is_named() {
        let c = Config::from_vars(vars(&REQUIRED)).unwrap();
        assert_eq!(c.batch, 5_000);
        let mut v = REQUIRED.to_vec();
        v.push(("READSTORE_BATCH", ""));
        assert_eq!(Config::from_vars(vars(&v)).unwrap().batch, 5_000);
        let mut v = REQUIRED.to_vec();
        v.push(("READSTORE_BATCH", "4"));
        assert_eq!(Config::from_vars(vars(&v)).unwrap().batch, 4);
        for bad in ["0", "x", "-1", "1.5"] {
            let mut v = REQUIRED.to_vec();
            v.push(("READSTORE_BATCH", bad));
            let e = Config::from_vars(vars(&v)).unwrap_err();
            assert!(e.contains("READSTORE_BATCH"), "{bad}: {e}");
        }
    }

    #[test]
    fn debug_shows_neither_url() {
        let c = Config::from_vars(vars(&REQUIRED)).unwrap();
        let shown = format!("{c:?}");
        assert!(!shown.contains("secret"), "{shown}");
        assert!(shown.contains("kafka:9092"));
    }
}
