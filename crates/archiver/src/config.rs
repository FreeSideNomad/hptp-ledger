//! The archiver's settings, from the environment. An empty variable counts as unset.
use std::time::Duration;

/// The settings. It holds no secret: the S3 credentials are object_store's `AWS_*` variables,
/// read by the binary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// `KAFKA_BROKERS`: bootstrap servers.
    pub brokers: String,
    /// `ARCHIVER_GROUP`: the consumer group holding the committed offsets.
    pub group: String,
    /// `S3_BUCKET`.
    pub bucket: String,
    /// `S3_ENDPOINT`: an S3-compatible endpoint such as MinIO; `None` for AWS.
    pub endpoint: Option<String>,
    /// `ARCHIVE_MAX_EVENTS`: the most rows in one file.
    pub max_events: usize,
    /// `ARCHIVE_MAX_AGE_SECS`: the longest a batch stays open.
    pub max_age: Duration,
    /// `METRICS_ADDR`: where `GET /metrics` is served; unset or empty, no endpoint.
    pub metrics_addr: Option<std::net::SocketAddr>,
}

impl Config {
    /// The settings from `lookup` (`std::env::var(..).ok()` in the binary), or the first bad
    /// variable, named.
    pub fn from_env(lookup: impl Fn(&str) -> Option<String>) -> Result<Config, String> {
        let get = |k: &str| lookup(k).filter(|v| !v.is_empty());
        let required = |k: &str| get(k).ok_or_else(|| format!("{k} is not set"));
        let positive = |k: &str, default: u64| -> Result<u64, String> {
            match get(k) {
                None => Ok(default),
                Some(v) => match v.parse::<u64>() {
                    Ok(n) if n >= 1 => Ok(n),
                    _ => Err(format!("{k}={v:?} is not a whole number of at least 1")),
                },
            }
        };
        Ok(Config {
            brokers: required("KAFKA_BROKERS")?,
            group: get("ARCHIVER_GROUP").unwrap_or_else(|| "archiver".into()),
            bucket: required("S3_BUCKET")?,
            endpoint: get("S3_ENDPOINT"),
            max_events: usize::try_from(positive("ARCHIVE_MAX_EVENTS", 100_000)?)
                .map_err(|e| format!("ARCHIVE_MAX_EVENTS: {e}"))?,
            max_age: Duration::from_secs(positive("ARCHIVE_MAX_AGE_SECS", 300)?),
            metrics_addr: telemetry::addr_from(get("METRICS_ADDR"))?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn from(vars: &[(&str, &str)]) -> Result<Config, String> {
        let m: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        Config::from_env(|k| m.get(k).cloned())
    }

    const BASE: [(&str, &str); 2] = [("KAFKA_BROKERS", "k:9092"), ("S3_BUCKET", "archive")];

    #[test]
    fn the_defaults() {
        assert_eq!(
            from(&BASE).unwrap(),
            Config {
                brokers: "k:9092".into(),
                group: "archiver".into(),
                bucket: "archive".into(),
                endpoint: None,
                max_events: 100_000,
                max_age: Duration::from_secs(300),
                metrics_addr: None,
            }
        );
    }

    #[test]
    fn every_setting() {
        let c = from(&[
            ("KAFKA_BROKERS", "k:9092"),
            ("S3_BUCKET", "archive"),
            ("ARCHIVER_GROUP", "g"),
            ("S3_ENDPOINT", "http://minio:9000"),
            ("ARCHIVE_MAX_EVENTS", "4"),
            ("ARCHIVE_MAX_AGE_SECS", "1"),
        ])
        .unwrap();
        assert_eq!(c.group, "g");
        assert_eq!(c.endpoint.as_deref(), Some("http://minio:9000"));
        assert_eq!((c.max_events, c.max_age), (4, Duration::from_secs(1)));
    }

    #[test]
    fn metrics_addr_is_optional_and_a_bad_one_is_named() {
        let mut vars = BASE.to_vec();
        vars.push(("METRICS_ADDR", ""));
        assert_eq!(from(&vars).unwrap().metrics_addr, None);
        vars.push(("METRICS_ADDR", "0.0.0.0:9100"));
        let c = from(&vars).unwrap();
        assert_eq!(c.metrics_addr.map(|a| a.port()), Some(9100));
        let mut vars = BASE.to_vec();
        vars.push(("METRICS_ADDR", "nine-thousand"));
        assert!(from(&vars).unwrap_err().contains("METRICS_ADDR"));
    }

    #[test]
    fn a_required_variable_missing_or_empty_is_named() {
        assert!(
            from(&[("S3_BUCKET", "a")])
                .unwrap_err()
                .contains("KAFKA_BROKERS")
        );
        assert!(
            from(&[("KAFKA_BROKERS", "k"), ("S3_BUCKET", "")])
                .unwrap_err()
                .contains("S3_BUCKET")
        );
    }

    #[test]
    fn an_empty_optional_variable_is_its_default() {
        let mut vars = BASE.to_vec();
        vars.extend([("S3_ENDPOINT", ""), ("ARCHIVE_MAX_EVENTS", "")]);
        let c = from(&vars).unwrap();
        assert_eq!((c.endpoint, c.max_events), (None, 100_000));
    }

    #[test]
    fn a_zero_or_a_non_number_is_refused() {
        for bad in ["0", "ten", "-1", "1.5"] {
            let mut vars = BASE.to_vec();
            vars.push(("ARCHIVE_MAX_EVENTS", bad));
            assert!(from(&vars).unwrap_err().contains("ARCHIVE_MAX_EVENTS"));
            let mut vars = BASE.to_vec();
            vars.push(("ARCHIVE_MAX_AGE_SECS", bad));
            assert!(from(&vars).unwrap_err().contains("ARCHIVE_MAX_AGE_SECS"));
        }
    }
}
