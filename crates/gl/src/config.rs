//! `hptp-gl`'s settings (plan 8, "Settings").
use crate::GlError;
use jiff::civil::Date;
use std::fmt;
use std::path::PathBuf;

#[derive(Clone)]
pub struct Config {
    /// The GL's own database.
    pub database_url: String,
    /// The ledger's primary as the read-only repair role (contract 3).
    pub ledger_repair_url: String,
    pub product_path: PathBuf,
    pub brokers: String,
    pub group: String,
    pub rules_path: PathBuf,
    pub bucket: String,
    pub batch: usize,
    pub first_day: Option<Date>,
    /// `METRICS_ADDR`: where `GET /metrics` is served; unset or empty, no endpoint.
    pub metrics_addr: Option<std::net::SocketAddr>,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("product_path", &self.product_path)
            .field("brokers", &self.brokers)
            .field("group", &self.group)
            .field("rules_path", &self.rules_path)
            .field("bucket", &self.bucket)
            .field("batch", &self.batch)
            .field("first_day", &self.first_day)
            .finish_non_exhaustive()
    }
}

impl Config {
    pub fn from_env() -> Result<Config, GlError> {
        Config::from_lookup(|k| std::env::var(k).ok())
    }

    /// The settings from `get`, which returns a variable's value.
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Config, GlError> {
        let required = |k: &str| {
            get(k)
                .filter(|v| !v.is_empty())
                .ok_or_else(|| GlError::Config(format!("{k} is required")))
        };
        let batch = match get("GL_BATCH") {
            // gl-perf: a turn upserts each account once, so a larger batch writes fewer records
            None => 5000,
            Some(v) => match v.parse::<usize>() {
                Ok(n) if n >= 1 => n,
                _ => return Err(GlError::Config(format!("GL_BATCH must be at least 1: {v}"))),
            },
        };
        let first_day = get("GL_FIRST_DAY")
            .map(|v| {
                v.parse()
                    .map_err(|e| GlError::Config(format!("GL_FIRST_DAY {v}: {e}")))
            })
            .transpose()?;
        Ok(Config {
            database_url: required("DATABASE_URL")?,
            ledger_repair_url: required("LEDGER_REPAIR_URL")?,
            product_path: required("PRODUCT_PATH")?.into(),
            brokers: required("KAFKA_BROKERS")?,
            group: get("KAFKA_GROUP").unwrap_or_else(|| "gl".into()),
            rules_path: required("GL_RULES_PATH")?.into(),
            bucket: required("GL_BUCKET")?,
            batch,
            first_day,
            metrics_addr: telemetry::addr_from(get("METRICS_ADDR")).map_err(GlError::Config)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn vars(extra: &[(&str, &str)], without: &[&str]) -> Result<Config, GlError> {
        let mut m: HashMap<&str, &str> = [
            ("DATABASE_URL", "postgres://gl:secret@db/gl"),
            (
                "LEDGER_REPAIR_URL",
                "postgres://repair:secret@ledger/ledger",
            ),
            ("PRODUCT_PATH", "/p.json"),
            ("KAFKA_BROKERS", "k:9092"),
            ("GL_RULES_PATH", "/r.json"),
            ("GL_BUCKET", "gl"),
        ]
        .into_iter()
        .collect();
        m.extend(extra.iter().copied());
        for k in without {
            m.remove(k);
        }
        Config::from_lookup(|k| m.get(k).map(|v| v.to_string()))
    }

    #[test]
    fn defaults_and_required_variables() {
        let c = vars(&[], &[]).unwrap();
        assert_eq!((c.group.as_str(), c.batch, c.first_day), ("gl", 5000, None));
        for k in [
            "DATABASE_URL",
            "LEDGER_REPAIR_URL",
            "PRODUCT_PATH",
            "KAFKA_BROKERS",
            "GL_RULES_PATH",
            "GL_BUCKET",
        ] {
            assert!(
                matches!(vars(&[], &[k]), Err(GlError::Config(m)) if m.contains(k)),
                "{k}"
            );
        }
        let c = vars(&[("GL_FIRST_DAY", "2027-01-04"), ("KAFKA_GROUP", "g")], &[]).unwrap();
        assert_eq!(c.first_day, Some("2027-01-04".parse().unwrap()));
        assert_eq!(c.group, "g");
    }

    #[test]
    fn metrics_addr_is_optional_and_a_bad_one_is_named() {
        assert_eq!(vars(&[], &[]).unwrap().metrics_addr, None);
        assert_eq!(
            vars(&[("METRICS_ADDR", "")], &[]).unwrap().metrics_addr,
            None
        );
        let c = vars(&[("METRICS_ADDR", "0.0.0.0:9100")], &[]).unwrap();
        assert_eq!(c.metrics_addr.map(|a| a.port()), Some(9100));
        assert!(
            matches!(vars(&[("METRICS_ADDR", "x")], &[]), Err(GlError::Config(m)) if m.contains("METRICS_ADDR"))
        );
    }

    #[test]
    fn the_batch_is_at_least_one() {
        assert!(vars(&[("GL_BATCH", "0")], &[]).is_err());
        assert!(vars(&[("GL_BATCH", "x")], &[]).is_err());
        assert_eq!(vars(&[("GL_BATCH", "1")], &[]).unwrap().batch, 1);
    }

    #[test]
    fn debug_leaves_out_the_database_urls() {
        let s = format!("{:?}", vars(&[], &[]).unwrap());
        assert!(!s.contains("secret"), "{s}");
        assert!(s.contains("k:9092"));
    }
}
