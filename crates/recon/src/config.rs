//! `hptp-recon`'s settings, from its environment: the runner's `Config` and its `Store`, and
//! recon by query's [`RunConfig`] (plan 9b, Task 5), which `main` switches to in Task 6.
//! An empty variable counts as unset. The S3 credentials and region are object_store's `AWS_*`
//! variables, read by `AmazonS3Builder::from_env`.
use crate::adapters::gl::GlSource;
use crate::adapters::readstore::ReadStoreSource;
use crate::check::Source;
use crate::error::ReconError;
use crate::runner::{self, first_day};
use crate::store::Store;
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

/// What the process runs: the runner's settings, and the bucket holding its checkpoint and
/// reports.
pub struct Config {
    pub runner: runner::Config,
    pub store: Store,
    /// `METRICS_ADDR`: where `GET /metrics` is served; unset or empty, no endpoint.
    pub metrics_addr: Option<std::net::SocketAddr>,
}

fn bad(msg: impl Into<String>) -> ReconError {
    ReconError::Config(msg.into())
}

/// A bucket through `AmazonS3Builder::from_env()`; with `endpoint` (`S3_ENDPOINT`, MinIO and
/// the like): path-style requests, and plain HTTP if it starts with `http://`.
fn bucket(name: &str, endpoint: Option<&str>) -> Result<Arc<dyn ObjectStore>, ReconError> {
    let mut b = AmazonS3Builder::from_env().with_bucket_name(name);
    if let Some(e) = endpoint {
        b = b
            .with_endpoint(e)
            .with_virtual_hosted_style_request(false)
            .with_allow_http(e.starts_with("http://"));
    }
    let built = b.build().map_err(|e| bad(format!("bucket {name}: {e}")))?;
    Ok(Arc::new(built))
}

/// Recon by query's settings (plan 9b, Task 5): what [`crate::run`] and [`crate::check`] take.
pub struct RunConfig {
    /// `LEDGER_READ_URL`: the ledger's primary, as `ledger_repair`; the lock is taken there.
    pub ledger_url: String,
    /// `PRODUCT_PATHS`, loaded.
    pub products: crate::ledger::Products,
    /// `GL_RULES_PATH`, loaded: the GL's own rules file.
    pub gl_rules: ::gl::rules::Rules,
    /// `GL_FIRST_DAY`.
    pub first_day: jiff::civil::Date,
    /// `RECON_BUCKET`, where the objects are written.
    pub recon: Arc<dyn ObjectStore>,
    /// `GL_BUCKET`.
    pub gl: Arc<dyn ObjectStore>,
    /// `MONGODB_URI` and `MONGODB_DATABASE` (default `readstore`).
    pub mongodb_uri: String,
    pub mongodb_database: String,
    /// `RECON_EVERY_SECS` (10): the time between passes.
    pub every: Duration,
    /// `RECON_SETTLE_SECS` (60; 0 allowed).
    pub settle: Duration,
    /// `RECON_CHUNK` (10000).
    pub chunk: i64,
    /// `RECON_OVERDUE_SECS` (3600).
    pub overdue: Duration,
    /// `ARCHIVE_BUCKET`: audited daily if set.
    pub archive: Option<Arc<dyn ObjectStore>>,
    /// `AUDIT_AFTER_MINUTES` (60).
    pub audit_after: jiff::SignedDuration,
    /// `METRICS_ADDR`.
    pub metrics_addr: Option<std::net::SocketAddr>,
    /// Process time, for settle and overdue.
    pub clock: Arc<dyn crate::pass::Elapsed>,
}

impl RunConfig {
    /// The settings from `get`, or the first bad one, named. Opening the buckets makes no
    /// request, and MongoDB is connected by the pass.
    pub fn from_env(get: impl Fn(&str) -> Option<String>) -> Result<RunConfig, ReconError> {
        let value = |k: &str| get(k).filter(|v| !v.is_empty());
        let required = |k: &str| value(k).ok_or_else(|| bad(format!("{k} is not set")));
        let number = |k: &str, default: u64, least: u64| -> Result<u64, ReconError> {
            match value(k) {
                None => Ok(default),
                Some(v) => match v.parse::<u64>() {
                    Ok(n) if n >= least => Ok(n),
                    _ => Err(bad(format!(
                        "{k}={v:?} is not a whole number of at least {least}"
                    ))),
                },
            }
        };
        let products = crate::ledger::Products::from_paths(&required("PRODUCT_PATHS")?)?;
        let rules_path = required("GL_RULES_PATH")?;
        let gl_rules = ::gl::rules::Rules::load(Path::new(&rules_path))
            .map_err(|e| bad(format!("GL_RULES_PATH {rules_path}: {e}")))?;
        let first = required("GL_FIRST_DAY")?;
        let first_day = first
            .parse()
            .map_err(|e| bad(format!("GL_FIRST_DAY {first}: {e}")))?;
        let chunk = number("RECON_CHUNK", 10_000, 1)?;
        let audit_minutes = number("AUDIT_AFTER_MINUTES", 60, 1)?;
        let endpoint = value("S3_ENDPOINT");
        let endpoint = endpoint.as_deref();
        let archive = match value("ARCHIVE_BUCKET") {
            Some(name) => Some(bucket(&name, endpoint)?),
            None => None,
        };
        Ok(RunConfig {
            ledger_url: required("LEDGER_READ_URL")?,
            products,
            gl_rules,
            first_day,
            recon: bucket(&required("RECON_BUCKET")?, endpoint)?,
            gl: bucket(&required("GL_BUCKET")?, endpoint)?,
            mongodb_uri: required("MONGODB_URI")?,
            mongodb_database: value("MONGODB_DATABASE").unwrap_or_else(|| "readstore".into()),
            every: Duration::from_secs(number("RECON_EVERY_SECS", 10, 1)?),
            settle: Duration::from_secs(number("RECON_SETTLE_SECS", 60, 0)?),
            chunk: i64::try_from(chunk).map_err(|_| bad(format!("RECON_CHUNK={chunk}")))?,
            overdue: Duration::from_secs(number("RECON_OVERDUE_SECS", 3600, 1)?),
            archive,
            audit_after: jiff::SignedDuration::from_mins(
                i64::try_from(audit_minutes)
                    .map_err(|e| bad(format!("AUDIT_AFTER_MINUTES: {e}")))?,
            ),
            metrics_addr: telemetry::addr_from(value("METRICS_ADDR")).map_err(bad)?,
            clock: Arc::new(crate::pass::Monotonic::new()),
        })
    }
}

impl Config {
    /// The settings from `get` (`std::env::var(..).ok()` in the binary), or the first bad one,
    /// named. Opening the MongoDB client and the buckets makes no request.
    pub async fn from_env(get: impl Fn(&str) -> Option<String>) -> Result<Config, ReconError> {
        let value = |k: &str| get(k).filter(|v| !v.is_empty());
        let required = |k: &str| value(k).ok_or_else(|| bad(format!("{k} is not set")));
        let or = |k: &str, d: &str| value(k).unwrap_or_else(|| d.to_string());
        let whole = |k: &str, default: u64| -> Result<u64, ReconError> {
            match value(k) {
                None => Ok(default),
                Some(v) => match v.parse::<u64>() {
                    Ok(n) if n >= 1 => Ok(n),
                    _ => Err(bad(format!(
                        "{k}={v:?} is not a whole number of at least 1"
                    ))),
                },
            }
        };
        let brokers = required("KAFKA_BROKERS")?;
        let repair_url = required("LEDGER_REPAIR_URL")?;
        let paths = required("PRODUCT_PATHS")?;
        let mut products = Vec::new();
        for p in paths.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let loaded = ledger::product::load(Path::new(p))
                .map_err(|e| bad(format!("PRODUCT_PATHS {p}: {e}")))?;
            products.push(loaded.product().clone());
        }
        if products.is_empty() {
            return Err(bad("PRODUCT_PATHS names no product"));
        }
        let first_day = first_day(|k| value(k))?;
        let settle_every = Duration::from_secs(whole("SETTLE_EVERY_SECS", 10)?);
        let audit_minutes = whole("AUDIT_AFTER_MINUTES", 60)?;
        let audit_after = jiff::SignedDuration::from_mins(
            i64::try_from(audit_minutes).map_err(|e| bad(format!("AUDIT_AFTER_MINUTES: {e}")))?,
        );
        let endpoint = value("S3_ENDPOINT");
        let endpoint = endpoint.as_deref();
        let store = Store::new(bucket(&required("RECON_BUCKET")?, endpoint)?);
        let gl = bucket(&required("GL_BUCKET")?, endpoint)?;
        let archive = match value("ARCHIVE_BUCKET") {
            Some(name) => Some(bucket(&name, endpoint)?),
            None => None,
        };
        let mut sources: Vec<Arc<dyn Source>> = vec![Arc::new(GlSource::new(gl))];
        if let Some(uri) = value("MONGODB_URI") {
            let database = or("MONGODB_DATABASE", "readstore");
            sources.push(Arc::new(ReadStoreSource::connect(&uri, &database).await?));
        }
        Ok(Config {
            runner: runner::Config {
                brokers,
                topic: or("KAFKA_TOPIC", "events"),
                repair_url,
                products,
                first_day,
                settle_every,
                archive,
                audit_after,
                sources,
            },
            store,
            metrics_addr: telemetry::addr_from(value("METRICS_ADDR")).map_err(bad)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn product() -> String {
        format!(
            "{}/../../products/everyday_savings.v2.json",
            env!("CARGO_MANIFEST_DIR")
        )
    }

    async fn from(vars: &[(&str, &str)]) -> Result<Config, ReconError> {
        let m: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        Config::from_env(|k| m.get(k).cloned()).await
    }

    fn base(product: &str) -> Vec<(String, String)> {
        [
            ("KAFKA_BROKERS", "k:9092"),
            ("LEDGER_REPAIR_URL", "postgres://repair@pg/ledger"),
            ("PRODUCT_PATHS", product),
            ("GL_FIRST_DAY", "2026-01-05"),
            ("RECON_BUCKET", "recon"),
            ("GL_BUCKET", "gl"),
            ("S3_ENDPOINT", "http://minio:9000"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .to_vec()
    }

    async fn with(extra: &[(&str, &str)]) -> Result<Config, ReconError> {
        let mut vars = base(&product());
        vars.extend(extra.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        let refs: Vec<(&str, &str)> = vars.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        from(&refs).await
    }

    #[tokio::test]
    async fn config_reads_every_setting() {
        let c = with(&[
            ("KAFKA_TOPIC", "t"),
            ("ARCHIVE_BUCKET", "archive"),
            ("MONGODB_URI", "mongodb://mongo:27017"),
            ("MONGODB_DATABASE", "rs"),
            ("SETTLE_EVERY_SECS", "3"),
            ("AUDIT_AFTER_MINUTES", "5"),
        ])
        .await
        .unwrap();
        let r = &c.runner;
        assert_eq!((r.brokers.as_str(), r.topic.as_str()), ("k:9092", "t"));
        assert_eq!(r.repair_url, "postgres://repair@pg/ledger");
        assert_eq!(r.products.len(), 1);
        assert_eq!(r.first_day.to_string(), "2026-01-05");
        assert_eq!(r.settle_every, Duration::from_secs(3));
        assert_eq!(r.audit_after, jiff::SignedDuration::from_mins(5));
        assert!(r.archive.is_some());
        assert_eq!(r.sources.len(), 2);
    }

    #[tokio::test]
    async fn metrics_addr_is_optional_and_a_bad_one_is_named() {
        assert_eq!(with(&[]).await.unwrap().metrics_addr, None);
        assert_eq!(
            with(&[("METRICS_ADDR", "")]).await.unwrap().metrics_addr,
            None
        );
        let c = with(&[("METRICS_ADDR", "0.0.0.0:9100")]).await.unwrap();
        assert_eq!(c.metrics_addr.map(|a| a.port()), Some(9100));
        let e = with(&[("METRICS_ADDR", "x")])
            .await
            .err()
            .expect("an error");
        assert!(e.to_string().contains("METRICS_ADDR"), "{e}");
    }

    #[tokio::test]
    async fn the_audit_and_readstore_are_optional() {
        let c = with(&[]).await.unwrap();
        let r = &c.runner;
        assert_eq!(r.topic, "events");
        assert_eq!(r.settle_every, Duration::from_secs(10));
        assert_eq!(r.audit_after, jiff::SignedDuration::from_mins(60));
        assert!(r.archive.is_none());
        assert_eq!(r.sources.len(), 1, "the GL only");
    }

    #[tokio::test]
    async fn a_missing_or_empty_required_setting_is_named() {
        for name in [
            "KAFKA_BROKERS",
            "LEDGER_REPAIR_URL",
            "PRODUCT_PATHS",
            "GL_FIRST_DAY",
            "RECON_BUCKET",
            "GL_BUCKET",
        ] {
            for empty in [false, true] {
                let mut vars = base(&product());
                vars.retain(|(k, _)| k != name);
                if empty {
                    vars.push((name.to_string(), String::new()));
                }
                let refs: Vec<(&str, &str)> =
                    vars.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
                let e = from(&refs).await.err().expect("an error").to_string();
                assert!(e.contains(name), "{name}: {e}");
            }
        }
    }

    fn gl_rules() -> String {
        format!(
            "{}/../../products/gl-rules.json",
            env!("CARGO_MANIFEST_DIR")
        )
    }

    fn run_base() -> Vec<(String, String)> {
        [
            ("LEDGER_READ_URL", "postgres://ledger_repair@pg/ledger"),
            ("PRODUCT_PATHS", &product()),
            ("GL_RULES_PATH", &gl_rules()),
            ("GL_FIRST_DAY", "2026-01-05"),
            ("RECON_BUCKET", "recon"),
            ("GL_BUCKET", "gl"),
            ("S3_ENDPOINT", "http://minio:9000"),
            ("MONGODB_URI", "mongodb://mongo:27017"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .to_vec()
    }

    fn run_with(extra: &[(&str, &str)], without: &str) -> Result<RunConfig, ReconError> {
        let mut vars: HashMap<String, String> = run_base().into_iter().collect();
        vars.remove(without);
        vars.extend(extra.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        RunConfig::from_env(|k| vars.get(k).cloned())
    }

    #[test]
    fn the_run_config_reads_every_setting_with_its_default() {
        let c = run_with(&[], "").unwrap();
        assert_eq!(c.ledger_url, "postgres://ledger_repair@pg/ledger");
        assert_eq!(c.products.all().count(), 1);
        assert_eq!(c.first_day.to_string(), "2026-01-05");
        assert_eq!(c.mongodb_database, "readstore");
        assert_eq!(c.every, Duration::from_secs(10));
        assert_eq!(c.settle, Duration::from_secs(60));
        assert_eq!(c.chunk, 10_000);
        assert_eq!(c.overdue, Duration::from_secs(3600));
        assert_eq!(c.audit_after, jiff::SignedDuration::from_mins(60));
        assert!(c.archive.is_none());
        assert_eq!(c.metrics_addr, None);
        let c = run_with(
            &[
                ("MONGODB_DATABASE", "rs"),
                ("RECON_EVERY_SECS", "2"),
                ("RECON_SETTLE_SECS", "0"),
                ("RECON_CHUNK", "3"),
                ("RECON_OVERDUE_SECS", "5"),
                ("ARCHIVE_BUCKET", "archive"),
                ("AUDIT_AFTER_MINUTES", "7"),
                ("METRICS_ADDR", "0.0.0.0:9100"),
            ],
            "",
        )
        .unwrap();
        assert_eq!(c.mongodb_database, "rs");
        assert_eq!(c.every, Duration::from_secs(2));
        assert_eq!(c.settle, Duration::ZERO);
        assert_eq!(c.chunk, 3);
        assert_eq!(c.overdue, Duration::from_secs(5));
        assert!(c.archive.is_some());
        assert_eq!(c.audit_after, jiff::SignedDuration::from_mins(7));
        assert_eq!(c.metrics_addr.map(|a| a.port()), Some(9100));
    }

    #[test]
    fn the_run_config_names_a_missing_or_bad_setting() {
        for name in [
            "LEDGER_READ_URL",
            "PRODUCT_PATHS",
            "GL_RULES_PATH",
            "GL_FIRST_DAY",
            "RECON_BUCKET",
            "GL_BUCKET",
            "MONGODB_URI",
        ] {
            let e = run_with(&[], name).err().expect("an error").to_string();
            assert!(e.contains(name), "{name}: {e}");
        }
        for (name, v) in [
            ("RECON_EVERY_SECS", "0"),
            ("RECON_CHUNK", "0"),
            ("RECON_OVERDUE_SECS", "0"),
            ("RECON_SETTLE_SECS", "-1"),
            ("RECON_SETTLE_SECS", "x"),
            ("GL_FIRST_DAY", "someday"),
            ("GL_RULES_PATH", "/no/such/rules.json"),
            ("METRICS_ADDR", "x"),
        ] {
            let e = run_with(&[(name, v)], "")
                .err()
                .expect("an error")
                .to_string();
            assert!(e.contains(name), "{name}={v}: {e}");
        }
    }

    #[tokio::test]
    async fn a_bad_number_or_product_is_named() {
        for name in ["SETTLE_EVERY_SECS", "AUDIT_AFTER_MINUTES"] {
            for bad in ["0", "ten", "-1"] {
                let e = with(&[(name, bad)]).await.err().expect("an error");
                assert!(e.to_string().contains(name), "{e}");
            }
        }
        let e = with(&[("PRODUCT_PATHS", "/no/such/product.json")])
            .await
            .err()
            .expect("an error");
        assert!(e.to_string().contains("/no/such/product.json"), "{e}");
    }
}
