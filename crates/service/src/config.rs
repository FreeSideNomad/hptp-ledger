//! The service's settings, from the environment.
use ledger::clock::Clock;
use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

/// The shortest operator token accepted.
pub const MIN_TOKEN_LEN: usize = 16;

#[derive(Clone, PartialEq)]
pub struct Config {
    /// `DATABASE_URL`, required.
    pub database_url: String,
    /// `PRODUCT_PATH`, required: the one product version this deployment runs.
    pub product_path: PathBuf,
    /// `COMMAND_ADDR`, default `0.0.0.0:8080`: the command API, for the bank's channels only.
    pub command_addr: SocketAddr,
    /// `OPERATOR_ADDR`, default `0.0.0.0:8081`: the operator API.
    pub operator_addr: SocketAddr,
    /// `OPERATOR_TOKEN`, required, at least [`MIN_TOKEN_LEN`] visible ASCII characters (no
    /// spaces): every operator request carries it as `Authorization: Bearer <token>`.
    pub operator_token: String,
    /// `WORKERS`, default 4, at least 1: intake workers, each on its own connection.
    pub workers: usize,
    /// `CLOCK`, `wall` (default) or `simulated`.
    pub clock: Clock,
    /// `SWEEP_INTERVAL_SECS`, default 60, at least 1: the pause between sweep passes.
    pub sweep_interval: Duration,
    /// `METRICS_ADDR`, optional (unset or empty: no endpoint): where `GET /metrics` is served,
    /// on its own listener.
    pub metrics_addr: Option<SocketAddr>,
}

impl fmt::Debug for Config {
    /// Everything but the token and the database URL, which may hold a password.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("database_url", &"(set)")
            .field("product_path", &self.product_path)
            .field("command_addr", &self.command_addr)
            .field("operator_addr", &self.operator_addr)
            .field("operator_token", &"(set)")
            .field("workers", &self.workers)
            .field("clock", &self.clock)
            .field("sweep_interval", &self.sweep_interval)
            .field("metrics_addr", &self.metrics_addr)
            .finish()
    }
}

fn parse<T: FromStr>(
    var: &impl Fn(&str) -> Option<String>,
    name: &str,
    default: &str,
) -> Result<T, String>
where
    T::Err: fmt::Display,
{
    let v = var(name).unwrap_or_else(|| default.to_string());
    v.parse().map_err(|e| format!("{name}={v:?}: {e}"))
}

impl Config {
    /// Read the settings through `var` (`std::env::var` in the binary, a map in tests).
    pub fn from_env(var: impl Fn(&str) -> Option<String>) -> Result<Config, String> {
        let required = |name: &str| {
            var(name)
                .filter(|v| !v.is_empty())
                .ok_or_else(|| format!("{name} is required"))
        };
        let operator_token = required("OPERATOR_TOKEN")?;
        if operator_token.len() < MIN_TOKEN_LEN
            || !operator_token.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(format!(
                "OPERATOR_TOKEN must be at least {MIN_TOKEN_LEN} visible ASCII characters, no spaces"
            ));
        }
        let clock = match var("CLOCK").as_deref().unwrap_or("wall") {
            "wall" => Clock::Wall,
            "simulated" => Clock::Simulated,
            other => return Err(format!("CLOCK={other:?}: wall or simulated")),
        };
        let workers: usize = parse(&var, "WORKERS", "4")?;
        if workers == 0 {
            return Err("WORKERS must be at least 1".into());
        }
        let sweep_secs: u64 = parse(&var, "SWEEP_INTERVAL_SECS", "60")?;
        if sweep_secs == 0 {
            return Err("SWEEP_INTERVAL_SECS must be at least 1".into());
        }
        let metrics_addr = match var("METRICS_ADDR").filter(|v| !v.is_empty()) {
            None => None,
            Some(v) => Some(v.parse().map_err(|e| format!("METRICS_ADDR={v:?}: {e}"))?),
        };
        Ok(Config {
            database_url: required("DATABASE_URL")?,
            product_path: required("PRODUCT_PATH")?.into(),
            command_addr: parse(&var, "COMMAND_ADDR", "0.0.0.0:8080")?,
            operator_addr: parse(&var, "OPERATOR_ADDR", "0.0.0.0:8081")?,
            operator_token,
            workers,
            clock,
            sweep_interval: Duration::from_secs(sweep_secs),
            metrics_addr,
        })
    }
}
