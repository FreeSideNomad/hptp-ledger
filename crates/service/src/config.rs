//! The service's settings, from the environment.
use ledger::clock::Clock;
use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

/// The shortest operator token accepted.
pub const MIN_TOKEN_LEN: usize = 16;
/// The most `API_DB_CONNECTIONS` accepted.
pub const MAX_API_DB_CONNECTIONS: usize = 64;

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
    /// `COMMAND_VISIBILITY_SECS` and `COMMAND_STATEMENT_TIMEOUT_SECS`: the workers' lease.
    pub lease: Lease,
    /// `METRICS_ADDR`, optional (unset or empty: no endpoint): where `GET /metrics` is served,
    /// on its own listener.
    pub metrics_addr: Option<SocketAddr>,
    /// `API_DB_CONNECTIONS`, default 8, 1 to [`MAX_API_DB_CONNECTIONS`]: the api's connections
    /// for submissions (8 lifted the accept cap in the profiling runs).
    pub api_db_connections: usize,
    /// `PREPARED_STATEMENTS`, `on` (default) or `off`: each connection caches its hot statements
    /// (`off` prepares per query; the profiling runs measured `on` faster).
    pub prepared_statements: bool,
    /// `API_REQUEST_DEADLINE_MS`, default 5,000, at least 100: how long a command request may
    /// take, whole; at the deadline the api answers `503 unknown`.
    pub deadline: Duration,
    /// `QUERY_ADDR`, optional (unset or empty: none): the query API, the account views and
    /// dry-runs of the account UI, on its own listener. Never the command listener's address.
    pub query_addr: Option<SocketAddr>,
    /// `QUERY_DATABASE_URL`, optional: where the query connection reads (a replica, later);
    /// `DATABASE_URL` when unset.
    pub query_database_url: Option<String>,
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
            .field("lease", &self.lease)
            .field("metrics_addr", &self.metrics_addr)
            .field("api_db_connections", &self.api_db_connections)
            .field("prepared_statements", &self.prepared_statements)
            .field("deadline", &self.deadline)
            .field("query_addr", &self.query_addr)
            .field(
                "query_database_url",
                &self.query_database_url.as_ref().map(|_| "(set)"),
            )
            .finish()
    }
}

/// Which part of the service a process runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Migrate,
    Api,
    Worker,
    Sweep,
    All,
}

impl Role {
    /// The role named on the command line; none means `all`.
    pub fn from_arg(arg: Option<&str>) -> Result<Role, String> {
        match arg {
            None | Some("all") => Ok(Role::All),
            Some("migrate") => Ok(Role::Migrate),
            Some("api") => Ok(Role::Api),
            Some("worker") => Ok(Role::Worker),
            Some("sweep") => Ok(Role::Sweep),
            Some(other) => Err(format!(
                "unknown role {other:?}: migrate, api, worker, sweep or all"
            )),
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            Role::Migrate => "migrate",
            Role::Api => "api",
            Role::Worker => "worker",
            Role::Sweep => "sweep",
            Role::All => "all",
        }
    }
}

/// The workers' lease on a command: how long it stays hidden, and the statement timeout below it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Lease {
    /// `COMMAND_VISIBILITY_SECS`, default 30, at least 1.
    pub visibility_secs: i32,
    /// `COMMAND_STATEMENT_TIMEOUT_SECS`, default 20, at least 1 and below the visibility.
    pub statement_timeout_secs: i32,
}

impl Default for Lease {
    fn default() -> Self {
        Lease {
            visibility_secs: 30,
            statement_timeout_secs: 20,
        }
    }
}

impl Lease {
    pub fn from_env(var: impl Fn(&str) -> Option<String>) -> Result<Lease, String> {
        let visibility_secs: i32 = parse(&var, "COMMAND_VISIBILITY_SECS", "30")?;
        let statement_timeout_secs: i32 = parse(&var, "COMMAND_STATEMENT_TIMEOUT_SECS", "20")?;
        if visibility_secs < 1 {
            return Err("COMMAND_VISIBILITY_SECS must be at least 1".into());
        }
        if statement_timeout_secs < 1 {
            return Err("COMMAND_STATEMENT_TIMEOUT_SECS must be at least 1".into());
        }
        if statement_timeout_secs >= visibility_secs {
            return Err(format!(
                "COMMAND_STATEMENT_TIMEOUT_SECS ({statement_timeout_secs}) must be below \
                 COMMAND_VISIBILITY_SECS ({visibility_secs})"
            ));
        }
        Ok(Lease {
            visibility_secs,
            statement_timeout_secs,
        })
    }

    /// The default worker settings with this lease.
    pub fn worker_config(&self) -> reliable_command::worker::Config {
        reliable_command::worker::Config {
            visibility_secs: self.visibility_secs,
            statement_timeout_secs: self.statement_timeout_secs,
            ..reliable_command::worker::Config::default()
        }
    }
}

/// The `migrate` role's settings.
#[derive(Clone, PartialEq)]
pub struct MigrateConfig {
    /// `DATABASE_URL`, required.
    pub database_url: String,
}

/// The `api` role's settings.
#[derive(Clone, PartialEq)]
pub struct ApiConfig {
    pub database_url: String,
    pub product_path: PathBuf,
    pub clock: Clock,
    pub command_addr: SocketAddr,
    pub operator_addr: SocketAddr,
    pub operator_token: String,
    /// `SCHEMA_WAIT_SECS`, default 300, at least 1.
    pub schema_wait: Duration,
    /// `METRICS_ADDR`, optional (unset or empty: no endpoint).
    pub metrics_addr: Option<SocketAddr>,
    /// `API_DB_CONNECTIONS`, default 8, 1 to [`MAX_API_DB_CONNECTIONS`].
    pub api_db_connections: usize,
    /// `PREPARED_STATEMENTS`, `on` (default) or `off`.
    pub prepared_statements: bool,
    /// `API_REQUEST_DEADLINE_MS`, default 5,000, at least 100.
    pub deadline: Duration,
    /// `COMMAND_VISIBILITY_SECS` and `COMMAND_STATEMENT_TIMEOUT_SECS`: the lease. The api's
    /// connections that run ledger transactions take their `statement_timeout` from it.
    pub lease: Lease,
    /// `QUERY_ADDR`, optional (unset or empty: none).
    pub query_addr: Option<SocketAddr>,
    /// `QUERY_DATABASE_URL`, optional; `DATABASE_URL` when unset. Not shown in `Debug`.
    pub query_database_url: Option<String>,
}

/// The `worker` role's settings.
#[derive(Clone, PartialEq)]
pub struct WorkerConfig {
    pub database_url: String,
    pub product_path: PathBuf,
    pub clock: Clock,
    /// `HEALTH_ADDR`, default `0.0.0.0:8080`.
    pub health_addr: SocketAddr,
    pub workers: usize,
    pub lease: Lease,
    pub schema_wait: Duration,
    pub metrics_addr: Option<SocketAddr>,
    /// `PREPARED_STATEMENTS`, `on` (default) or `off`.
    pub prepared_statements: bool,
}

/// The `sweep` role's settings.
#[derive(Clone, PartialEq)]
pub struct SweepConfig {
    pub database_url: String,
    pub product_path: PathBuf,
    pub clock: Clock,
    pub health_addr: SocketAddr,
    pub sweep_interval: Duration,
    pub schema_wait: Duration,
    pub metrics_addr: Option<SocketAddr>,
}

macro_rules! debug_hiding_secrets {
    ($t:ident { $($f:ident),* }) => {
        impl fmt::Debug for $t {
            /// Everything but the token and the database URL, which may hold a password.
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                let mut s = f.debug_struct(stringify!($t));
                s.field("database_url", &"(set)");
                $(s.field(stringify!($f), &self.$f);)*
                s.finish()
            }
        }
    };
}
debug_hiding_secrets!(MigrateConfig {});
debug_hiding_secrets!(ApiConfig {
    product_path,
    clock,
    command_addr,
    operator_addr,
    schema_wait,
    metrics_addr,
    api_db_connections,
    prepared_statements,
    deadline,
    lease,
    query_addr
});
debug_hiding_secrets!(WorkerConfig {
    product_path,
    clock,
    health_addr,
    workers,
    lease,
    schema_wait,
    metrics_addr,
    prepared_statements
});
debug_hiding_secrets!(SweepConfig {
    product_path,
    clock,
    health_addr,
    sweep_interval,
    schema_wait,
    metrics_addr
});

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

fn required(var: &impl Fn(&str) -> Option<String>, name: &str) -> Result<String, String> {
    var(name)
        .filter(|v| !v.is_empty())
        .ok_or_else(|| format!("{name} is required"))
}

fn operator_token(var: &impl Fn(&str) -> Option<String>) -> Result<String, String> {
    let token = required(var, "OPERATOR_TOKEN")?;
    if token.len() < MIN_TOKEN_LEN || !token.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(format!(
            "OPERATOR_TOKEN must be at least {MIN_TOKEN_LEN} visible ASCII characters, no spaces"
        ));
    }
    Ok(token)
}

fn clock(var: &impl Fn(&str) -> Option<String>) -> Result<Clock, String> {
    match var("CLOCK").as_deref().unwrap_or("wall") {
        "wall" => Ok(Clock::Wall),
        "simulated" => Ok(Clock::Simulated),
        other => Err(format!("CLOCK={other:?}: wall or simulated")),
    }
}

/// A whole number of seconds, at least 1.
fn seconds(
    var: &impl Fn(&str) -> Option<String>,
    name: &str,
    default: &str,
) -> Result<Duration, String> {
    let secs: u64 = parse(var, name, default)?;
    if secs == 0 {
        return Err(format!("{name} must be at least 1"));
    }
    Ok(Duration::from_secs(secs))
}

fn workers(var: &impl Fn(&str) -> Option<String>) -> Result<usize, String> {
    let workers: usize = parse(var, "WORKERS", "4")?;
    if workers == 0 {
        return Err("WORKERS must be at least 1".into());
    }
    Ok(workers)
}

fn api_db_connections(var: &impl Fn(&str) -> Option<String>) -> Result<usize, String> {
    let n: usize = parse(var, "API_DB_CONNECTIONS", "8")?;
    if !(1..=MAX_API_DB_CONNECTIONS).contains(&n) {
        return Err(format!(
            "API_DB_CONNECTIONS must be 1 to {MAX_API_DB_CONNECTIONS}, not {n}"
        ));
    }
    Ok(n)
}

/// The shortest `API_REQUEST_DEADLINE_MS` accepted.
pub const MIN_DEADLINE_MS: u64 = 100;

fn deadline(var: &impl Fn(&str) -> Option<String>) -> Result<Duration, String> {
    let ms: u64 = parse(var, "API_REQUEST_DEADLINE_MS", "5000")?;
    if ms < MIN_DEADLINE_MS {
        return Err(format!(
            "API_REQUEST_DEADLINE_MS must be at least {MIN_DEADLINE_MS}, not {ms}"
        ));
    }
    Ok(Duration::from_millis(ms))
}

fn prepared_statements(var: &impl Fn(&str) -> Option<String>) -> Result<bool, String> {
    match var("PREPARED_STATEMENTS").as_deref().unwrap_or("on") {
        "on" => Ok(true),
        "off" => Ok(false),
        other => Err(format!("PREPARED_STATEMENTS={other:?}: on or off")),
    }
}

fn metrics_addr(var: &impl Fn(&str) -> Option<String>) -> Result<Option<SocketAddr>, String> {
    telemetry::addr_from(var("METRICS_ADDR"))
}

/// `QUERY_ADDR`: unset or empty is none; otherwise an address, never the command listener's.
fn query_addr(
    var: &impl Fn(&str) -> Option<String>,
    command: SocketAddr,
) -> Result<Option<SocketAddr>, String> {
    let Some(v) = var("QUERY_ADDR").filter(|v| !v.is_empty()) else {
        return Ok(None);
    };
    let addr: SocketAddr = v.parse().map_err(|e| format!("QUERY_ADDR={v:?}: {e}"))?;
    if addr == command && addr.port() != 0 {
        return Err(format!(
            "QUERY_ADDR={v:?}: the command listener's address; the query API has its own"
        ));
    }
    Ok(Some(addr))
}

fn query_database_url(var: &impl Fn(&str) -> Option<String>) -> Option<String> {
    var("QUERY_DATABASE_URL").filter(|v| !v.is_empty())
}

impl MigrateConfig {
    pub fn from_env(var: impl Fn(&str) -> Option<String>) -> Result<MigrateConfig, String> {
        Ok(MigrateConfig {
            database_url: required(&var, "DATABASE_URL")?,
        })
    }
}

impl ApiConfig {
    pub fn from_env(var: impl Fn(&str) -> Option<String>) -> Result<ApiConfig, String> {
        Ok(ApiConfig {
            operator_token: operator_token(&var)?,
            clock: clock(&var)?,
            database_url: required(&var, "DATABASE_URL")?,
            product_path: required(&var, "PRODUCT_PATH")?.into(),
            command_addr: parse(&var, "COMMAND_ADDR", "0.0.0.0:8080")?,
            operator_addr: parse(&var, "OPERATOR_ADDR", "0.0.0.0:8081")?,
            schema_wait: seconds(&var, "SCHEMA_WAIT_SECS", "300")?,
            metrics_addr: metrics_addr(&var)?,
            api_db_connections: api_db_connections(&var)?,
            prepared_statements: prepared_statements(&var)?,
            deadline: deadline(&var)?,
            lease: Lease::from_env(&var)?,
            query_addr: query_addr(&var, parse(&var, "COMMAND_ADDR", "0.0.0.0:8080")?)?,
            query_database_url: query_database_url(&var),
        })
    }
}

impl WorkerConfig {
    pub fn from_env(var: impl Fn(&str) -> Option<String>) -> Result<WorkerConfig, String> {
        Ok(WorkerConfig {
            clock: clock(&var)?,
            workers: workers(&var)?,
            lease: Lease::from_env(&var)?,
            database_url: required(&var, "DATABASE_URL")?,
            product_path: required(&var, "PRODUCT_PATH")?.into(),
            health_addr: parse(&var, "HEALTH_ADDR", "0.0.0.0:8080")?,
            schema_wait: seconds(&var, "SCHEMA_WAIT_SECS", "300")?,
            metrics_addr: metrics_addr(&var)?,
            prepared_statements: prepared_statements(&var)?,
        })
    }
}

impl SweepConfig {
    pub fn from_env(var: impl Fn(&str) -> Option<String>) -> Result<SweepConfig, String> {
        Ok(SweepConfig {
            clock: clock(&var)?,
            sweep_interval: seconds(&var, "SWEEP_INTERVAL_SECS", "60")?,
            database_url: required(&var, "DATABASE_URL")?,
            product_path: required(&var, "PRODUCT_PATH")?.into(),
            health_addr: parse(&var, "HEALTH_ADDR", "0.0.0.0:8080")?,
            schema_wait: seconds(&var, "SCHEMA_WAIT_SECS", "300")?,
            metrics_addr: metrics_addr(&var)?,
        })
    }
}

impl Config {
    /// Read the settings through `var` (`std::env::var` in the binary, a map in tests).
    pub fn from_env(var: impl Fn(&str) -> Option<String>) -> Result<Config, String> {
        Ok(Config {
            operator_token: operator_token(&var)?,
            clock: clock(&var)?,
            workers: workers(&var)?,
            sweep_interval: seconds(&var, "SWEEP_INTERVAL_SECS", "60")?,
            lease: Lease::from_env(&var)?,
            database_url: required(&var, "DATABASE_URL")?,
            product_path: required(&var, "PRODUCT_PATH")?.into(),
            command_addr: parse(&var, "COMMAND_ADDR", "0.0.0.0:8080")?,
            operator_addr: parse(&var, "OPERATOR_ADDR", "0.0.0.0:8081")?,
            metrics_addr: metrics_addr(&var)?,
            api_db_connections: api_db_connections(&var)?,
            prepared_statements: prepared_statements(&var)?,
            deadline: deadline(&var)?,
            query_addr: query_addr(&var, parse(&var, "COMMAND_ADDR", "0.0.0.0:8080")?)?,
            query_database_url: query_database_url(&var),
        })
    }
}
