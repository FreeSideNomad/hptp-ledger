//! The service's connections. Each is named (`application_name`), so operators can tell them
//! apart in `pg_stat_activity`, and each bounds how long it waits: connecting, a silent network,
//! and its statements.
use std::time::Duration;
use tokio_postgres::Client;

/// What connecting can fail with: a bad URL or the database.
pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// Each connection attempt (one address of one host in the URL) gives up after this, and the
/// next address or host is tried. Unless `DATABASE_URL` sets `connect_timeout`.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// TCP keepalive: the first probe after this much silence. Unless `DATABASE_URL` sets
/// `keepalives_idle` or turns keepalives off.
pub const KEEPALIVE_IDLE: Duration = Duration::from_secs(30);
/// Then a probe this often. Unless `DATABASE_URL` sets `keepalives_interval`.
pub const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
/// Where the system has `TCP_USER_TIMEOUT` (Linux), data or a probe unacknowledged this long
/// closes the connection: a silent database is noticed in about 40 s (30 s idle, then the
/// first probe check after this). Elsewhere keepalive alone closes it, after its system
/// default count of probes. Unless `DATABASE_URL` sets `tcp_user_timeout`.
pub const TCP_USER_TIMEOUT: Duration = Duration::from_secs(30);
/// The operator connection's `statement_timeout`: a cancel or roll waiting on an account a
/// worker holds gives up after this, so it never stalls the other operator endpoints for long.
pub const OPERATOR_STATEMENT_TIMEOUT: &str = "10s";
/// The worker, sweep and operator connections' `idle_in_transaction_session_timeout`: the
/// server ends a session that holds a transaction open and sends nothing for this long, so a
/// host that vanishes mid-transaction releases its row locks.
pub const IDLE_IN_TRANSACTION_TIMEOUT: &str = "20s";
/// The sweep's `lock_timeout`: an account a command holds is skipped until the next pass.
pub const SWEEP_LOCK_TIMEOUT: &str = "2s";
/// The sweep's `statement_timeout`.
pub const SWEEP_STATEMENT_TIMEOUT: &str = "20s";

/// tokio-postgres's keepalive idle when the URL sets none.
const DRIVER_KEEPALIVE_IDLE: Duration = Duration::from_secs(2 * 60 * 60);

/// `url` with this service's defaults for what it leaves unset: the connect timeout, TCP
/// keepalives and the TCP user timeout. What the URL sets is kept, with two exceptions the
/// driver cannot tell from unset: a zero value (tokio-postgres ignores it) and
/// `keepalives_idle=7200` (its default).
pub fn settings(url: &str, name: &str) -> Result<tokio_postgres::Config, Error> {
    let mut config: tokio_postgres::Config = url.parse()?;
    config.application_name(name);
    if config.get_connect_timeout().is_none() {
        config.connect_timeout(CONNECT_TIMEOUT);
    }
    if config.get_tcp_user_timeout().is_none() {
        config.tcp_user_timeout(TCP_USER_TIMEOUT);
    }
    if config.get_keepalives() {
        if config.get_keepalives_idle() == DRIVER_KEEPALIVE_IDLE {
            config.keepalives_idle(KEEPALIVE_IDLE);
        }
        if config.get_keepalives_interval().is_none() {
            config.keepalives_interval(KEEPALIVE_INTERVAL);
        }
    }
    Ok(config)
}

/// A ledger connection named `name`, with [`settings`]. Every host and address in the URL is
/// tried in turn, each for its connect timeout. A server that accepts the connection and then
/// never answers is not bounded here (see the plan's Known costs).
pub async fn connect_as(url: &str, name: &str) -> Result<Client, Error> {
    Ok(ledger::db::connect_with(&settings(url, name)?).await?)
}

/// This host's name in `application_name`s: `HOSTNAME` (a container's), else the system's
/// host name; `unknown` if neither is known.
pub fn host() -> String {
    if let Ok(h) = std::env::var("HOSTNAME")
        && !h.is_empty()
    {
        return h;
    }
    let mut buf = [0u8; 256];
    // SAFETY: the buffer is valid for its length; on success it holds a NUL-terminated name
    // (or fills the buffer, which the search below handles).
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
    if rc == 0 {
        let len = buf.iter().position(|b| *b == 0).unwrap_or(buf.len());
        if let Ok(h) = std::str::from_utf8(&buf[..len])
            && !h.is_empty()
        {
            return h.to_string();
        }
    }
    "unknown".into()
}

/// The `application_name` of worker `n` (1 for the first) on this host: `worker-<host>-<n>`.
pub fn worker_name(n: usize) -> String {
    format!("worker-{}-{n}", host())
}

/// The `application_name` of the api's connection `i` (1 for the first): `api-<host>-<i>`.
pub fn api_name(i: usize) -> String {
    format!("api-{}-{i}", host())
}

/// The sweep's `application_name`.
pub const SWEEP_NAME: &str = "sweep";
/// The operator connection's `application_name`.
pub const OPERATOR_NAME: &str = "operator";

/// The api's first connection for submissions (`api-<host>-1`).
pub async fn api(url: &str) -> Result<Client, Error> {
    api_at(url, 1).await
}

/// The api's connection `i` for submissions (1 for the first), named [`api_name`].
pub async fn api_at(url: &str, i: usize) -> Result<Client, Error> {
    connect_as(url, &api_name(i)).await
}

/// The api's pool connection `i` (1 for the first), named [`api_name`], with the settings of
/// every connection that runs ledger transactions: `statement_timeout` (the lease's
/// `COMMAND_STATEMENT_TIMEOUT_SECS`), [`IDLE_IN_TRANSACTION_TIMEOUT`], and no `lock_timeout`.
pub async fn api_transactions(
    url: &str,
    i: usize,
    statement_timeout_secs: i32,
) -> Result<Client, Error> {
    api_session(url, &api_name(i), statement_timeout_secs).await
}

/// The operator endpoints' connection.
pub async fn operator(url: &str) -> Result<Client, Error> {
    let c = connect_as(url, OPERATOR_NAME).await?;
    c.batch_execute(&format!(
        "SET statement_timeout = '{OPERATOR_STATEMENT_TIMEOUT}'; \
         SET idle_in_transaction_session_timeout = '{IDLE_IN_TRANSACTION_TIMEOUT}'"
    ))
    .await?;
    Ok(c)
}

/// The query connection's `application_name`.
pub const QUERY_NAME: &str = "query";
/// The query connection's `statement_timeout`: a view or a dry-run's reads.
pub const QUERY_STATEMENT_TIMEOUT: &str = "5s";

/// The query API's connection (account UI): read-only by default, so nothing it runs can
/// write, with a short statement timeout.
pub async fn query(url: &str) -> Result<Client, Error> {
    let c = connect_as(url, QUERY_NAME).await?;
    c.batch_execute(&format!(
        "SET default_transaction_read_only = on; \
         SET statement_timeout = '{QUERY_STATEMENT_TIMEOUT}'; \
         SET idle_in_transaction_session_timeout = '{IDLE_IN_TRANSACTION_TIMEOUT}'"
    ))
    .await?;
    Ok(c)
}

/// The sweep's connection.
pub async fn sweep(url: &str) -> Result<Client, Error> {
    let c = connect_as(url, SWEEP_NAME).await?;
    c.batch_execute(&format!(
        "SET lock_timeout = '{SWEEP_LOCK_TIMEOUT}'; SET statement_timeout = '{SWEEP_STATEMENT_TIMEOUT}'; \
         SET idle_in_transaction_session_timeout = '{IDLE_IN_TRANSACTION_TIMEOUT}'"
    ))
    .await?;
    Ok(c)
}

/// Intake worker `n`'s connection (named [`worker_name`]); the worker's loop
/// (`workers::run`) sets its `statement_timeout`. It sets the idle-in-transaction timeout here.
pub async fn worker(url: &str, n: usize) -> Result<Client, Error> {
    let c = connect_as(url, &worker_name(n)).await?;
    c.batch_execute(&format!(
        "SET idle_in_transaction_session_timeout = '{IDLE_IN_TRANSACTION_TIMEOUT}'"
    ))
    .await?;
    Ok(c)
}

/// The `application_name` of batch worker `n` (1 for the first): `batch-worker-<host>-<n>`.
pub fn batch_worker_name(n: usize) -> String {
    format!("batch-worker-{}-{n}", host())
}

/// The api's upload connection `i` (1 for the first): `batch-upload-<host>-<i>`.
pub fn batch_upload_name(i: usize) -> String {
    format!("batch-upload-{}-{i}", host())
}

/// The api's batch read connection `i` (1 for the first): `batch-read-<host>-<i>`.
pub fn batch_read_name(i: usize) -> String {
    format!("batch-read-{}-{i}", host())
}

/// The batch monitor's connection: `batch-monitor-<host>`.
pub fn batch_monitor_name() -> String {
    format!("batch-monitor-{}", host())
}

/// Batch worker `n`'s connection, with the spec's worker session
/// (`intake::batch::worker::Session`): every connection a batch worker opens, the pass's and
/// the one that counts a failed pass, so neither waits without bound.
pub async fn batch_worker(url: &str, n: usize) -> Result<Client, Error> {
    let c = connect_as(url, &batch_worker_name(n)).await?;
    c.batch_execute(&intake::batch::worker::Session::default().sql())
        .await?;
    Ok(c)
}

/// A connection named `name` with the api's transaction settings: `statement_timeout`
/// (`COMMAND_STATEMENT_TIMEOUT_SECS`) and [`IDLE_IN_TRANSACTION_TIMEOUT`].
pub async fn api_session(
    url: &str,
    name: &str,
    statement_timeout_secs: i32,
) -> Result<Client, Error> {
    let c = connect_as(url, name).await?;
    c.batch_execute(&format!(
        "SET statement_timeout = '{statement_timeout_secs}s'; \
         SET idle_in_transaction_session_timeout = '{IDLE_IN_TRANSACTION_TIMEOUT}'"
    ))
    .await?;
    Ok(c)
}
