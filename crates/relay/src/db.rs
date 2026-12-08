//! The relay's connection to the ledger's database, and the lock that makes one relay active.
use std::time::Duration;
use tokio_postgres::{Client, Config, NoTls};

/// The session advisory lock held by the active relay ("relay"). The ledger's migrations use
/// another key.
pub const RELAY_LOCK: i64 = 0x72_656c_6179;

/// tokio-postgres's keepalive idle when the URL sets none.
const DRIVER_KEEPALIVE_IDLE: Duration = Duration::from_secs(2 * 60 * 60);

/// What the server sets on the relay's session, so that it too notices a silent network and
/// ends the session, which releases the relay lock: keepalives after 30 s of silence, every
/// 10 s, 3 of them, and 30 s for unacknowledged data (Linux servers). Without them the server
/// keeps a dead relay's session, and its lock, for the system's keepalive time: about two
/// hours on Linux. With them, about 60 s.
pub const SERVER_SESSION: &str = "SET tcp_keepalives_idle = 30; \
     SET tcp_keepalives_interval = 10; SET tcp_keepalives_count = 3; \
     SET tcp_user_timeout = 30000";

/// [`connect_as`] named `hptp-relay`: the connection that holds the relay lock and publishes.
pub async fn connect(url: &str) -> Result<Client, tokio_postgres::Error> {
    connect_as(url, "hptp-relay").await
}

/// A connection named `name` (unless the URL names it), its driver task spawned on the current
/// runtime.
///
/// Its client side is bounded as plan 4's `service::db::settings` bounds the service's
/// connections, keeping what the URL sets: 5 s per connection attempt, a TCP user timeout of
/// 30 s where the system has one, keepalives after 30 s of silence and every 10 s. Its server
/// side gets [`SERVER_SESSION`], and every statement a 30 s `statement_timeout`.
pub async fn connect_as(url: &str, name: &str) -> Result<Client, tokio_postgres::Error> {
    let mut config: Config = url.parse()?;
    if config.get_application_name().is_none() {
        config.application_name(name);
    }
    if config.get_connect_timeout().is_none() {
        config.connect_timeout(Duration::from_secs(5));
    }
    if config.get_tcp_user_timeout().is_none() {
        config.tcp_user_timeout(Duration::from_secs(30));
    }
    if config.get_keepalives() {
        if config.get_keepalives_idle() == DRIVER_KEEPALIVE_IDLE {
            config.keepalives_idle(Duration::from_secs(30));
        }
        if config.get_keepalives_interval().is_none() {
            config.keepalives_interval(Duration::from_secs(10));
        }
    }
    let (client, connection) = config.connect(NoTls).await?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            tracing::warn!("relay connection closed: {e}");
        }
    });
    client
        .batch_execute(&format!("{SERVER_SESSION}; SET statement_timeout = '30s'"))
        .await?;
    Ok(client)
}

/// Take the relay lock on this connection if it is free. It is held until the connection
/// closes; its holder may ask again and gets `true`.
pub async fn try_lock(c: &Client) -> Result<bool, tokio_postgres::Error> {
    Ok(
        c.query_one("SELECT pg_try_advisory_lock($1)", &[&RELAY_LOCK])
            .await?
            .get(0),
    )
}

/// How often [`standby_has`] looks again.
const STANDBY_POLL: Duration = Duration::from_millis(10);

/// Wait, up to `timeout`, until a synchronous standby has flushed everything this connection
/// can see now: `true` once it has (or at once if the server waits for no synchronous
/// standby), `false` if the timeout passes first.
///
/// A commit waiting for the standby can stop waiting (its statement times out, its session is
/// terminated, the primary restarts) and become visible on the primary first; a failover then
/// loses it. Read after the rows, the server's WAL insert position is at or past the commit of
/// every row read, so once a synchronous standby has flushed that far, a failover to it keeps
/// them. The standby's position is in `pg_stat_replication`, which shows it to superusers and
/// members of `pg_monitor` only: the relay's role needs one of these.
pub async fn standby_has(c: &Client, timeout: Duration) -> Result<bool, tokio_postgres::Error> {
    let read_up_to: String = c
        .query_one("SELECT pg_current_wal_insert_lsn()::text", &[])
        .await?
        .get(0);
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let caught_up: bool = c
            .query_one(
                "SELECT current_setting('synchronous_standby_names') = ''
                     OR EXISTS (SELECT 1 FROM pg_stat_replication
                                WHERE sync_state IN ('sync', 'quorum')
                                  AND flush_lsn >= $1::text::pg_lsn)",
                &[&read_up_to],
            )
            .await?
            .get(0);
        if caught_up {
            return Ok(true);
        }
        if tokio::time::Instant::now() >= deadline {
            return Ok(false);
        }
        tokio::time::sleep(STANDBY_POLL).await;
    }
}
