//! The single-writer lock of recon by query (spec "The pass", plan 9b "The lock"): a session
//! advisory lock on a dedicated connection to the ledger's primary. Busy at start, the process
//! exits and its supervisor retries; lost while running, the process exits. TCP keepalives end a
//! half-open session, so it does not hold the lock for hours.
use crate::error::ReconError;
use std::time::Duration;
use tokio_postgres::Client;

/// The lock's key: "recon_lk". Not the ledger's migration lock; the ledger's other advisory
/// locks are transaction-scoped and keyed by account.
pub const RECON_LOCK: i64 = 0x7265_636f_6e5f_6c6b;

const _: () = assert!(RECON_LOCK != ::ledger::db::MIGRATION_LOCK);

/// The `application_name` of the lock's connection.
pub const APPLICATION_NAME: &str = "hptp-recon";

/// How long the connection is idle before TCP keepalives start.
pub const KEEPALIVES_IDLE: Duration = Duration::from_secs(30);

/// The held lock: dropped, its connection closes and the lock is released.
pub struct Lock {
    client: Client,
}

/// Take the lock on a connection of its own to `url` (`LEDGER_READ_URL`). `Busy` if another
/// session holds it.
pub async fn acquire(url: &str) -> Result<Lock, ReconError> {
    let ledger = |e: tokio_postgres::Error| ReconError::Ledger(format!("the lock: {e}"));
    let mut config: tokio_postgres::Config = url.parse().map_err(ledger)?;
    config
        .application_name(APPLICATION_NAME)
        .keepalives(true)
        .keepalives_idle(KEEPALIVES_IDLE);
    let client = ::ledger::db::connect_with(&config).await.map_err(ledger)?;
    let got: bool = client
        .query_one("SELECT pg_try_advisory_lock($1)", &[&RECON_LOCK])
        .await
        .map_err(ledger)?
        .get(0);
    if got {
        Ok(Lock { client })
    } else {
        Err(ReconError::Busy)
    }
}

/// How long the lock's check waits for its answer: a half-open socket would otherwise hold a
/// pass for the OS's TCP retransmission time.
pub const CHECK_TIMEOUT: Duration = Duration::from_secs(10);

impl Lock {
    /// Whether the lock's session is still alive (`SELECT 1`, answered within
    /// [`CHECK_TIMEOUT`]); `LockLost` if not. Run before each write.
    pub async fn check(&self) -> Result<(), ReconError> {
        answered(CHECK_TIMEOUT, self.client.simple_query("SELECT 1")).await
    }
}

/// `query`'s result within `limit`: an error or no answer in time is `LockLost`.
async fn answered<T, E: std::fmt::Display>(
    limit: Duration,
    query: impl std::future::Future<Output = Result<T, E>>,
) -> Result<(), ReconError> {
    match tokio::time::timeout(limit, query).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(e)) => Err(ReconError::LockLost(e.to_string())),
        Err(_) => Err(ReconError::LockLost(format!(
            "the lock's session did not answer within {limit:?}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_check_with_no_answer_in_time_is_a_lost_lock() {
        let limit = Duration::from_millis(20);
        let silent = std::future::pending::<Result<(), String>>();
        assert!(matches!(
            answered(limit, silent).await,
            Err(ReconError::LockLost(m)) if m.contains("did not answer")
        ));
        let failed = async { Err::<(), _>("connection closed") };
        assert_eq!(
            answered(limit, failed).await,
            Err(ReconError::LockLost("connection closed".into()))
        );
        assert_eq!(answered(limit, async { Ok::<_, String>(()) }).await, Ok(()));
    }

    #[test]
    fn the_lock_is_not_the_ledgers_migration_lock() {
        assert_ne!(RECON_LOCK, ::ledger::db::MIGRATION_LOCK);
    }
}
