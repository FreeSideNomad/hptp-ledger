//! The schema wait of the roles that never migrate (`api`, `worker`, `sweep`): they start once
//! the schema is the one their binary expects.
use crate::db;
use reliable_command::schema::{self, OnStart};
use std::time::Duration;
use tokio::time::Instant;

/// The pause between checks.
pub const CHECK_EVERY: Duration = Duration::from_secs(1);

/// What one check found.
enum Found {
    Ready,
    /// Not yet: what is missing, in words.
    Missing(String),
    /// Never: the database has ledger migrations this binary does not know.
    Unknown(Vec<String>),
}

async fn check_once(url: &str) -> Found {
    let mut c = match db::connect_as(url, "hptp-ledger schema").await {
        Ok(c) => c,
        Err(e) => return Found::Missing(format!("the database: {e}")),
    };
    let state = match ledger::db::check(&c).await {
        Ok(s) => s,
        Err(e) => return Found::Missing(format!("the database: {e}")),
    };
    if !state.unknown.is_empty() {
        return Found::Unknown(state.unknown);
    }
    if !state.missing.is_empty() {
        return Found::Missing(format!(
            "the ledger's migrations {}",
            state.missing.join(", ")
        ));
    }
    match schema::prepare(
        &mut c,
        OnStart::Validate,
        &[&intake::db::queue(), &intake::db::batch_queue()],
    )
    .await
    {
        Ok(_) => Found::Ready,
        Err(e) => Found::Missing(format!("reliable-command's schema: {e}")),
    }
}

/// Check the schema every [`CHECK_EVERY`] until it is ready: the ledger's migrations all
/// applied, and reliable-command's schema and the command and batch queues valid
/// (`OnStart::Validate`, which writes nothing). A database that cannot be reached counts as not ready.
///
/// `Err` at once when the database has a ledger migration this binary does not know (a newer
/// binary migrated it), naming it; `Err` after `within`, naming what is still missing.
pub async fn wait(url: &str, within: Duration) -> Result<(), String> {
    let deadline = Instant::now() + within;
    loop {
        // the last check, at the deadline, still gets a moment to answer
        let answer_by = deadline.max(Instant::now() + CHECK_EVERY);
        let missing = match tokio::time::timeout_at(answer_by, check_once(url)).await {
            Ok(Found::Ready) => return Ok(()),
            Ok(Found::Unknown(names)) => {
                return Err(format!(
                    "the database has ledger migrations this version does not know: {}",
                    names.join(", ")
                ));
            }
            Ok(Found::Missing(m)) => m,
            Err(_) => "the database: no answer".to_string(),
        };
        let now = Instant::now();
        if now >= deadline {
            return Err(format!(
                "the schema is not ready after {within:?}: missing {missing}"
            ));
        }
        tracing::info!("waiting for the schema: missing {missing}");
        tokio::time::sleep_until(deadline.min(now + CHECK_EVERY)).await;
    }
}
