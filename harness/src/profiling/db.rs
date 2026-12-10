//! The run's database setup, on the deployed stack only (profiling spec, "Slow statement plans"
//! and "`pg_stat_statements`"; the local stack's PostgreSQL preloads neither library, and there
//! the extras are recorded off).
//!
//! At **every** run's start, [`setup`] sets `auto_explain.*` and
//! `pg_stat_statements.track_planning` with `ALTER SYSTEM`, on or off as the run's
//! `[profiling].enabled` says, so a run killed before its end cannot leave them on for the next;
//! then `pg_reload_conf()` and `pg_stat_statements_reset()`. At the end, [`finish`] reads the top
//! 20 statements (top level only) and resets the same settings with `ALTER SYSTEM RESET`.

use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio_postgres::Client;

use crate::profile::Profiling;

/// The settings a run sets, and the end resets.
pub const SETTINGS: [&str; 6] = [
    "auto_explain.log_min_duration",
    "auto_explain.sample_rate",
    "auto_explain.log_analyze",
    "auto_explain.log_timing",
    "auto_explain.log_nested_statements",
    "pg_stat_statements.track_planning",
];

/// The top statements a run keeps.
pub const TOP: i64 = 20;

/// How long a reload may take to show in `pg_settings`.
const RELOAD_LIMIT: Duration = Duration::from_secs(10);

/// The `ALTER SYSTEM` statements for `p`: with the extras on, the run's `auto_explain` values
/// (`log_analyze` on, `log_timing` off, `log_nested_statements` on, so the CTE inside
/// `read_grouped_head` is shown) and `track_planning` on; off, `log_min_duration` -1 and
/// `track_planning` off, the rest reset.
pub fn setup_statements(p: &Profiling) -> Vec<String> {
    if p.enabled {
        vec![
            format!(
                "ALTER SYSTEM SET auto_explain.log_min_duration = {}",
                p.auto_explain_ms
            ),
            format!(
                "ALTER SYSTEM SET auto_explain.sample_rate = {}",
                p.auto_explain_sample
            ),
            "ALTER SYSTEM SET auto_explain.log_analyze = on".into(),
            "ALTER SYSTEM SET auto_explain.log_timing = off".into(),
            "ALTER SYSTEM SET auto_explain.log_nested_statements = on".into(),
            "ALTER SYSTEM SET pg_stat_statements.track_planning = on".into(),
        ]
    } else {
        vec![
            "ALTER SYSTEM SET auto_explain.log_min_duration = -1".into(),
            "ALTER SYSTEM RESET auto_explain.sample_rate".into(),
            "ALTER SYSTEM RESET auto_explain.log_analyze".into(),
            "ALTER SYSTEM RESET auto_explain.log_timing".into(),
            "ALTER SYSTEM RESET auto_explain.log_nested_statements".into(),
            "ALTER SYSTEM SET pg_stat_statements.track_planning = off".into(),
        ]
    }
}

/// `auto_explain.log_min_duration` (ms, as `pg_settings` shows it) and `track_planning` as
/// [`setup`] leaves them for `p`.
pub fn expected(p: &Profiling) -> (String, String) {
    if p.enabled {
        (p.auto_explain_ms.to_string(), "on".into())
    } else {
        ("-1".into(), "off".into())
    }
}

/// `auto_explain.log_min_duration` and `pg_stat_statements.track_planning` as this session
/// sees them (`pg_settings`' raw values: milliseconds, `on` or `off`).
pub async fn current(c: &Client) -> Result<(String, String), String> {
    let get = |name: &'static str| async move {
        c.query_one("SELECT setting FROM pg_settings WHERE name = $1", &[&name])
            .await
            .map(|r| r.get::<_, String>(0))
            .map_err(|e| format!("{name}: {e}"))
    };
    Ok((
        get("auto_explain.log_min_duration").await?,
        get("pg_stat_statements.track_planning").await?,
    ))
}

/// `ALTER SYSTEM` cannot run in a transaction block: one statement at a time.
async fn alter(c: &Client, statements: &[String]) -> Result<(), String> {
    for s in statements {
        c.batch_execute(s).await.map_err(|e| format!("{s}: {e}"))?;
    }
    Ok(())
}

/// `pg_reload_conf()`, then waits until this session sees `want` (the reload is asynchronous).
async fn reload(c: &Client, want: &(String, String)) -> Result<(), String> {
    c.batch_execute("SELECT pg_reload_conf()")
        .await
        .map_err(|e| format!("pg_reload_conf: {e}"))?;
    let start = Instant::now();
    loop {
        let now = current(c).await?;
        if &now == want {
            return Ok(());
        }
        if start.elapsed() > RELOAD_LIMIT {
            return Err(format!(
                "after pg_reload_conf: log_min_duration {} and track_planning {}, not {} and {}",
                now.0, now.1, want.0, want.1
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The run's start: the settings on or off as `p` says, reloaded, and `pg_stat_statements`
/// emptied.
pub async fn setup(c: &Client, p: &Profiling) -> Result<(), String> {
    alter(c, &setup_statements(p)).await?;
    reload(c, &expected(p)).await?;
    c.batch_execute("SELECT pg_stat_statements_reset()")
        .await
        .map_err(|e| format!("pg_stat_statements_reset: {e}"))
}

/// One of the top statements (`pg_stat_statements`, `toplevel` only, so a wrapper and its
/// nested CTE are not both counted).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Statement {
    pub database: Option<String>,
    pub queryid: Option<i64>,
    pub query: String,
    pub calls: i64,
    /// Execution time, all calls, in ms.
    pub total_exec_ms: f64,
    pub mean_exec_ms: f64,
    /// Planning time, all calls, in ms (0 unless `track_planning` was on).
    pub total_plan_ms: f64,
    pub rows: i64,
    /// Execution and planning time over all top-level statements', 0 to 1.
    pub share: f64,
}

/// The top [`TOP`] statements by execution and planning time, with each one's share of all
/// top-level statements' time.
pub const TOP_SQL: &str = "SELECT d.datname::text, s.queryid, s.query, s.calls, \
     s.total_exec_time, s.mean_exec_time, s.total_plan_time, s.rows, \
     coalesce((s.total_exec_time + s.total_plan_time) \
              / nullif(sum(s.total_exec_time + s.total_plan_time) OVER (), 0), 0) \
     FROM pg_stat_statements s LEFT JOIN pg_database d ON d.oid = s.dbid \
     WHERE s.toplevel \
     ORDER BY s.total_exec_time + s.total_plan_time DESC LIMIT $1";

/// The top statements now.
pub async fn top(c: &Client) -> Result<Vec<Statement>, String> {
    let rows = c
        .query(TOP_SQL, &[&TOP])
        .await
        .map_err(|e| format!("pg_stat_statements: {e}"))?;
    Ok(rows
        .iter()
        .map(|r| Statement {
            database: r.get(0),
            queryid: r.get(1),
            query: r.get(2),
            calls: r.get(3),
            total_exec_ms: r.get(4),
            mean_exec_ms: r.get(5),
            total_plan_ms: r.get(6),
            rows: r.get(7),
            share: r.get(8),
        })
        .collect())
}

/// [`SETTINGS`] reset (`ALTER SYSTEM RESET`) and reloaded: `auto_explain` logs nothing and
/// `track_planning` is off.
pub async fn reset(c: &Client) -> Result<(), String> {
    let statements: Vec<String> = SETTINGS
        .iter()
        .map(|s| format!("ALTER SYSTEM RESET {s}"))
        .collect();
    alter(c, &statements).await?;
    reload(c, &("-1".into(), "off".into())).await
}

/// The run's end: the top statements, then the settings reset, whether or not the read
/// worked.
pub async fn finish(c: &Client) -> (Result<Vec<Statement>, String>, Result<(), String>) {
    let top = top(c).await;
    let reset = reset(c).await;
    (top, reset)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_extras_on_take_the_runs_values() {
        let p = Profiling {
            enabled: true,
            auto_explain_ms: 7,
            auto_explain_sample: 0.25,
            ..Profiling::default()
        };
        let s = setup_statements(&p);
        assert!(s.contains(&"ALTER SYSTEM SET auto_explain.log_min_duration = 7".to_string()));
        assert!(s.contains(&"ALTER SYSTEM SET auto_explain.sample_rate = 0.25".to_string()));
        assert!(s.contains(&"ALTER SYSTEM SET pg_stat_statements.track_planning = on".to_string()));
        assert_eq!(expected(&p), ("7".into(), "on".into()));
        // every setting the end resets is set
        for name in SETTINGS {
            assert!(s.iter().any(|x| x.contains(name)), "{name}");
        }
    }

    #[test]
    fn the_extras_off_are_set_off_explicitly() {
        let s = setup_statements(&Profiling::default());
        assert!(s.contains(&"ALTER SYSTEM SET auto_explain.log_min_duration = -1".to_string()));
        assert!(
            s.contains(&"ALTER SYSTEM SET pg_stat_statements.track_planning = off".to_string())
        );
        assert_eq!(expected(&Profiling::default()), ("-1".into(), "off".into()));
        for name in SETTINGS {
            assert!(s.iter().any(|x| x.contains(name)), "{name}");
        }
    }

    #[test]
    fn only_top_level_statements_are_read() {
        assert!(TOP_SQL.contains("WHERE s.toplevel"));
    }
}
