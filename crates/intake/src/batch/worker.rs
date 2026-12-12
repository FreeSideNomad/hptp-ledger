//! A batch worker (spec, "The batch worker"): one connection at a time, each pass run as its
//! own task so a panic is caught. A pass that ends abnormally (a caught panic, a global error)
//! drops its connection, counts one failed pass against its partition on a fresh connection,
//! best-effort, and backs off without a connection; every pass starts again from the read.
//! Step 3 of the next pass parks a partition that reached the limit.
use crate::batch::metrics as m;
use crate::batch::pace::Pacer;
use crate::batch::park;
use crate::batch::pass::{self, Conn, Decider, Ended, Job, Leased, PassEnd, Stats};
use crate::direct::Connect;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::watch;

/// A worker connection's session settings (spec, "The batch worker").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Session {
    pub statement_timeout: Duration,
    pub idle_in_transaction: Duration,
    pub idle_session: Duration,
    pub keepalives_idle: Duration,
    pub keepalives_interval: Duration,
    pub keepalives_count: u32,
    pub user_timeout: Duration,
}

impl Default for Session {
    fn default() -> Self {
        Session {
            statement_timeout: Duration::from_secs(20),
            idle_in_transaction: Duration::from_secs(20),
            idle_session: Duration::from_secs(60),
            keepalives_idle: Duration::from_secs(10),
            keepalives_interval: Duration::from_secs(5),
            keepalives_count: 3,
            user_timeout: Duration::from_secs(30),
        }
    }
}

impl Session {
    /// The `SET`s a worker connection runs once connected.
    pub fn sql(&self) -> String {
        format!(
            "SET statement_timeout = '{}ms'; \
             SET idle_in_transaction_session_timeout = '{}ms'; \
             SET idle_session_timeout = '{}ms'; \
             SET tcp_keepalives_idle = {}; \
             SET tcp_keepalives_interval = {}; \
             SET tcp_keepalives_count = {}; \
             SET tcp_user_timeout = '{}ms'",
            self.statement_timeout.as_millis(),
            self.idle_in_transaction.as_millis(),
            self.idle_session.as_millis(),
            self.keepalives_idle.as_secs(),
            self.keepalives_interval.as_secs(),
            self.keepalives_count,
            self.user_timeout.as_millis(),
        )
    }
}

/// `BATCH_POLL`, `BATCH_BACKOFF`, and the statement cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerSettings {
    pub poll: Duration,
    /// One fixed pause after an abnormal pass end or a failed connect. A partition's own
    /// retries are paced by its message's visibility timeout and bounded by the park.
    pub backoff: Duration,
    pub prepared_statements: bool,
    /// One decided line's time at this worker's share of `BATCH_MAX_LINES_PER_S`; zero is off.
    pub pace: Duration,
}

impl Default for WorkerSettings {
    fn default() -> Self {
        WorkerSettings {
            poll: Duration::from_secs(1),
            backoff: Duration::from_secs(5),
            prepared_statements: true,
            pace: Duration::ZERO,
        }
    }
}

/// Sleep `d`; true if `stop` turned true meanwhile.
async fn pause(d: Duration, stop: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(d) => *stop.borrow(),
        r = stop.changed() => r.is_err() || *stop.borrow(),
    }
}

/// Count one failed pass of `job` on a fresh connection, closed at once. Best-effort: during an
/// outage nothing can be counted, and nothing needs to be; the work is not lost either way.
async fn count_failed_pass(n: usize, connect: &Connect, job: Job) {
    let counted = match connect(n).await {
        Ok(c) => park::count_failed_pass(&c, &job)
            .await
            .map_err(|e| e.to_string()),
        Err(e) => Err(e),
    };
    if let Err(e) = counted {
        tracing::warn!(
            "batch worker {n}: counting a failed pass of batch {} partition {}: {e}",
            job.batch_id,
            job.partition
        );
    }
}

/// Worker `n` (its connection `connect(n)`), until `stop` turns true.
pub async fn run(
    n: usize,
    d: Arc<Decider>,
    s: WorkerSettings,
    connect: Connect,
    stats: Arc<Stats>,
    mut stop: watch::Receiver<bool>,
) {
    let pacer = Arc::new(Pacer::new(s.pace));
    let mut conn: Option<Conn> = None;
    while !*stop.borrow() {
        let c = match conn.take() {
            Some(c) => c,
            None => {
                let opened = match connect(n).await {
                    Ok(client) => Conn::new(client, s.prepared_statements)
                        .await
                        .map_err(|e| e.to_string()),
                    Err(e) => Err(e),
                };
                match opened {
                    Ok(c) => c,
                    Err(e) => {
                        tracing::warn!("batch worker {n}: connect: {e}");
                        if pause(s.backoff, &mut stop).await {
                            return;
                        }
                        continue;
                    }
                }
            }
        };
        let leased = Arc::new(Leased::default());
        let task = tokio::spawn({
            let (d, leased, stats, pacer) =
                (d.clone(), leased.clone(), stats.clone(), pacer.clone());
            let mut c = c;
            async move {
                let ended = pass::run_paced(&mut c, &d, &leased, &stats, &pacer).await;
                (c, ended)
            }
        });
        // the pass's connection, kept only after a normal end with its ROLLBACK and unlock done
        let cause = match task.await {
            Ok((c, Ended { end, connection_ok })) => match end {
                PassEnd::Empty | PassEnd::Hidden | PassEnd::Parked | PassEnd::Done { .. } => {
                    if connection_ok {
                        conn = Some(c);
                    }
                    if matches!(end, PassEnd::Empty) && pause(s.poll, &mut stop).await {
                        return;
                    }
                    continue;
                }
                PassEnd::ReadFailed(e) => {
                    // only a lost connection: a read that failed on a live one is `Global`
                    tracing::info!("batch worker {n}: the connection is gone ({e}): reconnecting");
                    continue;
                }
                PassEnd::Global { .. } | PassEnd::Guard { .. } => {
                    drop(c);
                    stats.global_restarts.fetch_add(1, Ordering::SeqCst);
                    "global"
                }
            },
            Err(e) if e.is_panic() => {
                // the task's connection went with it: the server rolls back and drops the lease.
                // The unwind dropped the group's `Transaction` first, whose `Drop` queues one
                // `ROLLBACK` on that connection (tokio-postgres `transaction.rs`); nothing else
                // runs on it
                stats.panic_restarts.fetch_add(1, Ordering::SeqCst);
                tracing::error!("batch worker {n}: a pass panicked ({:?})", leased.get());
                "panic"
            }
            Err(e) => {
                tracing::error!("batch worker {n}: {e}");
                return;
            }
        };
        // an abnormal end: one failed pass for the leased partition (none if no lease was
        // taken), then the back-off, with no connection held
        if let Some(job) = leased.get() {
            count_failed_pass(n, &connect, job).await;
        }
        metrics::counter!(m::PASS_RESTARTS, "cause" => cause).increment(1);
        if pause(s.backoff, &mut stop).await {
            return;
        }
    }
}
