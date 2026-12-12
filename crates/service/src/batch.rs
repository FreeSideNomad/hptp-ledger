//! The batch workers and the batch monitor of a process (`batch-worker`, `all`).
use crate::config::BatchConfig;
use crate::db;
use intake::batch::pass::{Decider, Stats};
use intake::batch::worker::{self, WorkerSettings};
use intake::direct::Connect;
use intake::handler::LedgerHandler;
use std::sync::Arc;
use tokio::sync::watch;
use tokio::task::JoinSet;

/// Batch worker `n`'s connector ([`db::batch_worker`]): its pass's connection and the fresh one
/// that counts a failed pass both carry the worker session.
pub fn connect_worker(url: &str) -> Connect {
    let url = url.to_string();
    Arc::new(move |n| {
        let url = url.clone();
        Box::pin(async move {
            db::batch_worker(&url, n)
                .await
                .map_err(|e| format!("database: {e}"))
        })
    })
}

/// The batch monitor's connector, named [`db::batch_monitor_name`].
pub fn connect_monitor(url: &str) -> Connect {
    let url = url.to_string();
    Arc::new(move |_| {
        let url = url.clone();
        Box::pin(async move {
            db::connect_as(&url, &db::batch_monitor_name())
                .await
                .map_err(|e| format!("database: {e}"))
        })
    })
}

/// `cfg.workers` workers and the monitor, each on its own task, stopping with `stop`.
/// `handler` is the process's one handler (`app::handler`), shared with its API if it has one.
pub fn spawn(
    tasks: &mut JoinSet<()>,
    url: &str,
    handler: Arc<LedgerHandler>,
    cfg: &BatchConfig,
    prepared_statements: bool,
    stop: &watch::Receiver<bool>,
) {
    metrics::counter!(intake::batch::metrics::WORKER_RESTARTS).increment(1);
    metrics::gauge!(intake::batch::metrics::WORKERS).set(cfg.workers as f64);
    metrics::gauge!(intake::batch::metrics::MAX_LINES_PER_S).set(f64::from(cfg.max_lines_per_s));
    let d = Arc::new(Decider {
        handler,
        settings: cfg.pass(),
    });
    let settings = WorkerSettings {
        poll: cfg.poll,
        backoff: cfg.backoff,
        prepared_statements,
        pace: cfg.pace(),
    };
    for n in 1..=cfg.workers {
        tasks.spawn(worker::run(
            n,
            d.clone(),
            settings,
            connect_worker(url),
            Arc::new(Stats::default()),
            stop.clone(),
        ));
    }
    tasks.spawn(intake::batch::monitor::run(
        connect_monitor(url),
        intake::batch::monitor::EVERY,
        stop.clone(),
    ));
}
