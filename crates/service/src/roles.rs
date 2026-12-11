//! The roles a process runs, besides `all` (`crate::app::serve`). Only `migrate` changes the
//! schema; `api`, `worker` and `sweep` wait for it (`crate::schema::wait`).
//!
//! Each long-running role returns `Ok` once `shutdown` completes, during setup too (then
//! nothing starts), and `Err` when it cannot go on, as `serve` does.
use crate::app::{self, api_listeners, open_api, run_until};
use crate::config::{ApiConfig, MigrateConfig, SweepConfig, WorkerConfig};
use crate::{db, health, schema, sweep, workers};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinSet;

/// Apply the schema (the ledger's, reliable-command's, the command queue), then return. A
/// database with a ledger migration this binary does not know is refused.
pub async fn migrate(cfg: MigrateConfig) -> Result<(), String> {
    let mut c = db::connect_as(&cfg.database_url, "hptp-ledger migrate")
        .await
        .map_err(|e| format!("database: {e}"))?;
    intake::db::migrate(&mut c)
        .await
        .map_err(|e| format!("schema: {e}"))
}

/// Once the schema is right: the command API (and `/health`) on `command`, the operator API on
/// `operator`. It ends with `Err` when it loses either connection.
pub async fn api(
    cfg: ApiConfig,
    command: TcpListener,
    operator: TcpListener,
    shutdown: impl Future<Output = ()>,
) -> Result<(), String> {
    let mut shutdown = std::pin::pin!(shutdown);
    let url = cfg.database_url.clone();
    let setup = async {
        schema::wait(&url, cfg.schema_wait).await?;
        let c = db::api(&url).await.map_err(|e| format!("database: {e}"))?;
        let submissions = app::Submissions {
            connections: cfg.api_db_connections,
            prepared_statements: cfg.prepared_statements,
        };
        open_api(&url, c, submissions, &cfg.product_path, cfg.clock).await
    };
    let api = tokio::select! {
        api = setup => api?,
        _ = &mut shutdown => return Ok(()),
    };
    let (stop, _) = watch::channel(false);
    let listeners = api_listeners(&api, &cfg.operator_token, cfg.deadline, command, operator);
    run_until(listeners, JoinSet::new(), Some(&api), stop, shutdown).await
}

/// Once the schema is right: `cfg.workers` intake workers, and `/health` on `health`, 200 while
/// every worker holds a connection. A worker that ends unexpectedly (a panic) ends the role.
pub async fn worker(
    cfg: WorkerConfig,
    health: TcpListener,
    shutdown: impl Future<Output = ()>,
) -> Result<(), String> {
    let mut shutdown = std::pin::pin!(shutdown);
    let setup = async {
        schema::wait(&cfg.database_url, cfg.schema_wait).await?;
        app::handler(&cfg.product_path, cfg.clock)
    };
    let handler = tokio::select! {
        h = setup => h?,
        _ = &mut shutdown => return Ok(()),
    };
    let (stop, stopped) = watch::channel(false);
    let live = Arc::new(AtomicUsize::new(0));
    let mut tasks = JoinSet::new();
    for n in 1..=cfg.workers {
        let counted = Arc::new(workers::Counted::new(handler.clone(), n));
        let cell = counted.cell();
        tasks.spawn(workers::supervise(
            cfg.database_url.clone(),
            counted,
            n,
            cell,
            cfg.lease.worker_config(),
            cfg.prepared_statements,
            stopped.clone(),
            live.clone(),
        ));
    }
    let workers = cfg.workers;
    let ready = move || live.load(Ordering::SeqCst) == workers;
    run_until(
        vec![(health, health::router(ready))],
        tasks,
        None,
        stop,
        shutdown,
    )
    .await
}

/// Once the schema is right: the roll-in sweep, and `/health` on `health`. The sweep ending
/// unexpectedly (a panic) ends the role.
pub async fn sweep(
    cfg: SweepConfig,
    health: TcpListener,
    shutdown: impl Future<Output = ()>,
) -> Result<(), String> {
    let mut shutdown = std::pin::pin!(shutdown);
    let setup = async {
        schema::wait(&cfg.database_url, cfg.schema_wait).await?;
        app::handler(&cfg.product_path, cfg.clock)
    };
    let handler = tokio::select! {
        h = setup => h?,
        _ = &mut shutdown => return Ok(()),
    };
    let (stop, stopped) = watch::channel(false);
    let mut tasks = JoinSet::new();
    tasks.spawn(sweep::run(
        cfg.database_url.clone(),
        handler,
        cfg.sweep_interval,
        stopped,
    ));
    run_until(
        vec![(health, health::router(|| true))],
        tasks,
        None,
        stop,
        shutdown,
    )
    .await
}
