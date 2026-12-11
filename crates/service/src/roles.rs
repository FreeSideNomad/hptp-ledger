//! The roles a process runs, besides `all` (`crate::app::serve`). Only `migrate` changes the
//! schema; `api`, `worker`, `batch-worker` and `sweep` wait for it (`crate::schema::wait`).
//!
//! Each long-running role returns `Ok` once `shutdown` completes, during setup too (then
//! nothing starts), and `Err` when it cannot go on, as `serve` does.
use crate::app::{self, api_listeners, open_api, open_batch_api, run_until};
use crate::config::{ApiConfig, BatchWorkerConfig, MigrateConfig, SweepConfig, WorkerConfig};
use crate::{batch, db, health, schema, sweep};
use std::future::Future;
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

/// Once the schema is right: the command API (and `/health`, and the batch routes) on `command`,
/// the operator API on `operator`, and with `query` the query API. It ends with `Err` when its pool has had no connection for
/// [`app::POOL_LOST_AFTER`], or it loses the operator connection.
pub async fn api(
    cfg: ApiConfig,
    command: TcpListener,
    operator: TcpListener,
    query: Option<TcpListener>,
    shutdown: impl Future<Output = ()>,
) -> Result<(), String> {
    let mut shutdown = std::pin::pin!(shutdown);
    let url = cfg.database_url.clone();
    let setup = async {
        schema::wait(&url, cfg.schema_wait).await?;
        let submissions = app::Submissions {
            connections: cfg.api_db_connections,
            prepared_statements: cfg.prepared_statements,
            lease: cfg.lease,
        };
        let api = open_api(&url, submissions, &cfg.product_path, cfg.clock).await?;
        let batch = open_batch_api(&url, &cfg.upload, cfg.lease, cfg.clock).await?;
        Ok::<_, String>((api, batch))
    };
    let (api, batch) = tokio::select! {
        r = setup => r?,
        _ = &mut shutdown => return Ok(()),
    };
    let (stop, _) = watch::channel(false);
    let query = query.map(|listener| app::QueryListener {
        listener,
        database_url: cfg
            .query_database_url
            .clone()
            .unwrap_or_else(|| cfg.database_url.clone()),
    });
    let listeners = api_listeners(
        &api,
        &batch,
        &cfg.operator_token,
        cfg.deadline,
        command,
        operator,
        query,
    );
    run_until(listeners, JoinSet::new(), Some(&api), stop, shutdown).await
}

/// Once the schema is right: `/health` on `health`, 200 at once. On this branch the api decides
/// each command in its request, so the role starts no intake worker, whatever `cfg.workers`
/// says, and is ready with none (the stack's health checks and the harness's shape check pass
/// unchanged).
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
    tokio::select! {
        h = setup => { h?; }
        _ = &mut shutdown => return Ok(()),
    };
    tracing::info!(
        workers = cfg.workers,
        "the api decides each command in its request: no intake worker starts"
    );
    let (stop, _) = watch::channel(false);
    run_until(
        vec![(health, health::router(|| true))],
        JoinSet::new(),
        None,
        stop,
        shutdown,
    )
    .await
}

/// Once the schema is right: `BATCH_WORKERS` batch workers and the batch monitor, and `/health`
/// on `health`, 200 while it runs. A worker or the monitor ending unexpectedly (a panic the
/// worker could not catch) ends the role, for its supervisor to restart it.
pub async fn batch_worker(
    cfg: BatchWorkerConfig,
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
    batch::spawn(
        &mut tasks,
        &cfg.database_url,
        handler,
        &cfg.batch,
        cfg.prepared_statements,
        &stopped,
    );
    run_until(
        vec![(health, health::router(|| true))],
        tasks,
        None,
        stop,
        shutdown,
    )
    .await
}

/// Once the schema is right: the roll-in sweep (and batch retention), and `/health` on `health`. The sweep ending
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
        cfg.batch_retention_days,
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
