//! Wiring: migrate, then serve both APIs and run the sweep until shutdown, or until a part the
//! process cannot renew in place is lost. The parts are shared with the roles (`crate::roles`),
//! each of which runs some of them.
//!
//! On this branch (mechanism A) the api decides each command in its request
//! (`intake::direct`): no command is queued, and no intake worker runs, whatever `WORKERS` says.
use crate::config::Config;
use crate::config::{Lease, UploadConfig};
use crate::workers::RESTART_AFTER;
use crate::{batch, db, health, operator, shutdown, sweep};
use axum::Router;
use intake::batch::http::BatchApi;
use intake::batch::spool::Spooler;
use intake::direct::{Connect, DirectPath, Pool};
use intake::handler::LedgerHandler;
use intake::http::{Api, command_router};
use intake::query::{ConnectQuery, QueryApi, query_router};
use ledger::clock::Clock;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinSet;

/// How often the API's connections are checked.
pub const WATCH_EVERY: Duration = Duration::from_secs(1);

/// How long the pool may have no open connection before the process gives up: the pool
/// replaces a closed connection in the background, so only a database gone this long ends it.
pub const POOL_LOST_AFTER: Duration = Duration::from_secs(WATCH_EVERY.as_secs() * 10);

/// The watchdog's rule for the pool: `open` connections now, and `none_since`, when it last
/// saw none (updated). True once it has seen none for [`POOL_LOST_AFTER`].
pub fn pool_lost(open: usize, none_since: &mut Option<Instant>, now: Instant) -> bool {
    if open > 0 {
        *none_since = None;
        return false;
    }
    let since = *none_since.get_or_insert(now);
    now.saturating_duration_since(since) >= POOL_LOST_AFTER
}

/// Completes, with what was lost, once no pool connection has been open for
/// [`POOL_LOST_AFTER`], or the operator connection is closed. A single pool connection that
/// closes is replaced in the background, and is not a loss. The operator connection is checked
/// only while no operator request holds it.
async fn lost(api: &Api) -> String {
    let mut none_since = None;
    loop {
        tokio::time::sleep(WATCH_EVERY).await;
        if pool_lost(api.pool.open_connections(), &mut none_since, Instant::now()) {
            return format!(
                "no API pool connection has been open for {} s",
                POOL_LOST_AFTER.as_secs()
            );
        }
        if api.operator.try_lock().is_ok_and(|c| c.is_closed()) {
            return "the operator database connection was lost".into();
        }
    }
}

/// The handler: the product at `product_path`, run by `clock`.
pub(crate) fn handler(product_path: &Path, clock: Clock) -> Result<Arc<LedgerHandler>, String> {
    let rt = ledger::product::load(product_path).map_err(|e| format!("product: {e}"))?;
    Ok(Arc::new(LedgerHandler { rt, clock }))
}

/// How the api's commands reach the database: `API_DB_CONNECTIONS`, `PREPARED_STATEMENTS`, and
/// the lease, whose `COMMAND_STATEMENT_TIMEOUT_SECS` is the pool's `statement_timeout`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Submissions {
    pub connections: usize,
    pub prepared_statements: bool,
    pub lease: Lease,
}

/// The pool's connector: connection `i` is `api-<host>-<i>` ([`db::api_transactions`]).
pub fn pool_connect(url: &str, statement_timeout_secs: i32) -> Connect {
    let url = url.to_string();
    Arc::new(move |i| {
        let url = url.clone();
        Box::pin(async move {
            db::api_transactions(&url, i, statement_timeout_secs)
                .await
                .map_err(|e| format!("database: {e}"))
        })
    })
}

/// The batch read pool's size: `GET /batches/...` and the operator's list and resume.
pub const BATCH_READ_CONNECTIONS: usize = 2;

/// The upload pool's connector: connection `i` is `batch-upload-<host>-<i>`, with the api's
/// transaction settings ([`db::api_session`]).
pub fn upload_connect(url: &str, statement_timeout_secs: i32) -> Connect {
    named_connect(url, db::batch_upload_name, statement_timeout_secs)
}

/// The batch read pool's connector: connection `i` is `batch-read-<host>-<i>`, with the api's
/// transaction settings ([`db::api_session`]).
pub fn read_connect(url: &str, statement_timeout_secs: i32) -> Connect {
    named_connect(url, db::batch_read_name, statement_timeout_secs)
}

fn named_connect(url: &str, name: fn(usize) -> String, statement_timeout_secs: i32) -> Connect {
    let url = url.to_string();
    Arc::new(move |i| {
        let url = url.clone();
        Box::pin(async move {
            db::api_session(&url, &name(i), statement_timeout_secs)
                .await
                .map_err(|e| format!("database: {e}"))
        })
    })
}

/// The batch routes' setup: the upload pool (`BATCH_UPLOAD_CONNECTIONS`), the read pool
/// ([`BATCH_READ_CONNECTIONS`]), and the spooler under `BATCH_SPOOL_DIR/<host>` (opening it
/// removes the spools this host's previous process left, and no other host's).
pub async fn open_batch_api(
    url: &str,
    upload: &UploadConfig,
    lease: Lease,
    clock: Clock,
) -> Result<BatchApi, String> {
    let timeout = lease.statement_timeout_secs;
    let pool = Pool::open(
        upload.connections,
        false,
        RESTART_AFTER,
        upload_connect(url, timeout),
    )
    .await?;
    let reads = Pool::open(
        BATCH_READ_CONNECTIONS,
        false,
        RESTART_AFTER,
        read_connect(url, timeout),
    )
    .await?;
    let dir = upload.spool_dir.join(db::host());
    let spooler = Spooler::open(dir.clone())
        .map_err(|e| format!("BATCH_SPOOL_DIR {}: {e}", dir.display()))?;
    Ok(BatchApi::new(
        pool,
        reads,
        Arc::new(spooler),
        upload.limits,
        upload.max_uploads,
        upload.deadline,
        clock,
    ))
}

/// The APIs' setup, once the schema is right: the handler, the operator connection, and the
/// pool of `API_DB_CONNECTIONS` connections for commands.
pub(crate) async fn open_api(
    url: &str,
    submissions: Submissions,
    product_path: &Path,
    clock: Clock,
) -> Result<Api, String> {
    let handler = handler(product_path, clock)?;
    let pool = Pool::open(
        submissions.connections,
        submissions.prepared_statements,
        RESTART_AFTER,
        pool_connect(url, submissions.lease.statement_timeout_secs),
    )
    .await?;
    let operator = db::operator(url)
        .await
        .map_err(|e| format!("database: {e}"))?;
    Ok(Api::new(pool, operator, handler))
}

/// The query connection's connector: [`db::query`] at `url`.
pub fn query_connect(url: &str) -> ConnectQuery {
    let url = url.to_string();
    Arc::new(move || {
        let url = url.clone();
        Box::pin(async move { db::query(&url).await.map_err(|e| format!("database: {e}")) })
    })
}

/// The query API's listener and the database URL its connection reads (account UI spec, D1).
pub struct QueryListener {
    pub listener: TcpListener,
    pub database_url: String,
}

/// The command API, with `/health` (200 while the process serves: one whose pool has had no
/// connection for [`POOL_LOST_AFTER`] exits instead), on `command`, and the operator API on
/// `operator`. A command request is decided in the request ([`DirectPath`]) and answered within
/// `deadline`. With `query`, the query API on its own listener, on a connection of its own,
/// opened on its first request. The batch routes are on `command` (upload and reads) and
/// `operator` (the list and resume, behind the token).
pub(crate) fn api_listeners(
    api: &Api,
    batch: &BatchApi,
    operator_token: &str,
    deadline: Duration,
    command: TcpListener,
    operator: TcpListener,
    query: Option<QueryListener>,
) -> Vec<(TcpListener, Router)> {
    let path = Arc::new(DirectPath::new(api.pool.clone(), api.handler.clone()));
    let query = query.map(|q| {
        let qa = QueryApi::new(api.handler.clone(), query_connect(&q.database_url));
        (q.listener, query_router(qa))
    });
    vec![
        (
            command,
            command_router(path, deadline)
                .merge(intake::batch::http::router(batch.clone()))
                .merge(health::router(|| true)),
        ),
        (
            operator,
            operator::router(api.clone(), batch.clone(), operator_token.into()),
        ),
    ]
    .into_iter()
    .chain(query)
    .collect()
}

/// Serve `listeners` and run `tasks` (spawned with `stop`'s receivers) until `shutdown`
/// completes, `api`'s connections are lost, or a task ends. Then stop: the listeners stop
/// accepting and finish the requests in flight, each worker finishes its command, the sweep
/// stops before its next account, and every task is awaited. `Ok` after a requested shutdown,
/// `Err` naming what ended it otherwise.
pub(crate) async fn run_until(
    listeners: Vec<(TcpListener, Router)>,
    mut tasks: JoinSet<()>,
    api: Option<&Api>,
    stop: watch::Sender<bool>,
    shutdown: Pin<&mut impl Future<Output = ()>>,
) -> Result<(), String> {
    let servers: Vec<_> = listeners
        .into_iter()
        .map(|(listener, router)| {
            tokio::spawn(
                axum::serve(listener, router)
                    .with_graceful_shutdown(shutdown::requested(stop.subscribe()))
                    .into_future(),
            )
        })
        .collect();
    let lost = async {
        match api {
            Some(api) => lost(api).await,
            None => std::future::pending().await,
        }
    };
    let failure = tokio::select! {
        _ = shutdown => None,
        lost = lost => Some(lost),
        Some(ended) = tasks.join_next() => Some(match ended {
            Ok(()) => "a background task ended (the sweep, a batch worker or the monitor)".to_string(),
            Err(e) => format!("a background task failed (the sweep, a batch worker or the monitor): {e}"),
        }),
    };
    match &failure {
        None => tracing::info!("shutting down"),
        Some(f) => tracing::error!("{f}; shutting down"),
    }
    let _ = stop.send(true);
    for s in servers {
        if let Ok(Err(e)) = s.await {
            tracing::error!("http: {e}");
        }
    }
    while tasks.join_next().await.is_some() {}
    failure.map_or(Ok(()), Err)
}

/// Migrate the schema (the ledger's, reliable-command's, the command queue), load the product,
/// then serve the command API (with the batch routes) on `command` and the operator API on
/// `operator`, with the sweep (and batch retention), the batch workers (`config.batch`) and the
/// batch monitor. No per-command intake worker runs (`config.workers` is ignored). This is the
/// `all` role.
///
/// Returns `Ok` once `shutdown` completes, even during setup. Returns `Err` when setup fails,
/// when the pool has had no connection for [`POOL_LOST_AFTER`] or the operator connection is
/// lost, or when a background task ends unexpectedly (a panic): the process exits non-zero and its
/// supervisor restarts it. Either way both listeners first stop accepting, requests in flight
/// finish, and the sweep stops before its next account.
pub async fn serve(
    config: Config,
    command: TcpListener,
    operator: TcpListener,
    shutdown: impl Future<Output = ()>,
) -> Result<(), String> {
    serve_with(config, command, operator, None, shutdown).await
}

/// [`serve`], with the query API on `query` (bound from `config.query_addr` by the binary).
pub async fn serve_with(
    config: Config,
    command: TcpListener,
    operator: TcpListener,
    query: Option<TcpListener>,
    shutdown: impl Future<Output = ()>,
) -> Result<(), String> {
    let mut shutdown = std::pin::pin!(shutdown);
    let url = config.database_url.clone();
    let setup = async {
        let mut c = db::connect_as(&url, "hptp-ledger migrate")
            .await
            .map_err(|e| format!("database: {e}"))?;
        intake::db::migrate(&mut c)
            .await
            .map_err(|e| format!("schema: {e}"))?;
        drop(c);
        let submissions = Submissions {
            connections: config.api_db_connections,
            prepared_statements: config.prepared_statements,
            lease: config.lease,
        };
        let api = open_api(&url, submissions, &config.product_path, config.clock).await?;
        let batch = open_batch_api(&url, &config.upload, config.lease, config.clock).await?;
        Ok::<_, String>((api, batch))
    };
    let (api, batch_api) = tokio::select! {
        r = setup => r?,
        _ = &mut shutdown => return Ok(()),
    };
    let handler = api.handler.clone();
    let (stop, stopped) = watch::channel(false);
    if config.workers > 0 {
        tracing::info!(
            workers = config.workers,
            "the api decides each command in its request: no intake worker starts"
        );
    }
    let mut tasks = JoinSet::new();
    batch::spawn(
        &mut tasks,
        &url,
        handler.clone(),
        &config.batch,
        config.prepared_statements,
        &stopped,
    );
    tasks.spawn(sweep::run(
        url.clone(),
        handler,
        config.sweep_interval,
        config.batch.retention_days,
        stopped,
    ));
    let listeners = api_listeners(
        &api,
        &batch_api,
        &config.operator_token,
        config.deadline,
        command,
        operator,
        query.map(|listener| QueryListener {
            listener,
            database_url: config
                .query_database_url
                .clone()
                .unwrap_or_else(|| config.database_url.clone()),
        }),
    );
    run_until(listeners, tasks, Some(&api), stop, shutdown).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_watchdog_exits_only_after_the_pool_has_had_no_connection_for_ten_periods() {
        let t0 = Instant::now();
        let mut none_since = None;
        // one connection or more open: never lost, however long
        assert!(!pool_lost(1, &mut none_since, t0));
        assert!(!pool_lost(3, &mut none_since, t0 + POOL_LOST_AFTER * 5));
        assert_eq!(none_since, None);
        // none from t1: lost once ten periods have passed
        let t1 = t0 + Duration::from_secs(100);
        assert!(!pool_lost(0, &mut none_since, t1));
        assert!(!pool_lost(
            0,
            &mut none_since,
            t1 + POOL_LOST_AFTER - WATCH_EVERY
        ));
        assert!(pool_lost(0, &mut none_since, t1 + POOL_LOST_AFTER));
        // one reopened in between starts the count again
        let mut none_since = None;
        assert!(!pool_lost(0, &mut none_since, t1));
        assert!(!pool_lost(1, &mut none_since, t1 + WATCH_EVERY * 9));
        assert!(!pool_lost(0, &mut none_since, t1 + POOL_LOST_AFTER));
        assert!(pool_lost(0, &mut none_since, t1 + POOL_LOST_AFTER * 2));
        assert_eq!(POOL_LOST_AFTER, WATCH_EVERY * 10);
    }
}
