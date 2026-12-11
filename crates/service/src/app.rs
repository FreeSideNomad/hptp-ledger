//! Wiring: migrate, then serve both APIs and run the workers and the sweep until shutdown, or
//! until a part the process cannot renew in place is lost. The parts are shared with the
//! roles (`crate::roles`), each of which runs some of them.
use crate::config::Config;
use crate::{db, health, operator, shutdown, sweep, workers};
use axum::Router;
use intake::handler::LedgerHandler;
use intake::http::{Api, QueuePath, command_router};
use ledger::clock::Clock;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_postgres::Client;

/// How often the API's connections are checked.
pub const WATCH_EVERY: Duration = Duration::from_secs(1);

/// Completes, with what was lost, once any API connection is closed. The operator
/// connection is checked only while no operator request holds it.
async fn lost(api: &Api) -> String {
    loop {
        tokio::time::sleep(WATCH_EVERY).await;
        if api.dbs.iter().any(Client::is_closed) {
            return "the API's database connection was lost".into();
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

/// How the api's submissions reach the database: `API_DB_CONNECTIONS` and
/// `PREPARED_STATEMENTS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Submissions {
    pub connections: usize,
    pub prepared_statements: bool,
}

/// The APIs' setup, once the schema is right: the handler, the operator connection, and the
/// connections for submissions: `first` (`api-<host>-1`) and, with more than one, the rest.
pub(crate) async fn open_api(
    url: &str,
    first: Client,
    submissions: Submissions,
    product_path: &Path,
    clock: Clock,
) -> Result<Api, String> {
    let handler = handler(product_path, clock)?;
    let mut dbs = vec![first];
    for i in 2..=submissions.connections {
        dbs.push(
            db::api_at(url, i)
                .await
                .map_err(|e| format!("database: {e}"))?,
        );
    }
    let operator = db::operator(url)
        .await
        .map_err(|e| format!("database: {e}"))?;
    Ok(Api::new(
        dbs,
        submissions.prepared_statements,
        operator,
        handler,
    ))
}

/// The command API, with `/health` (200 while the process serves: one that loses an API
/// connection exits instead), on `command`, and the operator API on `operator`. A command
/// request is answered within `deadline`.
pub(crate) fn api_listeners(
    api: &Api,
    operator_token: &str,
    deadline: Duration,
    command: TcpListener,
    operator: TcpListener,
) -> Vec<(TcpListener, Router)> {
    let path = Arc::new(QueuePath::new(api.clone()));
    vec![
        (
            command,
            command_router(api.clone(), path, deadline).merge(health::router(|| true)),
        ),
        (
            operator,
            operator::router(api.clone(), operator_token.into()),
        ),
    ]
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
            Ok(()) => "a worker or the sweep ended".to_string(),
            Err(e) => format!("a worker or the sweep failed: {e}"),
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
/// then serve the command API on `command` and the operator API on `operator`, with
/// `config.workers` intake workers and the sweep. This is the `all` role.
///
/// Returns `Ok` once `shutdown` completes, even during setup. Returns `Err` when setup fails,
/// when an API connection is lost (they are not renewed in place), or when a worker or the
/// sweep ends unexpectedly (a panic): the process exits non-zero and its supervisor restarts
/// it. Either way both listeners first stop accepting, requests in flight finish, each worker
/// finishes its command, and the sweep stops before its next account.
pub async fn serve(
    config: Config,
    command: TcpListener,
    operator: TcpListener,
    shutdown: impl Future<Output = ()>,
) -> Result<(), String> {
    let mut shutdown = std::pin::pin!(shutdown);
    let url = config.database_url.clone();
    let setup = async {
        let mut c = db::api(&url).await.map_err(|e| format!("database: {e}"))?;
        intake::db::migrate(&mut c)
            .await
            .map_err(|e| format!("schema: {e}"))?;
        let submissions = Submissions {
            connections: config.api_db_connections,
            prepared_statements: config.prepared_statements,
        };
        open_api(&url, c, submissions, &config.product_path, config.clock).await
    };
    let api = tokio::select! {
        api = setup => api?,
        _ = &mut shutdown => return Ok(()),
    };
    let handler = api.handler.clone();
    let (stop, stopped) = watch::channel(false);
    let live = Arc::new(AtomicUsize::new(0));
    let mut tasks = JoinSet::new();
    for n in 1..=config.workers {
        let counted = Arc::new(workers::Counted::new(handler.clone(), n));
        let cell = counted.cell();
        tasks.spawn(workers::supervise(
            url.clone(),
            counted,
            n,
            cell,
            config.lease.worker_config(),
            config.prepared_statements,
            stopped.clone(),
            live.clone(),
        ));
    }
    tasks.spawn(sweep::run(
        url.clone(),
        handler,
        config.sweep_interval,
        stopped,
    ));
    let listeners = api_listeners(
        &api,
        &config.operator_token,
        config.deadline,
        command,
        operator,
    );
    run_until(listeners, tasks, Some(&api), stop, shutdown).await
}
