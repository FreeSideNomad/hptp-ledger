//! Wiring: migrate, then serve both APIs and run the workers and the sweep until shutdown, or
//! until a part the process cannot renew in place is lost.
use crate::config::Config;
use crate::{db, operator, shutdown, sweep, workers};
use axum::Router;
use axum::http::StatusCode;
use axum::routing::get;
use intake::handler::LedgerHandler;
use intake::http::{Api, command_router};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, watch};
use tokio::task::JoinSet;

/// How often the API's connections are checked.
pub const WATCH_EVERY: Duration = Duration::from_secs(1);

/// `GET /health` on the command listener: 200 while the process serves. A process that loses
/// an API connection exits instead of answering.
async fn health() -> StatusCode {
    StatusCode::OK
}

/// Completes, with what was lost, once either API connection is closed. The operator
/// connection is checked only while no operator request holds it.
async fn lost(api: &Api) -> String {
    loop {
        tokio::time::sleep(WATCH_EVERY).await;
        if api.db.is_closed() {
            return "the API's database connection was lost".into();
        }
        if api.operator.try_lock().is_ok_and(|c| c.is_closed()) {
            return "the operator database connection was lost".into();
        }
    }
}

/// Migrate the schema (the ledger's, reliable-command's, the command queue), load the product,
/// then serve the command API on `command` and the operator API on `operator`, with
/// `config.workers` intake workers and the sweep.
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
        let rt =
            ledger::product::load(&config.product_path).map_err(|e| format!("product: {e}"))?;
        let handler = Arc::new(LedgerHandler {
            rt,
            clock: config.clock,
        });
        let operator = db::operator(&url)
            .await
            .map_err(|e| format!("database: {e}"))?;
        Ok::<_, String>(Api {
            db: Arc::new(c),
            operator: Arc::new(Mutex::new(operator)),
            handler,
        })
    };
    let api = tokio::select! {
        api = setup => api?,
        _ = &mut shutdown => return Ok(()),
    };
    let handler = api.handler.clone();
    let (stop, stopped) = watch::channel(false);
    let mut tasks = JoinSet::new();
    for n in 1..=config.workers {
        tasks.spawn(workers::supervise(
            n,
            url.clone(),
            handler.clone(),
            reliable_command::worker::Config::default(),
            stopped.clone(),
        ));
    }
    tasks.spawn(sweep::run(
        url.clone(),
        handler,
        config.sweep_interval,
        stopped.clone(),
    ));
    let commands = command_router(api.clone()).merge(Router::new().route("/health", get(health)));
    let operators = operator::router(api.clone(), config.operator_token.as_str().into());
    let servers = [
        tokio::spawn(
            axum::serve(command, commands)
                .with_graceful_shutdown(shutdown::requested(stopped.clone()))
                .into_future(),
        ),
        tokio::spawn(
            axum::serve(operator, operators)
                .with_graceful_shutdown(shutdown::requested(stopped.clone()))
                .into_future(),
        ),
    ];
    let failure = tokio::select! {
        _ = &mut shutdown => None,
        lost = lost(&api) => Some(lost),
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
