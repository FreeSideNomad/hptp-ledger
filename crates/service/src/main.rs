//! `hptp-ledger [migrate|api|worker|batch-worker|sweep|all]`: the ledger service, one role per process (with
//! no argument it runs `all`). Settings come from the environment (`service::config`).
//!
//! Each listener it binds is printed to stdout as `hptp-ledger listening <name> <addr>`
//! (`command`, `operator`, `health` or `metrics`; the bound address, so port 0 shows its real port).
//! `migrate` exits 0 once the schema is applied. The others exit 0 after SIGTERM or Ctrl-C, and
//! non-zero, with the error on stderr, when they cannot go on (`service::roles`,
//! `service::app::serve`): run them under a supervisor that restarts them.
use service::config::{
    ApiConfig, BatchWorkerConfig, Config, MigrateConfig, Role, SweepConfig, WorkerConfig,
};
use service::{app, roles};
use std::future::Future;
use std::io::Write;
use std::net::SocketAddr;
use std::process::ExitCode;
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};

#[tokio::main]
async fn main() -> ExitCode {
    // First, so SIGTERM is handled during setup too: as PID 1 in a container, a signal with no
    // handler is ignored.
    let mut term = match signal(SignalKind::terminate()) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("hptp-ledger: SIGTERM: {e}");
            return ExitCode::FAILURE;
        }
    };
    let shutdown = async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    };
    tracing_subscriber::fmt().init();
    let role = match Role::from_arg(std::env::args().nth(1).as_deref()) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("hptp-ledger: {e}");
            return ExitCode::FAILURE;
        }
    };
    match run(role, shutdown).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("hptp-ledger {}: {e}", role.name());
            ExitCode::FAILURE
        }
    }
}

/// The query listener, when `QUERY_ADDR` asks for one.
async fn bind_query(addr: Option<SocketAddr>) -> Result<Option<TcpListener>, String> {
    match addr {
        Some(a) => Ok(Some(bind("query", a).await?)),
        None => Ok(None),
    }
}

/// Bind `addr` and print its `listening` line.
async fn bind(name: &str, addr: SocketAddr) -> Result<TcpListener, String> {
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|e| format!("bind {name} {addr}: {e}"))?;
    let bound = listener
        .local_addr()
        .map_err(|e| format!("bind {name} {addr}: {e}"))?;
    let mut out = std::io::stdout().lock();
    writeln!(out, "hptp-ledger listening {name} {bound}")
        .and_then(|()| out.flush())
        .map_err(|e| format!("stdout: {e}"))?;
    Ok(listener)
}

/// With `addr` (`METRICS_ADDR`), bind it, print its `listening` line, install the recorder and
/// serve `GET /metrics` there; `None` does nothing.
async fn metrics(addr: Option<SocketAddr>) -> Result<(), String> {
    match addr {
        Some(addr) => service::metrics::install_on(bind("metrics", addr).await?),
        None => Ok(()),
    }
}

async fn run(role: Role, shutdown: impl Future<Output = ()>) -> Result<(), String> {
    let var = |name: &str| std::env::var(name).ok();
    match role {
        Role::Migrate => {
            let cfg = MigrateConfig::from_env(var)?;
            tracing::info!(?cfg, "migrating");
            tokio::select! {
                r = roles::migrate(cfg) => r,
                _ = shutdown => Err("stopped before the schema was applied".into()),
            }
        }
        Role::Api => {
            let cfg = ApiConfig::from_env(var)?;
            let command = bind("command", cfg.command_addr).await?;
            let operator = bind("operator", cfg.operator_addr).await?;
            let query = bind_query(cfg.query_addr).await?;
            metrics(cfg.metrics_addr).await?;
            tracing::info!(?cfg, "api");
            roles::api(cfg, command, operator, query, shutdown).await
        }
        Role::Worker => {
            let cfg = WorkerConfig::from_env(var)?;
            let health = bind("health", cfg.health_addr).await?;
            metrics(cfg.metrics_addr).await?;
            tracing::info!(?cfg, "worker");
            roles::worker(cfg, health, shutdown).await
        }
        Role::BatchWorker => {
            let cfg = BatchWorkerConfig::from_env(var)?;
            let health = bind("health", cfg.health_addr).await?;
            metrics(cfg.metrics_addr).await?;
            tracing::info!(?cfg, "batch-worker");
            roles::batch_worker(cfg, health, shutdown).await
        }
        Role::Sweep => {
            let cfg = SweepConfig::from_env(var)?;
            let health = bind("health", cfg.health_addr).await?;
            metrics(cfg.metrics_addr).await?;
            tracing::info!(?cfg, "sweep");
            roles::sweep(cfg, health, shutdown).await
        }
        Role::All => {
            let cfg = Config::from_env(var)?;
            let command = bind("command", cfg.command_addr).await?;
            let operator = bind("operator", cfg.operator_addr).await?;
            let query = bind_query(cfg.query_addr).await?;
            metrics(cfg.metrics_addr).await?;
            tracing::info!(?cfg, "all");
            app::serve_with(cfg, command, operator, query, shutdown).await
        }
    }
}
