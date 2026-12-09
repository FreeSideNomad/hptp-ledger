//! `hptp-ledger`: the ledger service. Settings come from the environment (`service::config`).
//! It exits 0 after SIGTERM or Ctrl-C, and non-zero when it cannot go on (`service::app::serve`):
//! run it under a supervisor that restarts it.
use service::config::Config;
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};

#[tokio::main]
async fn main() -> Result<(), String> {
    // First, so SIGTERM is handled during setup too: as PID 1 in a container, a signal with no
    // handler is ignored.
    let mut term = signal(SignalKind::terminate()).map_err(|e| format!("SIGTERM: {e}"))?;
    let shutdown = async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    };
    tracing_subscriber::fmt().init();
    let config = Config::from_env(|name| std::env::var(name).ok())?;
    let bind = |addr| async move {
        TcpListener::bind(addr)
            .await
            .map_err(|e| format!("bind {addr}: {e}"))
    };
    let command = bind(config.command_addr).await?;
    let operator = bind(config.operator_addr).await?;
    service::metrics::install(config.metrics_addr).await?;
    tracing::info!(?config, "listening");
    service::app::serve(config, command, operator, shutdown).await
}
