//! `hptp-recon`: reconciliation as a process. Settings from the environment
//! (`recon::config`); SIGTERM or Ctrl-C settles once more and stops with exit 0, an error
//! exits 1.
use recon::config::Config;
use recon::runner::Runner;
use std::process::ExitCode;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt().init();
    match serve().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!("{e}");
            ExitCode::FAILURE
        }
    }
}

async fn serve() -> Result<(), String> {
    let (stop, stopped) = watch::channel(false);
    let mut term = signal(SignalKind::terminate()).map_err(|e| format!("SIGTERM: {e}"))?;
    tokio::spawn(async move {
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
        tracing::info!("stopping");
        let _ = stop.send(true);
    });
    let config = Config::from_env(|k| std::env::var(k).ok())
        .await
        .map_err(|e| e.to_string())?;
    telemetry::install(config.metrics_addr, &[]).await?;
    tracing::info!(
        brokers = %config.runner.brokers,
        topic = %config.runner.topic,
        products = config.runner.products.len(),
        first_day = %config.runner.first_day,
        audit = config.runner.archive.is_some(),
        sources = config.runner.sources.len(),
        "starting"
    );
    Runner::run(config.runner, config.store, stopped)
        .await
        .map_err(|e| e.to_string())
}
