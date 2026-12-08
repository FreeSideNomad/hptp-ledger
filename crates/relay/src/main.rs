//! `hptp-relay`: the outbox relay as a process. Settings come from the environment (see
//! `relay::config`); SIGTERM or Ctrl-C stops it at once; rows not yet
//! marked sent are published again by the next relay.
use relay::config::Config;
use std::process::ExitCode;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt().init();
    // first, so that a SIGTERM during setup stops the process too
    let mut term = signal(SignalKind::terminate()).expect("installing the SIGTERM handler");
    let (stop, stopped) = watch::channel(false);
    tokio::spawn(async move {
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
        tracing::info!("relay: shutting down");
        let _ = stop.send(true);
    });
    // a value that is not UTF-8 would otherwise read as unset and take its default
    for k in relay::config::VARIABLES {
        if let Err(std::env::VarError::NotUnicode(_)) = std::env::var(k) {
            tracing::error!("relay: {k} is not valid UTF-8");
            return ExitCode::FAILURE;
        }
    }
    let config = match Config::from_env(|k| std::env::var(k).ok()) {
        Ok(c) => c,
        Err(e) => {
            tracing::error!("relay: {e}");
            return ExitCode::FAILURE;
        }
    };
    tracing::info!(?config, "relay: starting");
    relay::worker::run(config, stopped).await;
    ExitCode::SUCCESS
}
