//! `hptp-recon`: reconciliation as a process. Settings from the environment
//! (`recon::config`); SIGTERM or Ctrl-C settles once more and stops with exit 0, an error
//! exits 1.
//!
//! `hptp-recon check --transit T --day D [--account N]` is recon by query's one-day check
//! (plan 9b): read-only, its result as JSON on stdout. Exit 0 when clean, 3 with a finding or
//! a pending account, 2 for bad arguments, 1 for an error.
use recon::config::{Config, RunConfig};
use recon::runner::Runner;
use std::process::ExitCode;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("check") {
        tracing_subscriber::fmt()
            .with_writer(std::io::stderr)
            .init();
        return check(&args[1..]).await;
    }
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

async fn check(args: &[String]) -> ExitCode {
    let (transit, day, account) = match recon::pass::parse_check_args(args) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("{e}\n{}", recon::pass::CHECK_USAGE);
            return ExitCode::from(2);
        }
    };
    let config = match RunConfig::from_env(|k| std::env::var(k).ok()) {
        Ok(c) => c,
        Err(e) => {
            tracing::error!("{e}");
            return ExitCode::FAILURE;
        }
    };
    match recon::check(&config, transit, day, account).await {
        Ok(c) => {
            println!(
                "{}",
                serde_json::to_string_pretty(&c).expect("the check serialises")
            );
            if c.clean() {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(3)
            }
        }
        Err(e) => {
            tracing::error!("{e}");
            ExitCode::FAILURE
        }
    }
}
