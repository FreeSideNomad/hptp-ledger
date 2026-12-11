//! `hptp-recon`: reconciliation by query as a process (`recon::run`). Settings from the
//! environment (`recon::config::RunConfig`); SIGTERM or Ctrl-C stops it with exit 0 at the end
//! of the current pass, an error (another recon holding the lock, a lost lock) exits 1.
//!
//! `hptp-recon check --transit T --day D [--account N]` is the one-day check: read-only, its
//! result as JSON on stdout. Exit 0 when clean; 3 with a finding, or while the day is pending:
//! a counted account whose read-store document is not ready (`readstore_pending`), or the GL not
//! having written the day yet (`gl` null); 2 for bad arguments; 1 for an error.
use recon::config::RunConfig;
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
    let config = RunConfig::from_env(|k| std::env::var(k).ok()).map_err(|e| e.to_string())?;
    telemetry::install(config.metrics_addr, &recon::buckets()).await?;
    recon::run(config, stopped).await.map_err(|e| e.to_string())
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
