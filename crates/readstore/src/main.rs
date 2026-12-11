//! `hptp-readstore`: the MongoDB read store, a consumer of `events`. Settings from the
//! environment (`readstore::config`); SIGTERM or Ctrl-C stops it with exit 0.
//!
//! `hptp-readstore repair --account N --from YYYY-MM-DD`: the operator's repair mark
//! (`readstore::repair`). It reads only `MONGODB_URI` and `MONGODB_DATABASE`, marks the account
//! and exits; the running read store repairs it.
use readstore::config::Config;
use readstore::handler::Handler;
use readstore::store::ReadStore;
use std::process::ExitCode;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;

#[tokio::main]
async fn main() -> ExitCode {
    // KAFKA_DEBUG turns on librdkafka's debug contexts, which it logs at debug level
    let level = match std::env::var("KAFKA_DEBUG") {
        Ok(d) if !d.is_empty() => tracing::Level::DEBUG,
        _ => tracing::Level::INFO,
    };
    tracing_subscriber::fmt().with_max_level(level).init();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let run = match args.split_first() {
        None => serve().await,
        Some((cmd, rest)) if cmd == "repair" => match readstore::repair::parse_args(rest) {
            Ok((account, from)) => repair(account, from).await,
            Err(e) => return usage(&e),
        },
        Some((cmd, _)) => return usage(&format!("unknown command {cmd}")),
    };
    match run {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!("{e}");
            ExitCode::FAILURE
        }
    }
}

fn usage(problem: &str) -> ExitCode {
    eprintln!("{problem}\n{}", readstore::repair::USAGE);
    ExitCode::from(2)
}

/// Mark `account` diverged from `from` in the store at `MONGODB_URI`.
async fn repair(account: i64, from: jiff::civil::Date) -> Result<(), String> {
    let uri = std::env::var("MONGODB_URI")
        .ok()
        .filter(|v| !v.is_empty())
        .ok_or("MONGODB_URI is not set")?;
    let database = std::env::var("MONGODB_DATABASE")
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "readstore".to_string());
    let client = mongodb::Client::with_uri_str(&uri)
        .await
        .map_err(|e| format!("MONGODB_URI: {e}"))?;
    let store = ReadStore::new(client, &database)
        .await
        .map_err(|e| e.to_string())?;
    let doc = readstore::repair::mark(&store, account, from)
        .await
        .map_err(|e| e.to_string())?;
    tracing::info!(
        account,
        %from,
        rev = doc.rev,
        closed_through = ?doc.progress.closed_through,
        diverged = ?doc.progress.diverged,
        "marked for repair"
    );
    Ok(())
}

async fn serve() -> Result<(), String> {
    let (stop, stopped) = watch::channel(false);
    let mut term = signal(SignalKind::terminate()).map_err(|e| format!("SIGTERM: {e}"))?;
    tokio::spawn(async move {
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
        let _ = stop.send(true);
    });
    let config = Config::from_env()?;
    telemetry::install(config.metrics_addr, &[]).await?;
    tracing::info!(?config, "starting");
    let product = ledger::product::load(std::path::Path::new(&config.product_path))
        .map_err(|e| format!("PRODUCT_PATH {}: {e}", config.product_path))?;
    let client = mongodb::Client::with_uri_str(&config.mongodb_uri)
        .await
        .map_err(|e| format!("MONGODB_URI: {e}"))?;
    let store = ReadStore::new(client, &config.mongodb_database)
        .await
        .map_err(|e| e.to_string())?;
    let mut handler = Handler::new(store, &config.ledger_repair_url, product.product().clone())
        .await
        .map_err(|e| e.to_string())?;
    readstore::consumer::run(&mut handler, &config, stopped)
        .await
        .map_err(|e| e.to_string())
}
