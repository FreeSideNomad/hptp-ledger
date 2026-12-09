//! `hptp-readstore`: the MongoDB read store, a consumer of `events`. Settings from the
//! environment (`readstore::config`); SIGTERM or Ctrl-C stops it with exit 0.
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
