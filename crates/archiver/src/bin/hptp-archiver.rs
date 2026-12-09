//! The event archiver: every message of the Kafka topic `events`, as Parquet in object storage.
//! Settings: see `archiver::config::Config`; S3 credentials and region from `AWS_*`.
use archiver::{archive, config::Config, connect};
use object_store::aws::AmazonS3Builder;
use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt().init();
    match main_().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!("{e}");
            ExitCode::FAILURE
        }
    }
}

async fn main_() -> Result<(), String> {
    let config = Config::from_env(|k| std::env::var(k).ok())?;
    telemetry::install(config.metrics_addr, &[]).await?;
    tracing::info!(?config, "starting");
    let consumer = connect::consumer(&config).map_err(|e| e.to_string())?;
    let store = connect::store(&config, AmazonS3Builder::from_env()).map_err(|e| e.to_string())?;
    archive::run(&config, &consumer, store.as_ref(), shutdown())
        .await
        .map_err(|e| e.to_string())
}

/// SIGTERM or Ctrl-C.
async fn shutdown() {
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("a SIGTERM handler");
    tokio::select! {
        _ = term.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
    tracing::info!("stopping");
}
