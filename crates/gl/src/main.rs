//! `hptp-gl`: the GL consumer (plan 8). Exits 1 on any error, for its supervisor.
use gl::config::Config;
use gl::consumer;
use gl::state::Io;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

#[tokio::main]
async fn main() -> ExitCode {
    // KAFKA_DEBUG turns on librdkafka's debug contexts, which it logs at debug level
    let level = match std::env::var("KAFKA_DEBUG") {
        Ok(d) if !d.is_empty() => tracing::Level::DEBUG,
        _ => tracing::Level::INFO,
    };
    tracing_subscriber::fmt().with_max_level(level).init();
    let stop = Arc::new(AtomicBool::new(false));
    let on_signal = stop.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            on_signal.store(true, Ordering::Relaxed);
        }
    });
    let result = async {
        let config = Config::from_env()?;
        telemetry::install(config.metrics_addr, &[])
            .await
            .map_err(gl::GlError::Config)?;
        let mut io = Io::connect(&config).await?;
        let product = io.ledger.product.clone();
        consumer::run(&config, &mut io, &product, jiff::Timestamp::now, &stop).await
    }
    .await;
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!("{e}");
            ExitCode::FAILURE
        }
    }
}
