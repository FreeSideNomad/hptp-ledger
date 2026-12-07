//! Shutdown, as every long-running part of the service sees it: a `watch` that turns true.
use tokio::sync::watch;

/// Completes once `stop` turns true or its sender is dropped.
pub async fn requested(mut stop: watch::Receiver<bool>) {
    let _ = stop.wait_for(|s| *s).await;
}
