//! Intake workers, each restarted on a fresh connection when its connection fails.
use crate::{db, shutdown};
use reliable_command::worker::{self, Config, Handler};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::watch;

/// The pause before a failed worker reconnects.
pub const RESTART_AFTER: Duration = Duration::from_secs(1);

/// One count in `live` while it lives: released however the worker's run ends.
struct Holding(Arc<AtomicUsize>);

impl Holding {
    fn new(live: &Arc<AtomicUsize>) -> Holding {
        live.fetch_add(1, Ordering::SeqCst);
        Holding(live.clone())
    }
}

impl Drop for Holding {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Run one worker until `stop` turns true or its sender is dropped: after the command in hand,
/// or at once while connecting. `worker::run` returns on a database error; then this
/// reconnects and runs it again. `live` counts this worker while it holds a connection and
/// runs on it.
pub async fn supervise<H: Handler + Send + Sync + 'static>(
    url: String,
    handler: Arc<H>,
    cfg: Config,
    stop: watch::Receiver<bool>,
    live: Arc<AtomicUsize>,
) {
    let queue = intake::db::queue();
    while !*stop.borrow() {
        let connected = tokio::select! {
            c = db::worker(&url) => c,
            _ = shutdown::requested(stop.clone()) => return,
        };
        match connected {
            Ok(mut c) => {
                let _live = Holding::new(&live);
                match worker::run(&mut c, &queue, &*handler, &cfg, stop.clone()).await {
                    Ok(()) => return,
                    Err(e) => tracing::warn!("worker: {e}; reconnecting"),
                }
            }
            Err(e) => tracing::warn!("worker: connect: {e}"),
        }
        let mut stop = stop.clone();
        tokio::select! {
            _ = tokio::time::sleep(RESTART_AFTER) => {}
            _ = stop.changed() => {}
        }
    }
}
