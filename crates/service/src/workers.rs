//! Intake workers, each restarted on a fresh connection when its connection fails.
use crate::{db, shutdown};
use intake::handler::LedgerHandler;
use reliable_command::worker::{self, Config};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

/// The pause before a failed worker reconnects.
pub const RESTART_AFTER: Duration = Duration::from_secs(1);

/// Run one worker until `stop` turns true or its sender is dropped: after the command in hand,
/// or at once while connecting. `worker::run` returns on a database error; then this
/// reconnects and runs it again.
pub async fn supervise(
    url: String,
    handler: Arc<LedgerHandler>,
    cfg: Config,
    stop: watch::Receiver<bool>,
) {
    let queue = intake::db::queue();
    while !*stop.borrow() {
        let connected = tokio::select! {
            c = db::worker(&url) => c,
            _ = shutdown::requested(stop.clone()) => return,
        };
        match connected {
            Ok(mut c) => match worker::run(&mut c, &queue, &*handler, &cfg, stop.clone()).await {
                Ok(()) => return,
                Err(e) => tracing::warn!("worker: {e}; reconnecting"),
            },
            Err(e) => tracing::warn!("worker: connect: {e}"),
        }
        let mut stop = stop.clone();
        tokio::select! {
            _ = tokio::time::sleep(RESTART_AFTER) => {}
            _ = stop.changed() => {}
        }
    }
}
