//! The worker's inner stages: each step of a command's transaction timed back to back into
//! `hptp_worker_stage_seconds{stage}` (no `worker` label: per process). Without a recorder
//! (tests, the harness in process) a lap costs a clock read.
use std::time::Instant;

/// A stopwatch whose every [`Laps::lap`] records the time since the last one.
pub(crate) struct Laps(Instant);

impl Laps {
    pub(crate) fn start() -> Laps {
        Laps(Instant::now())
    }

    /// Record the time since the start or the last lap as `stage`, and start the next.
    pub(crate) fn lap(&mut self, stage: &'static str) {
        let now = Instant::now();
        stages::record(stages::WORKER_STAGE, stage, now - self.0);
        self.0 = now;
    }
}
