//! The batch rate cap (`BATCH_MAX_LINES_PER_S`; spec, "Mixed measurement", "The rate cap"): a
//! worker sleeps after each committed group as long as its share of the cap needs. The time is
//! kept on a schedule from the worker's start, so late wake-ups do not drift the rate; a worker
//! more than [`IDLE`] behind its schedule (an empty queue, a back-off) starts a fresh schedule,
//! so idle time is never saved up as a burst.
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// A group that starts more than this behind the schedule starts a fresh one.
pub const IDLE: Duration = Duration::from_secs(1);

#[derive(Debug)]
pub struct Pacer {
    /// One decided line's time at the worker's share of the cap; zero is off.
    per_line: Duration,
    /// When the lines decided so far are paid for.
    due: Mutex<Instant>,
}

impl Pacer {
    /// A pacer whose schedule starts now (the worker's start).
    pub fn new(per_line: Duration) -> Pacer {
        Pacer::starting(per_line, Instant::now())
    }

    /// A pacer whose schedule starts at `start`.
    pub fn starting(per_line: Duration, start: Instant) -> Pacer {
        Pacer {
            per_line,
            due: Mutex::new(start),
        }
    }

    /// No cap.
    pub fn off() -> Pacer {
        Pacer::new(Duration::ZERO)
    }

    /// How long to sleep at `now` after a group of `lines` decided lines that started at
    /// `started`.
    pub fn wait(&self, started: Instant, lines: u64, now: Instant) -> Duration {
        if self.per_line.is_zero() || lines == 0 {
            return Duration::ZERO;
        }
        let mut due = self.due.lock().unwrap_or_else(|e| e.into_inner());
        if started.saturating_duration_since(*due) > IDLE {
            *due = started;
        }
        *due += self.per_line * u32::try_from(lines).unwrap_or(u32::MAX);
        due.saturating_duration_since(now)
    }

    /// Sleeps as [`Pacer::wait`] says. Called between groups: no transaction, no row lock.
    pub async fn pace(&self, started: Instant, lines: u64) {
        let d = self.wait(started, lines, Instant::now());
        if !d.is_zero() {
            tokio::time::sleep(d).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    #[test]
    fn off_never_waits() {
        let s = Instant::now();
        assert_eq!(Pacer::off().wait(s, 50, s), Duration::ZERO);
    }

    #[test]
    fn groups_follow_the_schedule_without_drift() {
        let s = Instant::now();
        let p = Pacer::starting(10 * MS, s);
        // 10 lines earn 100 ms; 30 ms are spent
        assert_eq!(p.wait(s, 10, s + 30 * MS), 70 * MS);
        // overslept by 5 ms: the schedule stays (due s + 200 ms), it does not move to now
        assert_eq!(p.wait(s + 105 * MS, 10, s + 130 * MS), 70 * MS);
    }

    #[test]
    fn a_slow_worker_never_waits_and_an_idle_one_saves_up_nothing() {
        let s = Instant::now();
        let p = Pacer::starting(10 * MS, s);
        assert_eq!(p.wait(s, 10, s + 150 * MS), Duration::ZERO);
        // more than IDLE behind the schedule: a fresh one from this group
        let later = s + 5 * IDLE;
        assert_eq!(p.wait(later, 10, later), 100 * MS);
    }

    #[test]
    fn a_group_with_no_line_decided_waits_nothing() {
        let s = Instant::now();
        assert_eq!(Pacer::starting(10 * MS, s).wait(s, 0, s), Duration::ZERO);
    }
}
