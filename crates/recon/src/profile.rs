//! The profiling helpers of the runner and the reader (profiling Task 7): the reader's queue
//! gauge, the lag gauge's arithmetic, and the events and days kept until a settle makes their
//! effects durable.
use stages::{EventStamps, RECON_STAGE};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

/// The reads waiting on the reader task (`hptp_recon_reader_queue`): up when the runner sends
/// one, down when the reader takes it.
#[derive(Clone, Default)]
pub struct Depth(Arc<AtomicI64>);

impl Depth {
    pub fn up(&self) {
        let n = self.0.fetch_add(1, Ordering::Relaxed) + 1;
        metrics::gauge!("hptp_recon_reader_queue").set(n as f64);
    }

    pub fn down(&self) {
        let n = self.0.fetch_sub(1, Ordering::Relaxed) - 1;
        metrics::gauge!("hptp_recon_reader_queue").set(n as f64);
    }
}

/// The events behind the topic's high watermarks, from the offsets checkpointed (a partition
/// with no offset yet is read from 0).
pub fn lag(marks: &BTreeMap<i32, i64>, offsets: &BTreeMap<i32, i64>) -> i64 {
    marks
        .iter()
        .map(|(p, high)| (high - offsets.get(p).copied().unwrap_or(0)).max(0))
        .sum()
}

/// Set `hptp_recon_lag`.
pub fn set_lag(marks: &BTreeMap<i32, i64>, offsets: &BTreeMap<i32, i64>) {
    metrics::gauge!("hptp_recon_lag").set(lag(marks, offsets) as f64);
}

/// What a settle makes durable: the events received since the last one (their stamps and
/// receive times) and the days whose reports it writes (when each became ready).
#[derive(Default)]
pub struct Pending {
    events: Vec<(EventStamps, i64)>,
    days: Vec<Instant>,
}

impl Pending {
    pub fn event(&mut self, stamps: EventStamps, received_us: i64) {
        self.events.push((stamps, received_us));
    }

    /// A day's report was built: it was ready at `since`.
    pub fn day(&mut self, since: Instant) {
        self.days.push(since);
    }

    /// The settle is done at `durable_us` (and now): record each event's legs and each day's
    /// `day` stage, and forget them.
    pub fn durable(&mut self, durable_us: i64) {
        for (stamps, received) in self.events.drain(..) {
            stages::record_durable(&stamps, received, durable_us);
        }
        for since in self.days.drain(..) {
            stages::record(RECON_STAGE, "day", since.elapsed());
        }
    }
}

/// Record `d` under recon's `stage`.
pub fn stage(stage: &'static str, d: Duration) {
    stages::record(RECON_STAGE, stage, d);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map(v: &[(i32, i64)]) -> BTreeMap<i32, i64> {
        v.iter().copied().collect()
    }

    #[test]
    fn the_lag_is_the_high_watermarks_minus_the_checkpointed_offsets() {
        let marks = map(&[(0, 100), (1, 50), (2, 0)]);
        assert_eq!(lag(&marks, &map(&[(0, 90), (1, 50)])), 10);
        assert_eq!(lag(&marks, &map(&[(0, 100), (1, 50), (2, 0)])), 0);
        // no offset yet: read from the start
        assert_eq!(lag(&marks, &map(&[])), 150);
        // an offset past the mark never counts negative
        assert_eq!(lag(&marks, &map(&[(0, 120), (1, 40)])), 10);
    }

    #[test]
    fn the_queue_rises_and_falls_back_to_zero() {
        let (recorder, handle) = telemetry::recorder(&[]);
        let _g = ::metrics::set_default_local_recorder(&recorder);
        let depth = Depth::default();
        let gauge = |text: String| {
            text.lines().find_map(|l| {
                l.strip_prefix("hptp_recon_reader_queue ")?
                    .parse::<f64>()
                    .ok()
            })
        };
        depth.up();
        depth.up();
        assert_eq!(gauge(handle.render()), Some(2.0));
        depth.down();
        depth.down();
        assert_eq!(gauge(handle.render()), Some(0.0));
    }

    #[test]
    fn nothing_is_recorded_until_the_settle_is_durable() {
        let (recorder, handle) = telemetry::recorder(&[]);
        let _g = ::metrics::set_default_local_recorder(&recorder);
        let mut p = Pending::default();
        let stamps = EventStamps {
            accepted_us: Some(1_000_000),
            handled_us: Some(1_001_000),
            log_append_us: Some(1_002_000),
        };
        p.event(stamps, 1_003_000);
        p.event(stamps, 1_004_000);
        // an event with no stamps has no legs
        p.event(EventStamps::default(), 1_005_000);
        p.day(Instant::now());
        assert!(!handle.render().contains("hptp_event_stage_seconds"));
        p.durable(1_010_000);
        let text = handle.render();
        let count = |family: &str, stage: &str| -> f64 {
            text.lines()
                .filter(|l| l.starts_with(&format!("{family}_count{{")) && l.contains(stage))
                .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
                .sum()
        };
        for leg in ["receive_to_durable", "accept_to_applied", "queue_wait"] {
            assert_eq!(
                count("hptp_event_stage_seconds", &format!("stage=\"{leg}\"")),
                2.0,
                "{text}"
            );
        }
        assert_eq!(
            count("hptp_recon_stage_seconds", "stage=\"day\""),
            1.0,
            "{text}"
        );
        // forgotten: a second settle records nothing more
        p.durable(1_020_000);
        assert_eq!(
            count("hptp_event_stage_seconds", "stage=\"queue_wait\""),
            2.0
        );
    }
}
