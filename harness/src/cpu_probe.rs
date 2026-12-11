//! How fast the machine was during a run: a fixed piece of CPU work, timed. The same code on
//! a slower core, or on one shared with the host's other processes, takes longer, so two
//! runs whose probes differ ran on machines of different speed, whatever their code.

use serde::Serialize;
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Steps of [`work`]: about 3 ms on the M5's fast cores.
const STEPS: u32 = 2_000_000;

/// The probe's work: [`STEPS`] steps of a xorshift generator, which no compiler can skip.
pub fn work() -> u64 {
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    for _ in 0..std::hint::black_box(STEPS) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
    }
    std::hint::black_box(x)
}

/// How long [`work`] took, once.
pub fn probe() -> Duration {
    let t = Instant::now();
    work();
    t.elapsed()
}

/// [`probe`] on a thread of its own, every `every`, until stopped; each sample handed on with
/// when it was taken (Unix ms) as it is taken.
pub struct Sampler {
    stop: mpsc::Sender<()>,
    thread: JoinHandle<Vec<Duration>>,
}

impl Sampler {
    pub fn start(every: Duration, on_sample: impl Fn(i64, Duration) + Send + 'static) -> Sampler {
        let (stop, stopped) = mpsc::channel();
        let thread = std::thread::spawn(move || {
            let mut samples = Vec::new();
            loop {
                let d = probe();
                on_sample(jiff::Timestamp::now().as_millisecond(), d);
                samples.push(d);
                match stopped.recv_timeout(every) {
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                    _ => return samples,
                }
            }
        });
        Sampler { stop, thread }
    }

    /// Stop, and the samples taken.
    pub fn stop(self) -> Vec<Duration> {
        let _ = self.stop.send(());
        self.thread.join().unwrap_or_default()
    }
}

/// The `q` quantile of `v` (sorted in place), interpolated, in µs.
fn quantile_us(v: &mut [Duration], q: f64) -> Option<f64> {
    if v.is_empty() {
        return None;
    }
    v.sort();
    let at = q * (v.len() - 1) as f64;
    let (lo, hi) = (at.floor() as usize, at.ceil() as usize);
    let us = |d: Duration| d.as_secs_f64() * 1e6;
    Some(us(v[lo]) + (us(v[hi]) - us(v[lo])) * (at - lo as f64))
}

/// `results.json`'s `machine`.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct MachineSpeed {
    /// The probe's median before the load started, µs.
    pub idle_us: Option<f64>,
    /// The probe's median and 90th percentile while the load ran, µs.
    pub during_p50_us: Option<f64>,
    pub during_p90_us: Option<f64>,
    /// Samples taken while the load ran.
    pub samples: usize,
}

impl MachineSpeed {
    /// From the probe's times before and while the load ran.
    pub fn of(idle: &[Duration], during: &[Duration]) -> MachineSpeed {
        let (mut idle, mut during) = (idle.to_vec(), during.to_vec());
        MachineSpeed {
            idle_us: quantile_us(&mut idle, 0.5),
            during_p50_us: quantile_us(&mut during, 0.5),
            during_p90_us: quantile_us(&mut during, 0.9),
            samples: during.len(),
        }
    }
}

/// Samples before the load starts ([`MachineSpeed::idle_us`]).
pub const IDLE_SAMPLES: usize = 5;

/// [`IDLE_SAMPLES`] probes, 50 ms apart.
pub fn idle() -> Vec<Duration> {
    (0..IDLE_SAMPLES)
        .map(|_| {
            let d = probe();
            std::thread::sleep(Duration::from_millis(50));
            d
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn us(v: &[u64]) -> Vec<Duration> {
        v.iter().map(|&n| Duration::from_micros(n)).collect()
    }

    #[test]
    fn the_work_is_the_same_on_every_call() {
        assert_eq!(work(), work());
    }

    #[test]
    fn a_probe_times_the_work() {
        assert!(probe() > Duration::ZERO);
    }

    #[test]
    fn the_speed_is_the_medians_and_the_90th_percentile_of_the_samples() {
        let s = MachineSpeed::of(
            &us(&[100, 300, 200]),
            &us(&[10, 20, 30, 40, 50, 60, 70, 80, 90, 100]),
        );
        assert_eq!(s.idle_us, Some(200.0));
        assert_eq!(s.during_p50_us, Some(55.0));
        assert_eq!(s.during_p90_us, Some(91.0));
        assert_eq!(s.samples, 10);
    }

    #[test]
    fn no_samples_give_no_speed() {
        assert_eq!(MachineSpeed::of(&[], &[]), MachineSpeed::default());
    }

    #[test]
    fn a_sampler_samples_until_it_is_stopped() {
        let s = Sampler::start(Duration::from_millis(5), |_, _| {});
        std::thread::sleep(Duration::from_millis(60));
        let samples = s.stop();
        assert!(samples.len() >= 3, "{}", samples.len());
    }

    #[test]
    fn the_sampler_hands_each_sample_on() {
        let handed = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let before = jiff::Timestamp::now().as_millisecond();
        let s = {
            let handed = handed.clone();
            Sampler::start(Duration::from_millis(5), move |at, d| {
                handed.lock().unwrap().push((at, d))
            })
        };
        std::thread::sleep(Duration::from_millis(60));
        let samples = s.stop();
        let handed = handed.lock().unwrap();
        assert_eq!(handed.iter().map(|(_, d)| *d).collect::<Vec<_>>(), samples);
        assert!(handed.iter().all(|(at, _)| *at >= before), "{handed:?}");
    }
}
