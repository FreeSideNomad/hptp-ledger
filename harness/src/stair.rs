//! The staircase load shape (plan 13 spec, "The staircase load shape"): its plan and limits, the
//! stair day's slot times, which part of the stair an instant falls in, the round-robin slot
//! order, the per-step figures' types, the trimmed buckets and the knee. Pure: the driver and
//! [`crate::measure::Measure`] feed it.

use std::collections::BTreeMap;

use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};

/// `history_c`'s default: the closed loop's concurrency outside the stair.
pub const DEFAULT_HISTORY_C: u32 = 256;
/// The most commands one day may carry: the driver holds a day's commands, and their answers, in
/// memory until the day's checks (about 300 B each).
pub const MAX_DAY_COMMANDS: u64 = 3_000_000;
/// The stair's in-flight requests at most: under the host's ephemeral ports to one address.
pub const STAIR_MAX_IN_FLIGHT: usize = 8192;
/// The fewest commands a step may carry (fewer, and its p99 is its max).
pub const MIN_STEP_COMMANDS: f64 = 200.0;
/// A send more than this after its slot is late.
pub const LATE_MS: i64 = 50;
/// A step with more than this share of late sends is order-bound.
pub const ORDER_BOUND_SHARE: f64 = 0.01;
/// A step fails on throughput below this share of its offered rate.
pub const THROUGHPUT_SHARE: f64 = 0.95;
/// A step fails on latency when its p99 is above this many times step 0's.
pub const LATENCY_FACTOR: f64 = 3.0;

fn default_history_c() -> u32 {
    DEFAULT_HISTORY_C
}

/// A staircase of offered TPS: step `i` offers `start + i × step` for `step_secs`, after
/// `warmup_secs` at `start`.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StairPlan {
    pub start: f64,
    pub step: f64,
    pub steps: u32,
    pub step_secs: u32,
    #[serde(default)]
    pub warmup_secs: u32,
    #[serde(default = "default_history_c")]
    pub history_c: u32,
}

/// Where an instant falls in a stair.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
    Before,
    Warmup,
    Step(u32),
    /// After the last step: the slots go on at the last rate.
    Tail,
}

impl StairPlan {
    /// Step `i`'s offered rate.
    pub fn rate(&self, i: u32) -> f64 {
        self.start + i as f64 * self.step
    }

    pub fn warmup_draws(&self) -> u64 {
        (self.warmup_secs as f64 * self.start).round() as u64
    }

    pub fn step_draws(&self, i: u32) -> u64 {
        (self.rate(i) * self.step_secs as f64).round() as u64
    }

    /// The stair's draws: the warm-up's and every step's.
    pub fn total(&self) -> u64 {
        self.warmup_draws() + (0..self.steps).map(|i| self.step_draws(i)).sum::<u64>()
    }

    /// The warm-up and the steps, in milliseconds.
    pub fn duration_ms(&self) -> u64 {
        (self.warmup_secs as u64 + self.steps as u64 * self.step_secs as u64) * 1000
    }

    /// Each field within its range, every step at least [`MIN_STEP_COMMANDS`], the total at most
    /// [`MAX_DAY_COMMANDS`]; or why not.
    pub fn validate(&self) -> Result<(), String> {
        let ok = |c: bool, why: String| if c { Ok(()) } else { Err(why) };
        ok(
            self.start.is_finite() && self.start > 0.0,
            format!("staircase start {} must be above 0", self.start),
        )?;
        ok(
            self.step.is_finite() && self.step > 0.0,
            format!("staircase step {} must be above 0", self.step),
        )?;
        ok(
            (1..=50).contains(&self.steps),
            format!("staircase steps {} is out of range 1–50", self.steps),
        )?;
        ok(
            (20..=600).contains(&self.step_secs),
            format!(
                "staircase step_secs {} is out of range 20–600",
                self.step_secs
            ),
        )?;
        ok(
            self.warmup_secs <= 600,
            format!(
                "staircase warmup_secs {} is out of range 0–600",
                self.warmup_secs
            ),
        )?;
        ok(
            self.history_c >= 1,
            "staircase history_c must be 1 at least".into(),
        )?;
        let first = self.start * self.step_secs as f64;
        ok(
            first >= MIN_STEP_COMMANDS,
            format!(
                "staircase: step 0 carries {first:.0} commands, fewer than {MIN_STEP_COMMANDS:.0} \
                 (raise start or step_secs)"
            ),
        )?;
        let total = self.total();
        ok(
            total <= MAX_DAY_COMMANDS,
            format!("staircase: {total} commands, more than {MAX_DAY_COMMANDS} in a day"),
        )
    }

    /// Slot `seq`'s offset from the stair's start, in µs: the warm-up's slots `1 / start` apart,
    /// step `i`'s `1 / rate(i)`, and after the last step at the last rate.
    pub fn slot_offset_us(&self, seq: u64) -> u64 {
        let w = self.warmup_draws();
        if seq < w {
            return (seq as f64 * 1e6 / self.start) as u64;
        }
        let mut base_us = self.warmup_secs as u64 * 1_000_000;
        let mut n = seq - w;
        for i in 0..self.steps {
            let d = self.step_draws(i);
            if n < d {
                return base_us + (n as f64 * 1e6 / self.rate(i)) as u64;
            }
            n -= d;
            base_us += self.step_secs as u64 * 1_000_000;
        }
        base_us + (n as f64 * 1e6 / self.rate(self.steps.max(1) - 1)) as u64
    }

    /// The part of the stair `offset_ms` after its start falls in.
    pub fn part_at(&self, offset_ms: i64) -> Part {
        if offset_ms < 0 {
            return Part::Before;
        }
        let warm = self.warmup_secs as i64 * 1000;
        if offset_ms < warm {
            return Part::Warmup;
        }
        let i = (offset_ms - warm) / (self.step_secs as i64 * 1000);
        if i < self.steps as i64 {
            Part::Step(i as u32)
        } else {
            Part::Tail
        }
    }

    /// Step `i`'s window `[from, to)`, in ms after the stair's start.
    pub fn step_window_ms(&self, i: u32) -> (i64, i64) {
        let from = (self.warmup_secs as i64 + i as i64 * self.step_secs as i64) * 1000;
        (from, from + self.step_secs as i64 * 1000)
    }
}

/// The slots' order: `counts[k]` commands for account `k`; per account, the slot number of each
/// of its commands, command `j` of every account before any command `j + 1`.
pub fn round_robin(counts: &[usize]) -> Vec<Vec<u64>> {
    let mut out: Vec<Vec<u64>> = counts.iter().map(|c| Vec::with_capacity(*c)).collect();
    let max = counts.iter().copied().max().unwrap_or(0);
    let mut seq = 0u64;
    for j in 0..max {
        for (k, c) in counts.iter().enumerate() {
            if j < *c {
                out[k].push(seq);
                seq += 1;
            }
        }
    }
    out
}

/// `{p50, p90, p99, max, count}` in milliseconds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct StepLatency {
    pub p50: f64,
    pub p90: f64,
    pub p99: f64,
    pub max: f64,
    pub count: u64,
}

impl StepLatency {
    /// From a histogram in microseconds.
    pub fn of(h: &Histogram<u64>) -> StepLatency {
        if h.is_empty() {
            return StepLatency::default();
        }
        let ms = |us: u64| us as f64 / 1000.0;
        StepLatency {
            p50: ms(h.value_at_quantile(0.50)),
            p90: ms(h.value_at_quantile(0.90)),
            p99: ms(h.value_at_quantile(0.99)),
            max: ms(h.max()),
            count: h.len(),
        }
    }
}

/// One step's figures (spec, "What is measured per step").
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StepFigures {
    pub index: u32,
    pub offered_per_s: f64,
    pub from_ms: i64,
    pub to_ms: i64,
    pub decided_per_s_median: Option<f64>,
    pub published_per_s_median: Option<f64>,
    pub latency_ms: StepLatency,
    pub rejected: u64,
    pub errors: u64,
    /// The window ended before the commands phase did (or before now, live).
    pub complete: bool,
    /// The window's sends late because their account's previous command was still unanswered.
    pub order_late_share: Option<f64>,
    /// The window's sends late for any other reason: the client fell behind.
    pub driver_late_share: Option<f64>,
    pub order_bound: bool,
    /// `driver_late_share` above [`ORDER_BOUND_SHARE`]: the step does not measure the system.
    pub driver_lag: bool,
    pub cpu_probe_p50_us: Option<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KneeReason {
    Throughput,
    Latency,
    Order,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Knee {
    pub step: u32,
    pub reason: KneeReason,
    /// The knee step's client fell behind too: the system and the driver share the host's CPU,
    /// and the host saturated (the true knee on this host, labelled as such).
    #[serde(default)]
    pub host_cpu: bool,
}

/// How one step is judged (plan 13, the knee after the live check).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Judged {
    /// It tracks: throughput, latency and the driver all held.
    Clean,
    /// It fails on throughput, latency or order; `host_cpu`: its driver lagged too (only on
    /// throughput or latency: an order-bound step with driver lag is [`Judged::Driver`]).
    Fails(KneeReason, bool),
    /// Only its driver lagged: the client failed, not the system. Not assessed.
    Driver,
    /// Its window had not ended (cut short, or under way). Not assessed.
    Incomplete,
}

/// Step `s`, against the base step's p99 `base_p99`.
pub fn judge(s: &StepFigures, base_p99: f64) -> Judged {
    if !s.complete {
        return Judged::Incomplete;
    }
    match fails(s, base_p99) {
        Some(r @ (KneeReason::Throughput | KneeReason::Latency)) => Judged::Fails(r, s.driver_lag),
        _ if s.driver_lag => Judged::Driver,
        Some(r) => Judged::Fails(r, false),
        None => Judged::Clean,
    }
}

/// Every step judged; the base is the first step that is complete and not driver-lag alone.
pub fn judged(steps: &[StepFigures]) -> Vec<Judged> {
    let base = steps
        .iter()
        .filter(|s| s.complete)
        .find(|s| !s.driver_lag || fails(s, f64::INFINITY).is_some())
        .map(|s| s.latency_ms.p99);
    steps
        .iter()
        .map(|s| match base {
            Some(b) => judge(s, b),
            None if !s.complete => Judged::Incomplete,
            None => Judged::Driver,
        })
        .collect()
}

/// Why step `s` fails, against step 0's p99 `base_p99`, in the spec's order; `None` if it holds.
fn fails(s: &StepFigures, base_p99: f64) -> Option<KneeReason> {
    if s.decided_per_s_median
        .is_some_and(|d| d < THROUGHPUT_SHARE * s.offered_per_s)
    {
        return Some(KneeReason::Throughput);
    }
    if s.latency_ms.count > 0 && s.latency_ms.p99 > LATENCY_FACTOR * base_p99 {
        return Some(KneeReason::Latency);
    }
    if s.order_bound {
        return Some(KneeReason::Order);
    }
    None
}

/// A send's lateness: on time, held back by its account's previous command (answered after this
/// command's slot), or late for any other reason (the client).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Late {
    No,
    Order,
    Driver,
}

/// The lateness of a first attempt sent at `at_ms` for a slot due at `due_ms`, the account's
/// previous command answered at `prev_answered_ms`.
pub fn late_cause(due_ms: i64, at_ms: i64, prev_answered_ms: Option<i64>) -> Late {
    if at_ms - due_ms <= LATE_MS {
        Late::No
    } else if prev_answered_ms.is_some_and(|p| p > due_ms) {
        Late::Order
    } else {
        Late::Driver
    }
}

/// The steps the knee is judged on: every complete step but those whose driver alone lagged.
pub fn assessed(steps: &[StepFigures]) -> u32 {
    judged(steps)
        .iter()
        .filter(|j| matches!(j, Judged::Clean | Judged::Fails(..)))
        .count() as u32
}

/// The knee (spec, "The knee"): the first failing step confirmed by the next step failing too, or
/// failing as the plan's last step; steps whose driver alone lagged are not judged. With it, the
/// highest rate that tracked cleanly below it (or over all the steps, with no knee): a lower
/// bound on what the system sustains, `None` with no clean step.
pub fn knee(plan: &StairPlan, steps: &[StepFigures]) -> (Option<Knee>, Option<f64>) {
    let j = judged(steps);
    let mut knee = None;
    for (k, judged) in j.iter().enumerate() {
        let Judged::Fails(reason, host_cpu) = *judged else {
            continue;
        };
        let last = k + 1 == plan.steps as usize;
        if last || matches!(j.get(k + 1), Some(Judged::Fails(..))) {
            knee = Some(Knee {
                step: k as u32,
                reason,
                host_cpu,
            });
            break;
        }
    }
    let below = knee.map_or(steps.len(), |n| n.step as usize);
    let max = (0..below)
        .rev()
        .find(|&k| j[k] == Judged::Clean)
        .map(|k| steps[k].offered_per_s);
    (knee, max)
}

/// The leading seconds of a step left out of its medians: the move from the step before.
pub fn lead_trim_secs(step_secs: u32) -> i64 {
    (step_secs as i64 + 9).div_euclid(10).max(3)
}

/// The 1-second buckets of `series` (Unix second → count) whose second lies wholly in
/// `[from_ms, to_ms)`, without the first [`lead_trim_secs`] and the last one; 0 where none.
pub fn trimmed_buckets(
    series: &BTreeMap<i64, u64>,
    from_ms: i64,
    to_ms: i64,
    step_secs: u32,
) -> Vec<f64> {
    let first = (from_ms + 999).div_euclid(1000) + lead_trim_secs(step_secs);
    let last = to_ms.div_euclid(1000) - 2; // the last whole second, then without it
    if last < first {
        return vec![];
    }
    (first..=last)
        .map(|t| series.get(&t).copied().unwrap_or(0) as f64)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_plan() -> StairPlan {
        StairPlan {
            start: 500.0,
            step: 500.0,
            steps: 8,
            step_secs: 30,
            warmup_secs: 10,
            history_c: DEFAULT_HISTORY_C,
        }
    }

    fn small() -> StairPlan {
        StairPlan {
            start: 100.0,
            step: 100.0,
            steps: 2,
            step_secs: 20,
            warmup_secs: 1,
            history_c: 4,
        }
    }

    #[test]
    fn the_default_plan_has_545000_draws_and_250_s() {
        let p = default_plan();
        assert_eq!(p.total(), 545_000);
        assert_eq!(p.duration_ms(), 250_000);
        assert_eq!(p.rate(7), 4000.0);
        assert!(p.validate().is_ok());
    }

    #[test]
    fn validation_refuses_each_rule() {
        let p = default_plan();
        let bad = [
            StairPlan { steps: 0, ..p },
            StairPlan { steps: 51, ..p },
            StairPlan { step_secs: 19, ..p },
            StairPlan {
                step_secs: 601,
                ..p
            },
            StairPlan {
                warmup_secs: 601,
                ..p
            },
            StairPlan { start: 0.0, ..p },
            StairPlan { step: 0.0, ..p },
            StairPlan { history_c: 0, ..p },
            // 5 TPS for 20 s: 100 commands in step 0
            StairPlan {
                start: 5.0,
                step_secs: 20,
                ..p
            },
            // 50 steps of 600 s from 1,000 TPS: far more than 20M
            StairPlan {
                start: 1000.0,
                step: 1000.0,
                steps: 50,
                step_secs: 600,
                ..p
            },
        ];
        for b in bad {
            assert!(b.validate().is_err(), "{b:?} passed");
        }
    }

    #[test]
    fn slots_follow_the_rates() {
        let p = small();
        assert_eq!(p.slot_offset_us(0), 0);
        assert_eq!(p.slot_offset_us(99), 990_000);
        assert_eq!(p.slot_offset_us(100), 1_000_000); // step 0's first
        assert_eq!(p.slot_offset_us(101), 1_010_000);
        assert_eq!(p.slot_offset_us(2100), 21_000_000); // step 1's first
        assert_eq!(p.slot_offset_us(2101), 21_005_000);
        assert_eq!(p.slot_offset_us(6100), 41_000_000); // the tail's first
        assert_eq!(p.slot_offset_us(6101), 41_005_000); // at the last rate
    }

    #[test]
    fn part_at_maps_offsets() {
        let p = small();
        assert_eq!(p.part_at(-1), Part::Before);
        assert_eq!(p.part_at(0), Part::Warmup);
        assert_eq!(p.part_at(999), Part::Warmup);
        assert_eq!(p.part_at(1000), Part::Step(0));
        assert_eq!(p.part_at(20_999), Part::Step(0));
        assert_eq!(p.part_at(21_000), Part::Step(1));
        assert_eq!(p.part_at(41_000), Part::Tail);
        assert_eq!(p.step_window_ms(1), (21_000, 41_000));
    }

    #[test]
    fn round_robin_interleaves() {
        assert_eq!(
            round_robin(&[2, 3, 1]),
            vec![vec![0, 3], vec![1, 4, 5], vec![2]]
        );
        assert_eq!(round_robin(&[]), Vec::<Vec<u64>>::new());
    }

    #[test]
    fn trimmed_buckets_drop_the_start_and_the_last_second() {
        let series: BTreeMap<i64, u64> = (100..130).map(|t| (t, t as u64)).collect();
        let b = trimmed_buckets(&series, 100_000, 130_000, 30);
        assert_eq!(b.len(), 26);
        assert_eq!(b[0], 103.0);
        assert_eq!(*b.last().unwrap(), 128.0);
        // a second with none is 0; a window not on a whole second starts at the next one
        let b = trimmed_buckets(&BTreeMap::new(), 100_500, 130_000, 30);
        assert_eq!(b.len(), 25);
        assert!(b.iter().all(|v| *v == 0.0));
        assert_eq!(lead_trim_secs(60), 6);
    }

    fn step(i: u32, offered: f64, decided: f64, p99: f64, order: bool) -> StepFigures {
        StepFigures {
            index: i,
            offered_per_s: offered,
            from_ms: 0,
            to_ms: 0,
            decided_per_s_median: Some(decided),
            published_per_s_median: None,
            latency_ms: StepLatency {
                p99,
                count: 100,
                ..StepLatency::default()
            },
            rejected: 0,
            errors: 0,
            complete: true,
            order_late_share: Some(0.0),
            driver_late_share: Some(0.0),
            order_bound: order,
            driver_lag: false,
            cpu_probe_p50_us: None,
        }
    }

    fn stair(n: u32) -> StairPlan {
        StairPlan {
            start: 100.0,
            step: 100.0,
            steps: n,
            step_secs: 20,
            warmup_secs: 0,
            history_c: 4,
        }
    }

    #[test]
    fn the_knee_needs_two_failing_steps() {
        let p = stair(5);
        let ok = |i: u32| step(i, p.rate(i), p.rate(i), 10.0, false);
        // a single spike at step 2, then recovery: no knee
        let s = vec![
            ok(0),
            ok(1),
            step(2, 300.0, 300.0, 50.0, false),
            ok(3),
            ok(4),
        ];
        assert_eq!(knee(&p, &s), (None, Some(500.0)));
        // steps 3 and 4 fail on throughput
        let s = vec![
            ok(0),
            ok(1),
            ok(2),
            step(3, 400.0, 300.0, 10.0, false),
            step(4, 500.0, 300.0, 10.0, false),
        ];
        assert_eq!(
            knee(&p, &s),
            (
                Some(Knee {
                    step: 3,
                    reason: KneeReason::Throughput,
                    host_cpu: false
                }),
                Some(300.0)
            )
        );
        // steps 0 and 1 fail: knee 0, nothing sustained
        let s = vec![
            step(0, 100.0, 50.0, 10.0, false),
            step(1, 200.0, 50.0, 10.0, false),
        ];
        assert_eq!(
            knee(&p, &s).0,
            Some(Knee {
                step: 0,
                reason: KneeReason::Throughput,
                host_cpu: false
            })
        );
        assert_eq!(knee(&p, &s).1, None);
        // the last step alone fails
        let s = vec![
            ok(0),
            ok(1),
            ok(2),
            ok(3),
            step(4, 500.0, 500.0, 40.0, false),
        ];
        assert_eq!(
            knee(&p, &s),
            (
                Some(Knee {
                    step: 4,
                    reason: KneeReason::Latency,
                    host_cpu: false
                }),
                Some(400.0)
            )
        );
        // live: steps so far fine, or a failing step not yet confirmed: no knee, and what
        // tracked so far as the lower bound
        assert_eq!(knee(&p, &[ok(0), ok(1)]), (None, Some(200.0)));
        assert_eq!(
            knee(&p, &[ok(0), step(1, 200.0, 100.0, 10.0, false)]),
            (None, Some(100.0))
        );
        assert_eq!(knee(&p, &[]), (None, None));
    }

    fn lagging(mut s: StepFigures) -> StepFigures {
        s.driver_lag = true;
        s.driver_late_share = Some(0.05);
        s
    }

    #[test]
    fn each_step_is_judged_clean_failing_host_cpu_driver_or_incomplete() {
        let base = 10.0;
        assert_eq!(
            judge(&step(1, 200.0, 200.0, 10.0, false), base),
            Judged::Clean
        );
        assert_eq!(
            judge(&step(1, 200.0, 100.0, 10.0, false), base),
            Judged::Fails(KneeReason::Throughput, false)
        );
        assert_eq!(
            judge(&step(1, 200.0, 200.0, 100.0, false), base),
            Judged::Fails(KneeReason::Latency, false)
        );
        assert_eq!(
            judge(&step(1, 200.0, 200.0, 10.0, true), base),
            Judged::Fails(KneeReason::Order, false)
        );
        // the system fails and the driver lags at the same step: the host's CPU saturated
        assert_eq!(
            judge(&lagging(step(1, 200.0, 100.0, 10.0, false)), base),
            Judged::Fails(KneeReason::Throughput, true)
        );
        assert_eq!(
            judge(&lagging(step(1, 200.0, 200.0, 100.0, false)), base),
            Judged::Fails(KneeReason::Latency, true)
        );
        // the driver lags while throughput and latency hold (order-bound or not): the client
        // failed, not the system
        assert_eq!(
            judge(&lagging(step(1, 200.0, 200.0, 10.0, false)), base),
            Judged::Driver
        );
        assert_eq!(
            judge(&lagging(step(1, 200.0, 200.0, 10.0, true)), base),
            Judged::Driver
        );
        let mut cut = step(1, 200.0, 0.0, 10.0, false);
        cut.complete = false;
        assert_eq!(judge(&cut, base), Judged::Incomplete);
    }

    #[test]
    fn a_knee_where_the_driver_lags_too_is_the_hosts_cpu() {
        let p = stair(4);
        let ok = |i: u32| step(i, p.rate(i), p.rate(i), 10.0, false);
        // the live check's shape: steps 2 and 3 fall behind, both with driver lag
        let s = vec![
            ok(0),
            ok(1),
            lagging(step(2, 300.0, 200.0, 10.0, false)),
            lagging(step(3, 400.0, 200.0, 10.0, false)),
        ];
        assert_eq!(assessed(&s), 4);
        assert_eq!(
            knee(&p, &s),
            (
                Some(Knee {
                    step: 2,
                    reason: KneeReason::Throughput,
                    host_cpu: true
                }),
                Some(200.0)
            )
        );
        // a knee without driver lag is the system's alone
        let s = vec![
            ok(0),
            ok(1),
            step(2, 300.0, 200.0, 10.0, false),
            lagging(step(3, 400.0, 200.0, 10.0, false)),
        ];
        let k = knee(&p, &s).0.unwrap();
        assert_eq!((k.step, k.host_cpu), (2, false));
        // the plan's last step alone fails, with driver lag
        let s = vec![
            ok(0),
            ok(1),
            ok(2),
            lagging(step(3, 400.0, 300.0, 10.0, false)),
        ];
        assert_eq!(
            knee(&p, &s),
            (
                Some(Knee {
                    step: 3,
                    reason: KneeReason::Throughput,
                    host_cpu: true
                }),
                Some(300.0)
            )
        );
    }

    #[test]
    fn driver_lag_alone_is_not_assessed_and_confirms_nothing() {
        let p = stair(5);
        let ok = |i: u32| step(i, p.rate(i), p.rate(i), 10.0, false);
        // step 2: only the driver lagged; steps 3 and 4 track: no knee, the lower bound 500
        let s = vec![ok(0), ok(1), lagging(ok(2)), ok(3), ok(4)];
        assert_eq!(assessed(&s), 4);
        assert_eq!(knee(&p, &s), (None, Some(500.0)));
        // a failing step followed by driver lag alone: not confirmed
        let s = vec![
            ok(0),
            ok(1),
            step(2, 300.0, 200.0, 10.0, false),
            lagging(ok(3)),
            ok(4),
        ];
        assert_eq!(knee(&p, &s), (None, Some(500.0)));
        // step 0's driver lagged: the base is step 1's p99
        let s = vec![lagging(ok(0)), ok(1), step(2, 300.0, 300.0, 15.0, false)];
        assert_eq!(judged(&s)[2], Judged::Clean);
    }

    #[test]
    fn a_stopped_stair_judges_only_its_complete_steps() {
        let p = stair(4);
        let ok = |i: u32| step(i, p.rate(i), p.rate(i), 10.0, false);
        let mut cut = step(2, 300.0, 0.0, 10.0, false);
        cut.complete = false;
        let mut never = step(3, 400.0, 0.0, 10.0, false);
        never.complete = false;
        let s = vec![ok(0), ok(1), cut, never];
        assert_eq!(assessed(&s), 2);
        // no knee from the empty steps; what tracked is the lower bound
        assert_eq!(knee(&p, &s), (None, Some(200.0)));
        // a failing step whose next step was cut short: not confirmed
        let mut cut3 = step(3, 400.0, 0.0, 10.0, false);
        cut3.complete = false;
        let s = vec![ok(0), ok(1), step(2, 300.0, 100.0, 10.0, false), cut3];
        assert_eq!(knee(&p, &s), (None, Some(200.0)));
    }

    #[test]
    fn late_causes() {
        assert_eq!(late_cause(1000, 1050, None), Late::No);
        assert_eq!(late_cause(1000, 1051, Some(1020)), Late::Order);
        assert_eq!(late_cause(1000, 1051, Some(990)), Late::Driver);
        assert_eq!(late_cause(1000, 1051, None), Late::Driver);
    }

    #[test]
    fn reason_order_is_throughput_latency_order() {
        let p = stair(2);
        let base = step(0, 100.0, 100.0, 10.0, false);
        let all = step(1, 200.0, 10.0, 100.0, true);
        assert_eq!(
            knee(&p, &[base.clone(), all]).0.unwrap().reason,
            KneeReason::Throughput
        );
        let lat = step(1, 200.0, 200.0, 100.0, true);
        assert_eq!(
            knee(&p, &[base.clone(), lat]).0.unwrap().reason,
            KneeReason::Latency
        );
        let ord = step(1, 200.0, 200.0, 10.0, true);
        assert_eq!(knee(&p, &[base, ord]).0.unwrap().reason, KneeReason::Order);
    }

    #[test]
    fn step_latency_reads_the_histogram_in_ms() {
        let mut h = Histogram::<u64>::new_with_bounds(1, 3_600_000_000, 3).unwrap();
        for us in 1..=1000u64 {
            h.record(us * 1000).unwrap();
        }
        let l = StepLatency::of(&h);
        assert_eq!(l.count, 1000);
        assert!((l.p90 - 900.0).abs() < 1.0, "{l:?}");
        assert!((l.max - 1000.0).abs() < 1.0);
        assert_eq!(
            StepLatency::of(&Histogram::<u64>::new(3).unwrap()),
            StepLatency::default()
        );
    }
}
