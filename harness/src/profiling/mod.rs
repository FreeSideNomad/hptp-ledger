//! The harness's side of profiling (profiling spec): the run's database setup ([`db`]), the
//! `pg_stat_activity` and `docker stats` samplers ([`sampler`]), and what a run took, kept on
//! its [`crate::control::Run`] as a [`Profiler`] for the profile report.
//!
//! What runs where ([`Plan`]): on the deployed stack, the database setup and
//! `pg_stat_statements` at every run, `docker stats` at every run, and `auto_explain`,
//! `track_planning` and the wait sampler when `[profiling].enabled`. On the local stack none:
//! its PostgreSQL has neither library and its ledger runs in-process, so `results.json` records
//! every part off.

use std::sync::{Arc, Mutex};

use jiff::civil::Date;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::control::Phase;
use crate::profile::{Profile, Profiling, StackKind, Window};

pub mod db;
pub mod sampler;

/// `auto_explain`'s slow plans.
pub const AUTO_EXPLAIN: &str = "auto_explain";
/// `pg_stat_statements.track_planning`.
pub const TRACK_PLANNING: &str = "track_planning";
/// The top statements of `pg_stat_statements`.
pub const PG_STAT_STATEMENTS: &str = "pg_stat_statements";
/// The `pg_stat_activity` sampler.
pub const DB_WAITS: &str = "db_waits";
/// `docker stats`.
pub const DOCKER_STATS: &str = "docker_stats";
/// Every part this module takes, in `results.json`'s order.
pub const PARTS: [&str; 5] = [
    AUTO_EXPLAIN,
    TRACK_PLANNING,
    PG_STAT_STATEMENTS,
    DB_WAITS,
    DOCKER_STATS,
];

/// `results.json`'s `profile`: the parts taken and those off. A part is taken only once it
/// worked; until then, and on a stack without it, it is off.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Parts {
    pub taken: Vec<String>,
    pub off: Vec<String>,
}

impl Default for Parts {
    fn default() -> Self {
        Parts {
            taken: vec![],
            off: PARTS.iter().map(|p| p.to_string()).collect(),
        }
    }
}

impl Parts {
    /// `part` taken (and no longer off).
    pub fn take(&mut self, part: &str) {
        self.off.retain(|p| p != part);
        if !self.taken.iter().any(|p| p == part) {
            self.taken.push(part.into());
        }
    }

    /// `part` off (and no longer taken).
    pub fn drop_part(&mut self, part: &str) {
        self.taken.retain(|p| p != part);
        if !self.off.iter().any(|p| p == part) {
            self.off.push(part.into());
        }
    }
}

/// What a run on `kind` with `p` does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Plan {
    /// [`db::setup`] at the start and [`db::finish`] at the end (`pg_stat_statements`).
    pub db: bool,
    /// `auto_explain` and `track_planning` on, and the wait sampler running.
    pub extras: bool,
    /// `docker stats`.
    pub docker_stats: bool,
}

impl Plan {
    pub fn of(kind: StackKind, p: &Profiling) -> Plan {
        let deployed = kind == StackKind::Deployed;
        Plan {
            db: deployed,
            extras: deployed && p.enabled,
            docker_stats: deployed,
        }
    }
}

/// Whether the profiled window is open, from the run's phase and day: the whole run with
/// [`Window::Run`]; with [`Window::FullVolume`], the phases `intake`, `barrier` and `fault`
/// of a day that carries commands.
pub fn in_window(
    window: Window,
    profile: &Profile,
    phase: Option<Phase>,
    day: Option<Date>,
) -> bool {
    match window {
        Window::Run => true,
        Window::FullVolume => {
            matches!(phase, Some(Phase::Intake | Phase::Barrier | Phase::Fault))
                && day.is_some_and(|d| profile.has_commands(d))
        }
    }
}

/// A run's profiling data: what was taken, the samplers, the top statements and notes. Kept
/// on the run, so it outlives a run that fails.
#[derive(Default)]
pub struct Profiler {
    pub waits: Arc<sampler::WaitSampler>,
    pub stats: Arc<sampler::StatsSampler>,
    parts: Mutex<Parts>,
    statements: Mutex<Vec<db::Statement>>,
    notes: Mutex<Vec<String>>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

impl Profiler {
    pub fn parts(&self) -> Parts {
        let mut p = lock(&self.parts).clone();
        // a sampler that never sampled took nothing
        if self.waits.totals().samples == 0 {
            p.drop_part(DB_WAITS);
        }
        if self.stats.samples().is_empty() {
            p.drop_part(DOCKER_STATS);
        }
        p
    }

    pub fn take(&self, part: &str) {
        lock(&self.parts).take(part);
    }

    /// `part` did not work: off, with why in the run's notes.
    pub fn fail(&self, part: &str, why: impl std::fmt::Display) {
        lock(&self.parts).drop_part(part);
        self.note(format!("profile: {part} off: {why}"));
    }

    pub fn note(&self, note: impl Into<String>) {
        let note = note.into();
        tracing::warn!("{note}");
        lock(&self.notes).push(note);
    }

    pub fn notes(&self) -> Vec<String> {
        lock(&self.notes).clone()
    }

    pub fn statements(&self) -> Vec<db::Statement> {
        lock(&self.statements).clone()
    }

    pub fn set_statements(&self, s: Vec<db::Statement>) {
        *lock(&self.statements) = s;
    }
}

/// The run's start on a stack where [`Plan::db`] holds: [`db::setup`] over a `harness`
/// connection to `url`. Its parts are marked taken; a failure is noted and leaves them off
/// (the run goes on without them).
pub async fn begin(url: &str, p: &Profiling, profiler: &Profiler) {
    let parts: &[&str] = if p.enabled {
        &[AUTO_EXPLAIN, TRACK_PLANNING, PG_STAT_STATEMENTS]
    } else {
        &[PG_STAT_STATEMENTS]
    };
    let r = match crate::db::connect(url).await {
        Ok(c) => db::setup(&c, p).await,
        Err(e) => Err(format!("the database: {e}")),
    };
    match r {
        Ok(()) => parts.iter().for_each(|part| profiler.take(part)),
        Err(e) => parts.iter().for_each(|part| profiler.fail(part, &e)),
    }
}

/// The run's end where [`Plan::db`] holds: the top statements kept, then the settings reset.
pub async fn end(url: &str, profiler: &Profiler) {
    let c = match crate::db::connect(url).await {
        Ok(c) => c,
        Err(e) => {
            profiler.fail(PG_STAT_STATEMENTS, format!("the database: {e}"));
            profiler.note(format!(
                "profile: the database settings were not reset: {e}; the next run sets them"
            ));
            return;
        }
    };
    let (top, reset) = db::finish(&c).await;
    match top {
        Ok(s) => profiler.set_statements(s),
        Err(e) => profiler.fail(PG_STAT_STATEMENTS, e),
    }
    if let Err(e) = reset {
        profiler.note(format!(
            "profile: the database settings were not reset: {e}; the next run sets them"
        ));
    }
}

/// The samplers of a run, stopped by [`Samplers::stop`].
pub struct Samplers {
    stop: watch::Sender<bool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Samplers {
    /// Starts the samplers `plan` asks for: the waits over `url` at `p.wait_sample_hz` and
    /// `docker stats` from `stats`, each while `open()`.
    pub fn start(
        plan: Plan,
        p: &Profiling,
        url: String,
        stats: Arc<dyn sampler::StatsSource>,
        profiler: &Profiler,
        open: impl Fn() -> bool + Send + Clone + 'static,
    ) -> Samplers {
        let (stop, stopped) = watch::channel(false);
        let mut tasks = vec![];
        if plan.extras {
            tasks.push(tokio::spawn(sampler::run_waits(
                url,
                p.wait_sample_hz,
                profiler.waits.clone(),
                open.clone(),
                stopped.clone(),
            )));
        }
        if plan.docker_stats {
            tasks.push(tokio::spawn(sampler::run_stats(
                stats,
                profiler.stats.clone(),
                sampler::STATS_EVERY,
                open,
                stopped,
            )));
        }
        Samplers { stop, tasks }
    }

    pub async fn stop(self, profiler: &Profiler) {
        let _ = self.stop.send(true);
        for t in self.tasks {
            let _ = t.await;
        }
        profiler.waits.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_local_stack_takes_nothing() {
        let on = Profiling {
            enabled: true,
            ..Profiling::default()
        };
        assert_eq!(
            Plan::of(StackKind::Local, &on),
            Plan {
                db: false,
                extras: false,
                docker_stats: false
            }
        );
        // nothing taken: every part off
        let p = Profiler::default().parts();
        assert!(p.taken.is_empty());
        assert_eq!(p.off, PARTS.map(String::from).to_vec());
    }

    #[test]
    fn the_deployed_stack_sets_the_database_up_whether_or_not_the_extras_are_on() {
        let off = Profiling::default();
        let on = Profiling {
            enabled: true,
            ..off.clone()
        };
        assert_eq!(
            Plan::of(StackKind::Deployed, &off),
            Plan {
                db: true,
                extras: false,
                docker_stats: true
            }
        );
        assert!(Plan::of(StackKind::Deployed, &on).extras);
    }

    #[test]
    fn a_part_is_taken_once_it_worked() {
        let p = Profiler::default();
        p.take(PG_STAT_STATEMENTS);
        p.take(DB_WAITS);
        // the wait sampler took no sample: off after all
        let parts = p.parts();
        assert_eq!(parts.taken, vec![PG_STAT_STATEMENTS.to_string()]);
        assert!(parts.off.contains(&DB_WAITS.to_string()));
        p.waits.record(1, vec![]);
        assert!(p.parts().taken.contains(&DB_WAITS.to_string()));
        p.fail(PG_STAT_STATEMENTS, "no extension");
        assert!(p.parts().off.contains(&PG_STAT_STATEMENTS.to_string()));
        assert_eq!(p.notes().len(), 1);
    }

    fn profile() -> Profile {
        Profile::load(crate::stack::profiles_dir().join("baseline.toml")).unwrap()
    }

    #[test]
    fn the_full_volume_window_is_the_full_volume_days_intake() {
        let p = profile();
        let full: Date = "2027-01-01".parse().unwrap();
        let roll: Date = "2027-01-02".parse().unwrap();
        let w = Window::FullVolume;
        assert!(in_window(w, &p, Some(Phase::Intake), Some(full)));
        assert!(in_window(w, &p, Some(Phase::Barrier), Some(full)));
        // a day that only rolls, the openings, the setup, the drain: closed
        assert!(!in_window(w, &p, Some(Phase::Intake), Some(roll)));
        assert!(!in_window(w, &p, Some(Phase::Opening), Some(full)));
        assert!(!in_window(w, &p, Some(Phase::Setup), None));
        assert!(!in_window(w, &p, Some(Phase::Drain), Some(full)));
        assert!(!in_window(w, &p, None, Some(full)));
        // the whole run
        assert!(in_window(Window::Run, &p, Some(Phase::Drain), Some(roll)));
        assert!(in_window(Window::Run, &p, None, None));
    }
}
