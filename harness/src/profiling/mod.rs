//! The harness's side of profiling (profiling spec): the run's database setup ([`db`]), the
//! `pg_stat_activity` and `docker stats` samplers ([`sampler`]), and what a run took, kept on
//! its [`crate::control::Run`] as a [`Profiler`] for the profile report.
//!
//! What runs where ([`Plan`]): on the deployed stack, the database setup and
//! `pg_stat_statements` at every run, `docker stats` at every run, and `auto_explain`,
//! `track_planning` and the wait sampler when `[profiling].enabled`. On the local stack none:
//! its PostgreSQL has neither library and its ledger runs in-process, so `results.json` records
//! every part off.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use futures::future::BoxFuture;
use jiff::civil::Date;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::control::Phase;
use crate::profile::{Profile, Profiling, StackKind, Window};

pub mod db;
pub mod flame;
pub mod plans;
pub mod prom;
pub mod report;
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
/// [`Window::Run`]; with [`Window::FullVolume`], plan 11's window (`Measure::intake`: a
/// full-volume day's intake to its barrier), so the phases `intake` and `barrier` of a measured
/// day ([`Profile::is_measured_day`]: a day that carries commands, or a staircase's stair day
/// only). A fault step (`fault`) is outside it.
pub fn in_window(
    window: Window,
    profile: &Profile,
    phase: Option<Phase>,
    day: Option<Date>,
) -> bool {
    match window {
        Window::Run => true,
        Window::FullVolume => {
            matches!(phase, Some(Phase::Intake | Phase::Barrier))
                && day.is_some_and(|d| profile.is_measured_day(d))
        }
    }
}

/// Whether the run's profiled window is open now: [`in_window`] on the run's phase and day.
/// The one signal the samplers, the flame graphs and the observer's legs all use.
pub fn window_signal(
    window: Window,
    profile: Arc<Profile>,
    run: Arc<crate::control::Run>,
) -> impl Fn() -> bool + Send + Sync + Clone + 'static {
    move || in_window(window, &profile, run.phase(), run.day())
}

/// A run's profiling data: what was taken, the samplers, the top statements, the flame
/// graphs, the observer's legs, the slow plans, the containers' hostnames and notes. Kept on
/// the run, so it outlives a run that fails; the profile report reads it at the run's end.
#[derive(Default)]
pub struct Profiler {
    pub waits: Arc<sampler::WaitSampler>,
    pub stats: Arc<sampler::StatsSampler>,
    parts: Mutex<Parts>,
    statements: Mutex<Vec<db::Statement>>,
    notes: Mutex<Vec<String>>,
    flames: Mutex<Vec<flame::Flame>>,
    /// The observer's legs, read before the observer is dropped; `None` when not kept.
    legs: Mutex<Option<crate::observe::ObserverLegs>>,
    /// `auto_explain`'s entries of the window, or why they were not read; `None`: not asked.
    plans: Mutex<Option<Result<Vec<plans::Entry>, String>>>,
    /// Hostname to every network address it had (`docker inspect` at the run's start and
    /// after every restart), to join `application_name` with Prometheus's `instance`.
    hosts: Mutex<BTreeMap<String, std::collections::BTreeSet<String>>>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

impl Profiler {
    pub fn parts(&self) -> Parts {
        let mut p = lock(&self.parts).clone();
        // a sampler's part is taken once it sampled, and only then
        if self.waits.totals().samples > 0 {
            p.take(DB_WAITS);
        } else {
            p.drop_part(DB_WAITS);
        }
        if self.stats.samples().is_empty() {
            p.drop_part(DOCKER_STATS);
        } else {
            p.take(DOCKER_STATS);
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

    pub fn add_flame(&self, f: flame::Flame) {
        lock(&self.flames).push(f);
    }

    pub fn flames(&self) -> Vec<flame::Flame> {
        lock(&self.flames).clone()
    }

    pub fn set_legs(&self, legs: Option<crate::observe::ObserverLegs>) {
        *lock(&self.legs) = legs;
    }

    pub fn legs(&self) -> Option<crate::observe::ObserverLegs> {
        lock(&self.legs).clone()
    }

    pub fn set_plans(&self, p: Result<Vec<plans::Entry>, String>) {
        *lock(&self.plans) = Some(p);
    }

    pub fn plans(&self) -> Option<Result<Vec<plans::Entry>, String>> {
        lock(&self.plans).clone()
    }

    /// Adds each hostname's addresses to those it had: none is dropped.
    pub fn add_hosts(&self, hosts: BTreeMap<String, std::collections::BTreeSet<String>>) {
        let mut all = lock(&self.hosts);
        for (h, addrs) in hosts {
            all.entry(h).or_default().extend(addrs);
        }
    }

    pub fn hosts(&self) -> BTreeMap<String, std::collections::BTreeSet<String>> {
        lock(&self.hosts).clone()
    }
}

/// [`RunDb::finish`]'s outcome: the top statements, and the settings' reset.
pub type Finished = (Result<Vec<db::Statement>, String>, Result<(), String>);

/// The run's database setup and end ([`db::setup`], [`db::finish`]): the ledger's database
/// ([`Pg`]), or a fake.
pub trait RunDb: Send + Sync {
    fn setup<'a>(&'a self, p: &'a Profiling) -> BoxFuture<'a, Result<(), String>>;
    /// The top statements, and the settings' reset.
    fn finish(&self) -> BoxFuture<'_, Finished>;
}

/// [`RunDb`] over a `harness` connection to the ledger's database at `url`.
pub struct Pg(pub String);

impl RunDb for Pg {
    fn setup<'a>(&'a self, p: &'a Profiling) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let c = crate::db::connect(&self.0)
                .await
                .map_err(|e| format!("the database: {e}"))?;
            db::setup(&c, p).await
        })
    }

    fn finish(&self) -> BoxFuture<'_, Finished> {
        Box::pin(async move {
            match crate::db::connect(&self.0).await {
                Ok(c) => db::finish(&c).await,
                Err(e) => {
                    let e = format!("the database: {e}");
                    (Err(e.clone()), Err(e))
                }
            }
        })
    }
}

/// The run's start where `plan.db` holds: the settings set as `p` says, or an error that
/// fails the run (its extras would be in an unknown state, perhaps a previous run's). On
/// success its parts are taken.
pub async fn begin(
    plan: Plan,
    p: &Profiling,
    db: &dyn RunDb,
    profiler: &Profiler,
) -> Result<(), String> {
    if !plan.db {
        return Ok(());
    }
    db.setup(p)
        .await
        .map_err(|e| format!("the run's database setup (auto_explain, pg_stat_statements): {e}"))?;
    let parts: &[&str] = if p.enabled {
        &[AUTO_EXPLAIN, TRACK_PLANNING, PG_STAT_STATEMENTS]
    } else {
        &[PG_STAT_STATEMENTS]
    };
    parts.iter().for_each(|part| profiler.take(part));
    Ok(())
}

/// The run's end where `plan.db` holds: the top statements kept, then the settings reset (a
/// failure is noted: the next run's start sets them again).
pub async fn end(plan: Plan, db: &dyn RunDb, profiler: &Profiler) {
    if !plan.db {
        return;
    }
    let (top, reset) = db.finish().await;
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

/// How long [`Samplers::stop`] waits for the samplers before it aborts them.
pub const STOP_LIMIT: std::time::Duration = std::time::Duration::from_secs(20);

/// The samplers of a run, stopped by [`Samplers::stop`].
pub struct Samplers {
    stop: watch::Sender<bool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Samplers {
    /// Starts the samplers `plan` asks for: the waits from `activity` at `p.wait_sample_hz`
    /// and `docker stats` from `stats` every [`sampler::STATS_EVERY`], each while `open()`.
    pub fn start(
        plan: Plan,
        p: &Profiling,
        activity: Arc<dyn sampler::ActivitySource>,
        stats: Arc<dyn sampler::StatsSource>,
        profiler: &Profiler,
        open: impl Fn() -> bool + Send + Clone + 'static,
    ) -> Samplers {
        let (stop, stopped) = watch::channel(false);
        let mut tasks = vec![];
        if plan.extras {
            tasks.push(tokio::spawn(sampler::run_waits(
                activity,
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

    /// Stop the samplers: each ends at once on the signal (a hung sample is given up), and a
    /// task still running after [`STOP_LIMIT`] is aborted, so the run's end (`end`, the
    /// report) always follows (final review B, I2).
    pub async fn stop(self, profiler: &Profiler) {
        let _ = self.stop.send(true);
        let aborts: Vec<_> = self.tasks.iter().map(|t| t.abort_handle()).collect();
        if tokio::time::timeout(STOP_LIMIT, futures::future::join_all(self.tasks))
            .await
            .is_err()
        {
            aborts.iter().for_each(|a| a.abort());
            profiler.note(format!(
                "profile: a sampler did not stop within {} s and was aborted",
                STOP_LIMIT.as_secs()
            ));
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
        assert_eq!(p.parts().taken, vec![PG_STAT_STATEMENTS.to_string()]);
        p.fail(PG_STAT_STATEMENTS, "no extension");
        assert!(p.parts().off.contains(&PG_STAT_STATEMENTS.to_string()));
        assert_eq!(p.notes().len(), 1);
    }

    struct Rows;

    impl sampler::ActivitySource for Rows {
        fn sample(&self) -> BoxFuture<'_, Result<Vec<sampler::WaitKey>, String>> {
            Box::pin(async {
                Ok(vec![sampler::WaitKey {
                    name: "worker-h-1".into(),
                    state: Some("active".into()),
                    wait_event_type: None,
                    wait_event: None,
                }])
            })
        }
    }

    struct Stats;

    impl sampler::StatsSource for Stats {
        fn stats(&self) -> BoxFuture<'_, Result<Vec<sampler::ContainerStat>, String>> {
            Box::pin(async {
                Ok(vec![sampler::ContainerStat {
                    name: "hptp-prof-api-1".into(),
                    cpu_percent: 12.0,
                    mem_bytes: 1,
                }])
            })
        }
    }

    /// The samplers' parts are taken by sampling, through `Samplers` as a deployed run starts
    /// them (fake rows, fake `docker stats`); no part is taken by hand.
    #[tokio::test]
    async fn the_samplers_parts_are_taken_once_they_sampled() {
        let on = Profiling {
            enabled: true,
            wait_sample_hz: 100,
            ..Profiling::default()
        };
        let plan = Plan::of(StackKind::Deployed, &on);
        let profiler = Profiler::default();
        let s = Samplers::start(
            plan,
            &on,
            Arc::new(Rows),
            Arc::new(Stats),
            &profiler,
            || true,
        );
        // the first tick of each is at once; the waits sample again at 100 Hz
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        s.stop(&profiler).await;
        let parts = profiler.parts();
        assert!(parts.taken.contains(&DB_WAITS.to_string()), "{parts:?}");
        assert!(parts.taken.contains(&DOCKER_STATS.to_string()), "{parts:?}");
        assert!(!parts.off.contains(&DB_WAITS.to_string()), "{parts:?}");
        assert_eq!(profiler.stats.summary()[0].name, "hptp-prof-api-1");
        assert!(profiler.waits.totals().samples >= 1);

        // a window never open: nothing sampled, both off
        let profiler = Profiler::default();
        let s = Samplers::start(
            plan,
            &on,
            Arc::new(Rows),
            Arc::new(Stats),
            &profiler,
            || false,
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        s.stop(&profiler).await;
        let parts = profiler.parts();
        assert!(parts.taken.is_empty(), "{parts:?}");
        assert!(parts.off.contains(&DB_WAITS.to_string()));
        assert!(parts.off.contains(&DOCKER_STATS.to_string()));
        assert_eq!(profiler.waits.last_30s(crate::measure::now_ms()), vec![]);
    }

    struct FailingDb;

    impl RunDb for FailingDb {
        fn setup<'a>(&'a self, _: &'a Profiling) -> BoxFuture<'a, Result<(), String>> {
            Box::pin(async { Err("ALTER SYSTEM: permission denied".into()) })
        }

        fn finish(&self) -> BoxFuture<'_, Finished> {
            Box::pin(async { (Ok(vec![]), Ok(())) })
        }
    }

    /// A failed setup fails the run's start, with why: the extras' state is unknown.
    #[tokio::test]
    async fn a_failed_database_setup_fails_the_run() {
        for enabled in [false, true] {
            let p = Profiling {
                enabled,
                ..Profiling::default()
            };
            let profiler = Profiler::default();
            let plan = Plan::of(StackKind::Deployed, &p);
            let err = begin(plan, &p, &FailingDb, &profiler).await.unwrap_err();
            assert!(
                err.contains("database setup") && err.contains("permission denied"),
                "{err}"
            );
            assert!(profiler.parts().taken.is_empty());
        }
        // the local stack sets nothing up: never called
        let p = Profiling::default();
        begin(
            Plan::of(StackKind::Local, &p),
            &p,
            &FailingDb,
            &Profiler::default(),
        )
        .await
        .unwrap();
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
        // a fault step is outside plan 11's window
        assert!(!in_window(w, &p, Some(Phase::Fault), Some(full)));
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

    /// Plan 13: under a staircase the full-volume window is the stair day's intake only, not
    /// the history day's.
    #[test]
    fn a_staircases_full_volume_window_is_its_stair_day() {
        let p = Profile::load(crate::stack::profiles_dir().join("staircase.toml")).unwrap();
        let history: Date = "2027-01-01".parse().unwrap();
        let stair: Date = "2027-01-02".parse().unwrap();
        let w = Window::FullVolume;
        assert!(p.has_commands(history));
        assert!(in_window(w, &p, Some(Phase::Intake), Some(stair)));
        assert!(!in_window(w, &p, Some(Phase::Intake), Some(history)));
        assert!(!in_window(w, &p, Some(Phase::Barrier), Some(history)));
    }

    /// Final review B, I2: sources that never answer.
    struct Hangs;

    impl sampler::ActivitySource for Hangs {
        fn sample(&self) -> BoxFuture<'_, Result<Vec<sampler::WaitKey>, String>> {
            Box::pin(std::future::pending())
        }
    }

    impl sampler::StatsSource for Hangs {
        fn stats(&self) -> BoxFuture<'_, Result<Vec<sampler::ContainerStat>, String>> {
            Box::pin(std::future::pending())
        }
    }

    /// Hung samplers never hold up the run's end (`profiling::end` and `finish` come after
    /// `Samplers::stop`): they stop at once, and a task that would not stop is aborted after
    /// [`STOP_LIMIT`].
    #[tokio::test(start_paused = true)]
    async fn hung_samplers_do_not_hold_up_the_runs_end() {
        let on = Profiling {
            enabled: true,
            ..Profiling::default()
        };
        let profiler = Profiler::default();
        let s = Samplers::start(
            Plan::of(StackKind::Deployed, &on),
            &on,
            Arc::new(Hangs),
            Arc::new(Hangs),
            &profiler,
            || true,
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        tokio::time::timeout(std::time::Duration::from_secs(1), s.stop(&profiler))
            .await
            .expect("the samplers stopped");

        // a task that ignores the stop: aborted once the limit passes
        let (stop, _) = watch::channel(false);
        let task = tokio::spawn(std::future::pending::<()>());
        let handle = task.abort_handle();
        let s = Samplers {
            stop,
            tasks: vec![task],
        };
        tokio::time::timeout(
            STOP_LIMIT + std::time::Duration::from_secs(1),
            s.stop(&profiler),
        )
        .await
        .expect("stop returned");
        tokio::task::yield_now().await;
        assert!(handle.is_finished());
        assert!(
            profiler.notes().iter().any(|n| n.contains("aborted")),
            "{:?}",
            profiler.notes()
        );
    }

    /// Final review B, I3: one window signal for the samplers, the flame graphs and the
    /// observer's legs: the run's phase and day against `in_window`.
    #[test]
    fn the_window_signal_follows_the_runs_phase_and_day() {
        let p = Arc::new(profile());
        let run = Arc::new(crate::control::Run::new());
        let open = window_signal(Window::FullVolume, p.clone(), run.clone());
        assert!(!open());
        let full: Date = "2027-01-01".parse().unwrap();
        run.set_day(full);
        run.set_phase(Phase::Opening);
        assert!(!open());
        run.set_phase(Phase::Intake);
        assert!(open());
        run.set_phase(Phase::Barrier);
        assert!(open());
        run.set_phase(Phase::Drain);
        assert!(!open());
        assert!(window_signal(Window::Run, p, run)());
    }
}
