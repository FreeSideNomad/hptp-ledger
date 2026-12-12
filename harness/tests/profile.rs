use harness::profile::{
    FaultSet, Intake, Load, Profile, ProfileError, Profiling, StackKind, Window, api_defaults,
};
use harness::stair::StairPlan;
use jiff::civil::date;

fn profile_path(name: &str) -> String {
    format!("{}/profiles/{name}.toml", env!("CARGO_MANIFEST_DIR"))
}

fn text(zone: &str, first: &str, last: &str) -> String {
    format!(
        r#"
name = "t"
stack = "local"
seed = 1
accounts = 10
commands_per_day = 2
first_day = "{first}"
last_day = "{last}"
faults = "none"
drain_timeout_secs = 5
[[transits]]
id = 7
zone = "{zone}"
"#
    )
}

#[test]
fn the_three_profiles_load() {
    let ci = Profile::load(profile_path("ci")).unwrap();
    assert_eq!(ci.name, "ci");
    assert_eq!(ci.stack, StackKind::Local);
    assert_eq!(ci.transits.len(), 2);
    assert_eq!(ci.accounts, 200);
    assert_eq!(ci.commands_per_day, 10);
    assert_eq!(ci.first_day, date(2027, 1, 28));
    assert_eq!(ci.last_day, date(2027, 3, 3));
    assert_eq!(ci.faults, FaultSet::all());
    assert!(ci.full_volume_days.is_none());
    assert!(matches!(ci.load, Load::Closed { .. }));
    // V4's postings: every account but in `throughput`
    assert_eq!(ci.postings_sample, 1.0);

    let smoke = Profile::load(profile_path("smoke")).unwrap();
    assert_eq!(smoke.stack, StackKind::Deployed);
    assert_eq!(smoke.transits.len(), 2);
    assert_eq!(smoke.accounts, 100);
    assert_eq!(smoke.first_day, date(2026, 12, 31));
    assert_eq!(smoke.faults, FaultSet::none());

    let soak = Profile::load(profile_path("soak")).unwrap();
    assert_eq!(soak.stack, StackKind::Deployed);
    assert_eq!(soak.transits.len(), 3);
    assert_eq!(soak.accounts, 1000);
    assert_eq!(soak.first_day, date(2026, 12, 31));
    assert_eq!(soak.faults, FaultSet::all());

    let t = Profile::load(profile_path("throughput")).unwrap();
    assert_eq!(t.transits.len(), 4);
    assert_eq!(t.accounts, 100_000);
    assert_eq!(t.commands_per_day, 20);
    assert_eq!(t.last_day, date(2027, 2, 3));
    assert_eq!(t.faults, FaultSet::consumer_restarts_only());
    let days = t.full_volume_days.unwrap();
    assert_eq!(days.len(), 2);
    assert_eq!(days[0], date(2027, 1, 1)..date(2027, 1, 3));
    assert_eq!(days[1], date(2027, 1, 30)..date(2027, 2, 3));
    // No profile sets a threshold yet.
    assert_eq!(t.thresholds, Default::default());
    assert_eq!(t.drain_timeout.as_secs(), 3600);
    assert_eq!(t.postings_sample, 0.01);
    assert_eq!(smoke.postings_sample, 1.0);

    // plan 11's baseline: one full-volume day, about 100,000 commands
    let b = Profile::load(profile_path("baseline")).unwrap();
    assert_eq!(b.stack, StackKind::Deployed);
    assert_eq!(b.transits.len(), 4);
    assert_eq!(b.accounts, 5000);
    assert_eq!(b.faults, FaultSet::none());
    assert_eq!(
        b.full_volume_days.unwrap(),
        vec![date(2027, 1, 1)..date(2027, 1, 2)]
    );
    assert_eq!(b.drain_timeout.as_secs(), 1800);
}

#[test]
fn a_zone_beyond_eleven_hours_is_refused_for_a_january_run() {
    // Pacific/Norfolk is +12 in the southern summer.
    let err = Profile::parse(&text("Pacific/Norfolk", "2027-01-05", "2027-01-20")).unwrap_err();
    assert!(
        matches!(err, ProfileError::ZoneOffset { .. }),
        "got {err:?}"
    );
    assert!(err.to_string().contains("Pacific/Norfolk"));
}

#[test]
fn toronto_and_tokyo_are_accepted() {
    for zone in ["America/Toronto", "Asia/Tokyo"] {
        Profile::parse(&text(zone, "2027-01-05", "2027-03-20")).unwrap();
    }
}

#[test]
fn the_offset_is_checked_across_the_whole_run_not_only_its_first_day() {
    // Norfolk is +11 in winter (July) but +12 once the run reaches October.
    let err = Profile::parse(&text("Pacific/Norfolk", "2027-07-01", "2027-10-20")).unwrap_err();
    assert!(
        matches!(err, ProfileError::ZoneOffset { .. }),
        "got {err:?}"
    );
    // in July it is +11, inside the limit
    Profile::parse(&text("Pacific/Norfolk", "2027-07-01", "2027-07-20")).unwrap();
}

#[test]
fn an_unknown_zone_is_refused() {
    let err = Profile::parse(&text("Mars/Olympus", "2027-01-05", "2027-01-20")).unwrap_err();
    assert!(
        matches!(err, ProfileError::UnknownZone { .. }),
        "got {err:?}"
    );
}

/// Profiling (profiling plan, Task 10): the `[profiling]` table and the api's settings, each
/// with its default when the profile leaves it out.
#[test]
fn the_profiling_settings_default_when_left_out() {
    let p = Profile::parse(&text("America/Toronto", "2027-01-05", "2027-01-20")).unwrap();
    assert_eq!(p.profiling, Profiling::default());
    assert_eq!(
        p.profiling,
        Profiling {
            enabled: false,
            window: Window::FullVolume,
            auto_explain_ms: 5,
            auto_explain_sample: 0.01,
            wait_sample_hz: 10,
            cpu_roles: vec![],
            cpu_seconds: 30,
        }
    );
    assert_eq!(p.api_replicas, 1);
    assert_eq!(p.api_db_connections, 1);
    assert!(!p.prepared_statements);
    // every profile in the repository still loads, with the defaults: the api's settings by
    // its stack (ci is local: 1 and off; the others deployed: 8 and on)
    for name in ["ci", "smoke", "soak", "throughput", "baseline", "staircase"] {
        let p = Profile::load(profile_path(name)).unwrap();
        assert_eq!(p.profiling, Profiling::default(), "{name}");
        assert_eq!(p.api_replicas, 1, "{name}");
        let want = if name == "ci" { (1, false) } else { (8, true) };
        assert_eq!(
            (p.api_db_connections, p.prepared_statements),
            want,
            "{name}"
        );
    }
}

/// The api's settings left out are the stack's defaults: deployed 8 connections and the
/// statement cache on (the profiling runs' winners), local 1 and off; set, the file's own.
#[test]
fn the_api_settings_default_by_stack_and_a_set_value_wins() {
    let local = text("America/Toronto", "2027-01-05", "2027-01-20");
    let deployed = local.replacen("stack = \"local\"", "stack = \"deployed\"", 1);
    assert_ne!(local, deployed);
    let p = Profile::parse(&local).unwrap();
    assert_eq!((p.api_db_connections, p.prepared_statements), (1, false));
    let p = Profile::parse(&deployed).unwrap();
    assert_eq!((p.api_db_connections, p.prepared_statements), (8, true));
    assert_eq!(api_defaults(StackKind::Deployed), (8, true));
    assert_eq!(api_defaults(StackKind::Local), (1, false));
    // set in the file: kept, on either stack
    let set = |t: &str, extra: &str| format!("{extra}\n{t}");
    let p = Profile::parse(&set(
        &deployed,
        "api_db_connections = 1\nprepared_statements = false",
    ))
    .unwrap();
    assert_eq!((p.api_db_connections, p.prepared_statements), (1, false));
    let p = Profile::parse(&set(&deployed, "api_db_connections = 16")).unwrap();
    assert_eq!((p.api_db_connections, p.prepared_statements), (16, true));
    let p = Profile::parse(&set(&local, "prepared_statements = false")).unwrap();
    assert_eq!((p.api_db_connections, p.prepared_statements), (1, false));
}

#[test]
fn the_profiling_settings_are_read() {
    let t = format!(
        "api_replicas = 3\napi_db_connections = 16\nprepared_statements = true\n{}\
         [profiling]\nenabled = true\nwindow = \"run\"\nauto_explain_ms = 20\n\
         auto_explain_sample = 0.5\nwait_sample_hz = 5\ncpu_roles = [\"api\", \"batch-worker\"]\n\
         cpu_seconds = 10\n",
        text("America/Toronto", "2027-01-05", "2027-01-20")
    );
    let p = Profile::parse(&t).unwrap();
    assert_eq!((p.api_replicas, p.api_db_connections), (3, 16));
    assert!(p.prepared_statements);
    assert_eq!(
        p.profiling,
        Profiling {
            enabled: true,
            window: Window::Run,
            auto_explain_ms: 20,
            auto_explain_sample: 0.5,
            wait_sample_hz: 5,
            cpu_roles: vec!["api".into(), "batch-worker".into()],
            cpu_seconds: 10,
        }
    );
}

/// Batch intake, Task 10: the flame-graphable roles name `batch-worker`, not `worker`.
#[test]
fn the_cpu_roles_name_the_batch_worker() {
    assert!(harness::profile::CPU_ROLES.contains(&"batch-worker"));
    assert!(!harness::profile::CPU_ROLES.contains(&"worker"));
}

#[test]
fn profiling_settings_out_of_range_are_refused() {
    let base = text("America/Toronto", "2027-01-05", "2027-01-20");
    let top = |line: &str| format!("{line}\n{base}");
    let table = |line: &str| format!("{base}[profiling]\n{line}\n");
    for bad in [
        top("api_replicas = 0"),
        top("api_replicas = 9"),
        top("api_db_connections = 0"),
        top("api_db_connections = 65"),
        table("wait_sample_hz = 0"),
        table("wait_sample_hz = 101"),
        table("auto_explain_sample = 1.5"),
        table("auto_explain_sample = -0.1"),
        table("cpu_seconds = 0"),
        table("auto_explain_ms = 3600001"),
        table("cpu_roles = [\"nope\"]"),
        // the per-command worker role is gone (batch intake, Task 10)
        table("cpu_roles = [\"worker\"]"),
        table("window = \"sometimes\""),
        table("colour = \"blue\""),
    ] {
        assert!(Profile::parse(&bad).is_err(), "{bad}");
    }
    for ok in [
        top("api_replicas = 8"),
        top("api_db_connections = 64"),
        table("wait_sample_hz = 100"),
        table("auto_explain_sample = 1.0"),
    ] {
        Profile::parse(&ok).unwrap();
    }
}

/// Sync-posting, "What is measured": the A/B profile is `baseline` at 60 commands per account
/// per day, with the wait sampler on and 32 api connections (A's pool; B overrides it to 8).
#[test]
fn the_sync_ab_profile_loads() {
    let p = Profile::load(profile_path("sync-ab")).unwrap();
    let b = Profile::load(profile_path("baseline")).unwrap();
    assert!(p.profiling.enabled);
    assert_eq!(p.commands_per_day, 60);
    assert_eq!(p.api_db_connections, 32);
    assert_eq!(p.api_replicas, 1);
    // the rest is baseline's
    assert_eq!(p.stack, b.stack);
    assert_eq!(p.accounts, b.accounts);
    assert_eq!(p.faults, FaultSet::none());
    assert_eq!(p.transits.len(), 4);
    assert_eq!(p.full_volume_days, b.full_volume_days);
    assert_eq!(p.load, b.load);
}

/// Plan 13: the staircase profile, its stair day and its history day.
#[test]
fn the_staircase_profile_has_a_history_day_then_the_stair_day() {
    let p = Profile::load(profile_path("staircase")).unwrap();
    assert_eq!(p.stack, StackKind::Deployed);
    assert_eq!(p.faults, FaultSet::none());
    assert_eq!(p.commands_per_day, 0);
    assert_eq!(p.later_share, 0.0);
    let Load::Staircase(plan) = p.load else {
        panic!("{:?}", p.load)
    };
    assert_eq!(
        plan,
        StairPlan {
            start: 500.0,
            step: 500.0,
            steps: 8,
            step_secs: 30,
            warmup_secs: 10,
            history_c: 256,
        }
    );
    assert_eq!(p.stair_day(), Some(date(2027, 1, 2)));
    assert_eq!(p.history_days(), 1);
    for (d, measured) in [
        (date(2026, 12, 31), false),
        (date(2027, 1, 1), false),
        (date(2027, 1, 2), true),
        (date(2027, 1, 3), false),
    ] {
        assert_eq!(p.is_measured_day(d), measured, "{d}");
    }
}

fn staircase_text(load: &str) -> String {
    let t = std::fs::read_to_string(profile_path("staircase")).unwrap();
    let head = t.split("[load]").next().unwrap();
    format!("{head}[load]\n{load}")
}

#[test]
fn a_staircase_takes_max_or_steps_not_both() {
    let base = "kind = \"staircase\"\nstart = 500.0\nstep = 500.0\nstep_secs = 30\n";
    let p = Profile::parse(&staircase_text(&format!("{base}max = 4000.0\n"))).unwrap();
    let Load::Staircase(plan) = p.load else {
        panic!("{:?}", p.load)
    };
    assert_eq!(plan.steps, 8);
    assert_eq!(plan.warmup_secs, 0);
    for bad in [
        format!("{base}max = 4000.0\nsteps = 8\n"),
        base.to_string(),
        // below the start
        format!("{base}max = 400.0\n"),
        // a step of 2 × 20 = 40 commands
        "kind = \"staircase\"\nstart = 2.0\nstep = 1.0\nsteps = 2\nstep_secs = 20\n".into(),
    ] {
        assert!(Profile::parse(&staircase_text(&bad)).is_err(), "{bad}");
    }
}

#[test]
fn a_staircase_with_faults_is_refused() {
    let t = staircase_text(
        "kind = \"staircase\"\nstart = 500.0\nstep = 500.0\nsteps = 2\nstep_secs = 30\n",
    );
    assert!(Profile::parse(&t).is_ok());
    let all = t.replacen("faults = \"none\"", "faults = \"all\"", 1);
    assert_ne!(all, t);
    let e = Profile::parse(&all).unwrap_err();
    assert!(e.to_string().contains("faults"), "{e}");
}

#[test]
fn a_closed_profile_has_no_stair_day() {
    let ci = Profile::load(profile_path("ci")).unwrap();
    assert_eq!(ci.stair_day(), None);
    assert_eq!(ci.history_days(), 0);
    // every command day is measured, as before
    assert!(ci.is_measured_day(ci.first_day));
    let b = Profile::load(profile_path("baseline")).unwrap();
    assert!(b.is_measured_day(date(2027, 1, 1)));
    assert!(!b.is_measured_day(date(2027, 1, 2)));
}

#[test]
fn the_batch_profile_loads_and_intake_and_batch_lines_are_checked() {
    let b = Profile::load(profile_path("batch")).unwrap();
    assert_eq!(b.intake, Intake::Batch);
    assert_eq!(b.batch_lines, 1_000_000);
    assert_eq!(b.faults, FaultSet::none());
    for bad in [0, 1_000_001] {
        let t = format!(
            "intake = \"batch\"\nbatch_lines = {bad}\n{}",
            text("America/Toronto", "2027-01-01", "2027-01-02")
        );
        let e = Profile::parse(&t).unwrap_err();
        assert!(e.to_string().contains("batch_lines"), "{e}");
    }
    let online = Profile::parse(&text("America/Toronto", "2027-01-01", "2027-01-02")).unwrap();
    assert_eq!(online.intake, Intake::Online);
    assert_eq!(online.batch_lines, 1_000_000);
    // a batch run takes no faults: its postings are not sent one by one
    let t = format!(
        "intake = \"batch\"\n{}",
        text("America/Toronto", "2027-01-01", "2027-01-02")
    )
    .replacen("faults = \"none\"", "faults = \"all\"", 1);
    let e = Profile::parse(&t).unwrap_err();
    assert!(e.to_string().contains("faults"), "{e}");
}

#[test]
fn the_mixed_profile_loads_and_online_share_is_checked() {
    let m = Profile::load(profile_path("mixed")).unwrap();
    assert_eq!(m.intake, Intake::Mixed);
    assert_eq!(m.online_share, 0.5);
    assert!(matches!(m.load, Load::Staircase(_)));
    assert_eq!(m.history_days(), 0);
    assert_eq!(m.stair_day(), Some(date(2027, 1, 2)));
    let base = text("America/Toronto", "2027-01-01", "2027-01-02");
    for bad in ["0.0", "1.0", "1.5", "-0.1"] {
        let t = format!("intake = \"mixed\"\nonline_share = {bad}\n{base}");
        let e = Profile::parse(&t).unwrap_err();
        assert!(e.to_string().contains("online_share"), "{bad}: {e}");
    }
    let ok = Profile::parse(&format!("intake = \"mixed\"\n{base}")).unwrap();
    assert_eq!(ok.online_share, 0.5);
    // only a mixed profile takes it
    let e = Profile::parse(&format!("online_share = 0.5\n{base}")).unwrap_err();
    assert!(e.to_string().contains("online_share"), "{e}");
    // a mixed run takes no faults
    let t =
        format!("intake = \"mixed\"\n{base}").replacen("faults = \"none\"", "faults = \"all\"", 1);
    assert!(
        Profile::parse(&t)
            .unwrap_err()
            .to_string()
            .contains("faults")
    );
}
