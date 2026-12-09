use harness::profile::{FaultSet, Load, Profile, ProfileError, StackKind};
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
