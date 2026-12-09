//! A run profile: a TOML file under `harness/profiles/` (spec, "Profiles").
//!
//! ```toml
//! name = "ci"
//! stack = "local"                     # or "deployed"
//! seed = 20270128
//! accounts = 200
//! later_share = 0.05                  # optional, default 0.05
//! commands_per_day = 10
//! first_day = "2027-01-28"
//! last_day = "2027-03-03"
//! faults = "all"                      # "all" | "consumer_restarts" | "none" | a table of flags
//! drain_timeout_secs = 300
//! postings_sample = 0.01              # optional, default 1: V4's and V6's per-account postings
//! full_volume_days = [{ from = "2027-01-01", to = "2027-01-02" }]   # optional, inclusive
//! [[transits]]
//! id = 1
//! zone = "America/Toronto"
//! [load]                              # optional
//! kind = "closed"                     # c = 32   |   kind = "open", rate = 500.0
//! [thresholds]                        # optional; none set in any profile yet
//! ```

use std::fmt;
use std::ops::Range;
use std::path::Path;
use std::time::Duration;

use jiff::civil::Date;
use jiff::tz::TimeZone;
use jiff::{Timestamp, ToSpan};
use serde::{Deserialize, Serialize};

/// The offset limit, in seconds: every transit's offset stays within UTC-11 and UTC+11 at every
/// instant of the run, so 12:00 UTC is the same date in every transit (spec, "Transits").
const MAX_OFFSET_SECS: i32 = 11 * 3600;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StackKind {
    Local,
    Deployed,
}

#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum Load {
    /// `c` accounts in flight at once.
    Closed { c: u32 },
    /// A target rate in commands per second.
    Open { rate: f64 },
}

impl Default for Load {
    fn default() -> Self {
        Load::Closed { c: 32 }
    }
}

/// Which failures a run injects (spec, "Failures and repairs injected"); Task 7 implements them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FaultSet {
    /// The poisoned product: cohorts A and B, the TSQ retry and cancel.
    pub day_end_failure: bool,
    pub service_kill: bool,
    pub connect_kill: bool,
    pub consumer_kills: bool,
    pub rewritten_event: bool,
}

impl Default for FaultSet {
    fn default() -> Self {
        FaultSet::none()
    }
}

impl FaultSet {
    pub const fn all() -> Self {
        FaultSet {
            day_end_failure: true,
            service_kill: true,
            connect_kill: true,
            consumer_kills: true,
            rewritten_event: true,
        }
    }

    pub const fn none() -> Self {
        FaultSet {
            day_end_failure: false,
            service_kill: false,
            connect_kill: false,
            consumer_kills: false,
            rewritten_event: false,
        }
    }

    pub const fn consumer_restarts_only() -> Self {
        FaultSet {
            consumer_kills: true,
            ..FaultSet::none()
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RawFaults {
    Preset(String),
    Table(FaultSet),
}

/// Pass thresholds (spec, "Pass criteria" 3). Every field is unset in every profile until the
/// first `throughput` baseline.
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Thresholds {
    pub min_median_throughput: Option<f64>,
    pub max_p99_accept_ms: Option<f64>,
    pub max_p99_publish_ms: Option<f64>,
    pub max_roll_s: Option<f64>,
    pub max_output_lag_s: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Profile {
    pub name: String,
    pub stack: StackKind,
    pub seed: u64,
    /// (transit number, IANA time zone)
    pub transits: Vec<(i32, String)>,
    pub accounts: u32,
    pub later_share: f64,
    pub commands_per_day: u32,
    /// Half-open ranges of days that carry commands; `None` means every day does.
    pub full_volume_days: Option<Vec<Range<Date>>>,
    pub first_day: Date,
    pub last_day: Date,
    pub load: Load,
    pub faults: FaultSet,
    pub drain_timeout: Duration,
    pub thresholds: Thresholds,
    /// The share of accounts whose postings V4 and V6 compare one by one, a seeded sample
    /// ([`crate::verify::Sample`]); 1 is every account. Positions and versions are checked for
    /// every account whatever it is (spec, V4: a 1% sample in `throughput`).
    pub postings_sample: f64,
}

#[derive(Debug)]
pub enum ProfileError {
    Io(std::io::Error),
    Parse(String),
    Invalid(String),
    UnknownZone {
        transit: i32,
        zone: String,
    },
    ZoneOffset {
        transit: i32,
        zone: String,
        offset_secs: i32,
        at: Timestamp,
    },
}

impl fmt::Display for ProfileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ProfileError::Io(e) => write!(f, "cannot read the profile: {e}"),
            ProfileError::Parse(e) => write!(f, "cannot parse the profile: {e}"),
            ProfileError::Invalid(e) => write!(f, "invalid profile: {e}"),
            ProfileError::UnknownZone { transit, zone } => {
                write!(f, "transit {transit}: unknown time zone {zone}")
            }
            ProfileError::ZoneOffset {
                transit,
                zone,
                offset_secs,
                at,
            } => write!(
                f,
                "transit {transit}: zone {zone} has offset {offset_secs} s at {at}, \
                 outside UTC-11..UTC+11"
            ),
        }
    }
}

impl std::error::Error for ProfileError {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTransit {
    id: i32,
    zone: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRange {
    from: Date,
    to: Date,
}

fn default_later_share() -> f64 {
    0.05
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Raw {
    name: String,
    stack: StackKind,
    seed: u64,
    transits: Vec<RawTransit>,
    accounts: u32,
    #[serde(default = "default_later_share")]
    later_share: f64,
    commands_per_day: u32,
    full_volume_days: Option<Vec<RawRange>>,
    first_day: Date,
    last_day: Date,
    #[serde(default)]
    load: Load,
    faults: RawFaults,
    drain_timeout_secs: u64,
    #[serde(default)]
    thresholds: Thresholds,
    #[serde(default = "default_postings_sample")]
    postings_sample: f64,
}

fn default_postings_sample() -> f64 {
    1.0
}

impl Profile {
    pub fn load(path: impl AsRef<Path>) -> Result<Profile, ProfileError> {
        let text = std::fs::read_to_string(path).map_err(ProfileError::Io)?;
        Profile::parse(&text)
    }

    pub fn parse(text: &str) -> Result<Profile, ProfileError> {
        let raw: Raw = toml::from_str(text).map_err(|e| ProfileError::Parse(e.to_string()))?;
        let faults = match raw.faults {
            RawFaults::Table(t) => t,
            RawFaults::Preset(p) => match p.as_str() {
                "all" => FaultSet::all(),
                "none" => FaultSet::none(),
                "consumer_restarts" => FaultSet::consumer_restarts_only(),
                other => {
                    return Err(ProfileError::Invalid(format!("unknown fault set {other}")));
                }
            },
        };
        let mut full_volume_days = None;
        if let Some(ranges) = raw.full_volume_days {
            let mut out = Vec::new();
            for r in ranges {
                if r.to < r.from {
                    return Err(ProfileError::Invalid(format!(
                        "full_volume_days {}..{} is backwards",
                        r.from, r.to
                    )));
                }
                // the file's `to` is inclusive
                let end = r.to.checked_add(1.day()).map_err(invalid)?;
                out.push(r.from..end);
            }
            full_volume_days = Some(out);
        }
        let profile = Profile {
            name: raw.name,
            stack: raw.stack,
            seed: raw.seed,
            transits: raw.transits.into_iter().map(|t| (t.id, t.zone)).collect(),
            accounts: raw.accounts,
            later_share: raw.later_share,
            commands_per_day: raw.commands_per_day,
            full_volume_days,
            first_day: raw.first_day,
            last_day: raw.last_day,
            load: raw.load,
            faults,
            drain_timeout: Duration::from_secs(raw.drain_timeout_secs),
            thresholds: raw.thresholds,
            postings_sample: raw.postings_sample,
        };
        profile.validate()?;
        Ok(profile)
    }

    fn validate(&self) -> Result<(), ProfileError> {
        if self.last_day < self.first_day {
            return Err(ProfileError::Invalid("last_day is before first_day".into()));
        }
        if self.transits.is_empty() {
            return Err(ProfileError::Invalid("no transits".into()));
        }
        let mut ids: Vec<i32> = self.transits.iter().map(|t| t.0).collect();
        ids.sort_unstable();
        ids.dedup();
        if ids.len() != self.transits.len() {
            return Err(ProfileError::Invalid("duplicate transit id".into()));
        }
        if self.accounts == 0 {
            return Err(ProfileError::Invalid("no accounts".into()));
        }
        if !(self.postings_sample > 0.0 && self.postings_sample <= 1.0) {
            return Err(ProfileError::Invalid(
                "postings_sample must be in (0, 1]".into(),
            ));
        }
        if !(0.0..1.0).contains(&self.later_share) {
            return Err(ProfileError::Invalid(
                "later_share must be in [0, 1)".into(),
            ));
        }
        self.check_zones()
    }

    /// Every zone's offset must stay within UTC-11..UTC+11 from `first_day` 00:00 UTC to the
    /// final clock move (`last_day + 1`, 12:00 UTC), sampled hourly (offsets change on
    /// transitions that last far longer than an hour).
    fn check_zones(&self) -> Result<(), ProfileError> {
        let start = utc_instant(self.first_day, 0)?;
        let end = utc_instant(self.last_day.checked_add(1.day()).map_err(invalid)?, 12)?;
        for (transit, zone) in &self.transits {
            let tz = TimeZone::get(zone).map_err(|_| ProfileError::UnknownZone {
                transit: *transit,
                zone: zone.clone(),
            })?;
            let mut t = start.as_second();
            while t <= end.as_second() {
                let at = Timestamp::from_second(t).map_err(invalid)?;
                let offset_secs = tz.to_offset(at).seconds();
                if offset_secs.abs() > MAX_OFFSET_SECS {
                    return Err(ProfileError::ZoneOffset {
                        transit: *transit,
                        zone: zone.clone(),
                        offset_secs,
                        at,
                    });
                }
                t += 3600;
            }
        }
        Ok(())
    }

    /// Does `day` carry generated commands (every day, or only the full-volume days)?
    pub fn has_commands(&self, day: Date) -> bool {
        match &self.full_volume_days {
            None => true,
            Some(ranges) => ranges.iter().any(|r| r.contains(&day)),
        }
    }
}

fn invalid(e: impl fmt::Display) -> ProfileError {
    ProfileError::Invalid(e.to_string())
}

fn utc_instant(day: Date, hour: i8) -> Result<Timestamp, ProfileError> {
    Ok(day
        .at(hour, 0, 0, 0)
        .in_tz("UTC")
        .map_err(invalid)?
        .timestamp())
}
