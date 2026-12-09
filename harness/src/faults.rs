//! The fault schedule (spec, "Failures and repairs injected"). Task 7 builds it from the
//! profile's fault set; until then every profile runs with no fault.

use std::collections::BTreeSet;

use jiff::civil::Date;
use uuid::Uuid;

use crate::profile::Profile;
use crate::verify::Allowed;

/// When each fault happens, and what it makes right.
#[derive(Clone, Debug, Default)]
pub struct Schedule {}

impl Schedule {
    /// No fault.
    pub fn none() -> Schedule {
        Schedule::default()
    }

    /// The profile's schedule. Task 7: the faults of `profile.faults`; for now none.
    pub fn new(_profile: &Profile) -> Schedule {
        Schedule::none()
    }

    /// The parked commands sent on `day`, left out of its barrier (spec, the barrier).
    pub fn parked(&self, _day: Date) -> BTreeSet<Uuid> {
        BTreeSet::new()
    }

    /// The findings the schedule makes right.
    pub fn allowed(&self) -> Allowed {
        Allowed::none()
    }
}
