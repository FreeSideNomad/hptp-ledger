//! Recording an event's legs at the moment its effect is durable.
use crate::{EVENT_STAGE, EventStamps};
use std::time::Duration;

/// Record the five legs of an event into `hptp_event_stage_seconds`, all together: a consumer
/// calls this when the event's effect is durable. `received` and `durable` are microseconds
/// since the epoch (wall clock, as the stamps are). An event without all three stamps (a
/// sweep's roll, a day-end event, an operator's cancel) records nothing. A negative leg, from
/// clock skew between hosts, records as zero.
pub fn record_durable(stamps: &EventStamps, received: i64, durable: i64) {
    if let Some(legs) = stamps.legs(received, durable) {
        for (stage, us) in legs.all() {
            crate::record(EVENT_STAGE, stage, Duration::from_micros(us.max(0) as u64));
        }
    }
}
