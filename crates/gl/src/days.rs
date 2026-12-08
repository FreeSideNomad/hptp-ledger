//! Which days of a transit to write (plan 8, "When a day is written"): pure, with no clock
//! (addition 4). Completeness is the library's: `Tracker::is_complete`, `counts_on`,
//! `failed_through`.
use crate::files::Counts;
use completeness::{AccountProgress, Tracker};
use jiff::civil::Date;
use serde::{Deserialize, Serialize};

/// What the GL knows of one transit's days.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransitDays {
    /// The last day written.
    pub written_through: Option<Date>,
    /// The earliest `opened_on` among the transit's accounts.
    pub first_open: Option<Date>,
    /// The largest `closed_through` or `failed_through` among them: the last day known to have
    /// ended in the transit.
    pub horizon: Option<Date>,
}

impl TransitDays {
    /// Move `first_open` and `horizon` outwards for `p`, a record of this transit.
    pub fn observe(&mut self, p: &AccountProgress) {
        if let Some(o) = p.opened_on {
            self.first_open = Some(self.first_open.map_or(o, |f| f.min(o)));
        }
        for ended in [p.closed_through, p.failed_through].into_iter().flatten() {
            self.horizon = Some(self.horizon.map_or(ended, |h| h.max(ended)));
        }
    }

    /// The first day not written: the day after `written_through`; before the first, the later
    /// of `first_open` and `first_day` (`GL_FIRST_DAY`).
    pub fn next(&self, first_day: Option<Date>) -> Option<Date> {
        match self.written_through {
            Some(w) => w.tomorrow().ok(),
            None => match (self.first_open, first_day) {
                (Some(o), Some(f)) => Some(o.max(f)),
                (o, f) => o.or(f),
            },
        }
    }
}

/// The days of `transit` to write now, in order: from the first not written, while the day is
/// on or before the horizon and the transit is complete for it.
pub fn days_to_write(
    transit: i32,
    days: &TransitDays,
    tracker: &Tracker,
    first_day: Option<Date>,
) -> Vec<Date> {
    let mut out = Vec::new();
    let (Some(mut d), Some(horizon)) = (days.next(first_day), days.horizon) else {
        return out;
    };
    while d <= horizon && tracker.is_complete(transit, d) {
        out.push(d);
        match d.tomorrow() {
            Ok(n) => d = n,
            Err(_) => break,
        }
    }
    out
}

/// The manifest's counts for day `d` over a transit's records.
pub fn counts<'a>(d: Date, accounts: impl Iterator<Item = &'a AccountProgress>) -> Counts {
    let mut c = Counts::default();
    for p in accounts.filter(|p| p.counts_on(d)) {
        c.accounts.push(p.account_id);
        if p.announced_failed_for(d) {
            c.accounts_failed.push(p.account_id);
        }
    }
    c.accounts.sort_unstable();
    c.accounts_failed.sort_unstable();
    c
}

#[cfg(test)]
mod tests {
    use super::*;
    use completeness::Event;
    use jiff::Timestamp;
    use serde_json::{Value, json};

    const T: i32 = 1;

    fn day(n: i8) -> Date {
        Date::new(2027, 1, n).unwrap()
    }

    fn seen() -> Timestamp {
        "2027-01-10T10:00:00Z".parse().unwrap()
    }

    /// One account's events, applied in order with the library, as the GL would.
    struct Account {
        p: AccountProgress,
    }

    impl Account {
        fn opened(id: i64, on: Date) -> Account {
            let mut a = Account {
                p: AccountProgress::new(id),
            };
            a.apply(
                "account_opened",
                on,
                json!({ "product": "savings", "product_version": 2,
                     "opened_on": on.to_string(), "txn_id": null }),
            );
            a
        }

        fn apply(&mut self, event_type: &str, booked: Date, fields: Value) -> &mut Self {
            let mut m = json!({
                "event_id": "x", "event_type": event_type, "account_id": self.p.account_id,
                "transit_id": T, "version": self.p.last + 1, "booking_date": booked.to_string(),
                "recorded_at": "2027-01-10T10:00:00Z", "prev_hash": null,
            });
            m.as_object_mut()
                .unwrap()
                .extend(fields.as_object().unwrap().clone());
            let e = Event::parse(m.to_string().as_bytes()).unwrap();
            self.p.apply(&e, seen());
            self
        }

        /// `day_closed(on)`, booked on `on` unless `booked` says otherwise.
        fn closed(&mut self, on: Date) -> &mut Self {
            self.closed_booked(on, on)
        }

        fn closed_booked(&mut self, on: Date, booked: Date) -> &mut Self {
            self.apply(
                "day_closed",
                booked,
                json!({ "day": on.to_string(), "positions": {}, "late": booked != on }),
            )
        }

        fn failed(&mut self, on: Date, since: Date) -> &mut Self {
            self.apply(
                "day_end_failed",
                on,
                json!({ "day": on.to_string(), "since": since.to_string(), "reason": "x" }),
            )
        }
    }

    /// The tracker and transit days of `accounts`.
    fn state(accounts: &[&Account]) -> (Tracker, TransitDays) {
        let mut t = Tracker::default();
        let mut days = TransitDays::default();
        for a in accounts {
            days.observe(&a.p);
            t.upsert(a.p.clone());
        }
        (t, days)
    }

    fn write(accounts: &[&Account]) -> Vec<Date> {
        let (t, days) = state(accounts);
        days_to_write(T, &days, &t, None)
    }

    #[test]
    fn the_first_day_is_the_earliest_opening_and_nothing_is_written_before_a_day_closed() {
        let a = Account::opened(1, day(2));
        let b = Account::opened(2, day(3));
        let (_, days) = state(&[&a, &b]);
        assert_eq!(days.next(None), Some(day(2)));
        assert_eq!(days.next(Some(day(5))), Some(day(5)));
        assert!(write(&[&a, &b]).is_empty());
    }

    #[test]
    fn a_day_is_written_once_every_account_has_closed_it() {
        let mut a = Account::opened(1, day(1));
        let mut b = Account::opened(2, day(1));
        a.closed(day(1));
        assert!(write(&[&a, &b]).is_empty());
        b.closed(day(1));
        assert_eq!(write(&[&a, &b]), [day(1)]);
        a.closed(day(2));
        b.closed(day(2));
        assert_eq!(write(&[&a, &b]), [day(1), day(2)]);
    }

    #[test]
    fn an_account_opened_later_does_not_hold_an_earlier_day() {
        let mut a = Account::opened(1, day(1));
        let b = Account::opened(2, day(2));
        a.closed(day(1));
        assert_eq!(write(&[&a, &b]), [day(1)]);
    }

    #[test]
    fn a_failed_account_is_done_through_the_last_day_announced() {
        let mut a = Account::opened(1, day(1));
        let mut b = Account::opened(2, day(1));
        a.failed(day(1), day(1))
            .failed(day(2), day(1))
            .failed(day(3), day(1));
        for n in 1..=4 {
            b.closed(day(n));
        }
        assert_eq!(write(&[&a, &b]), [day(1), day(2), day(3)]);
    }

    #[test]
    fn a_transit_of_one_failed_account_writes_through_its_announcements_only() {
        let mut a = Account::opened(1, day(1));
        a.failed(day(1), day(1)).failed(day(2), day(1));
        assert_eq!(write(&[&a]), [day(1), day(2)]);
    }

    #[test]
    fn the_repair_day_waits_for_the_repaired_accounts_own_day_closed() {
        let mut a = Account::opened(1, day(1));
        let mut b = Account::opened(2, day(1));
        a.failed(day(1), day(1)).failed(day(2), day(1));
        for n in 1..=3 {
            b.closed(day(n));
        }
        // repaired on day 3: its late days are booked on day 3
        a.closed_booked(day(1), day(3))
            .closed_booked(day(2), day(3));
        assert_eq!(write(&[&a, &b]), [day(1), day(2)]);
        a.closed(day(3));
        assert_eq!(write(&[&a, &b]), [day(1), day(2), day(3)]);
    }

    #[test]
    fn a_diverged_account_that_is_not_done_holds_the_day() {
        let mut a = Account::opened(1, day(1));
        let mut b = Account::opened(2, day(1));
        b.closed(day(1));
        a.p.diverged = Some(completeness::Diverged::due_now(5));
        assert!(write(&[&a, &b]).is_empty());
        a.p.diverged = None;
        a.closed(day(1));
        assert_eq!(write(&[&a, &b]), [day(1)]);
    }

    /// Addition 4: no clock releases a day. However many days pass, D waits for B's
    /// `day_closed(D)`; then D and the days after it that are complete are written in order.
    #[test]
    fn a_late_day_closed_holds_the_day_and_no_clock_releases_it() {
        let mut a = Account::opened(1, day(1));
        let mut b = Account::opened(2, day(1));
        a.closed(day(1)).closed(day(2)).closed(day(3));
        assert!(write(&[&a, &b]).is_empty());
        b.closed(day(1)).closed(day(2)).closed(day(3));
        assert_eq!(write(&[&a, &b]), [day(1), day(2), day(3)]);
    }

    #[test]
    fn writing_starts_after_the_last_day_written() {
        let mut a = Account::opened(1, day(1));
        a.closed(day(1)).closed(day(2));
        let (t, mut days) = state(&[&a]);
        days.written_through = Some(day(1));
        assert_eq!(days_to_write(T, &days, &t, None), [day(2)]);
        assert_eq!(days_to_write(T, &TransitDays::default(), &t, None), []);
    }

    #[test]
    fn counts_leave_out_an_account_opened_later_and_list_the_failed() {
        let mut a = Account::opened(1, day(1));
        let b = Account::opened(2, day(3));
        let mut c = Account::opened(3, day(1));
        let mut e = Account::opened(4, day(1));
        a.closed(day(1));
        c.failed(day(1), day(1));
        // closed day 1, then failed since day 2 through day 3: day 1 is closed, not failed
        e.closed(day(1)).failed(day(3), day(2));
        let all = [&a.p, &b.p, &c.p, &e.p];
        assert_eq!(
            counts(day(1), all.into_iter()),
            Counts {
                accounts: vec![1, 3, 4],
                accounts_failed: vec![3]
            }
        );
        assert_eq!(
            counts(day(2), all.into_iter()),
            Counts {
                accounts: vec![1, 3, 4],
                accounts_failed: vec![4]
            }
        );
        assert_eq!(
            counts(day(3), all.into_iter()),
            Counts {
                accounts: vec![1, 2, 3, 4],
                accounts_failed: vec![4]
            }
        );
    }
}
