//! One account's model: its value-dated history, what has been booked, and what it must publish
//! on each booking day.

use std::collections::BTreeMap;

use jiff::civil::Date;
use rust_decimal::Decimal;
use uuid::Uuid;

use crate::expected::{Expected, Positions, Posting, PostingType, Reason};
use crate::rules::{self, DayEnd, State};
use crate::{AccountState, Booking, Cmd, Kind};

pub(crate) struct Account {
    pub transit: i32,
    /// `opened_on`: the start of the schedules and the earliest value date.
    pub opened_on: Date,
    /// The first value day the model computes, and the state before it (the opening day with
    /// nothing, or a seeded state).
    base_day: Date,
    base: State,
    /// The day not yet closed.
    open_day: Date,
    closed_through: Option<Date>,
    failed_through: Option<Date>,
    failed_day: Option<Date>,
    /// Whether `day_end_failed` has been published since the flag was set: once it has, a repair
    /// books on the repair day (index item 6).
    announced: bool,
    /// The accepted external postings, signed, summed by value date.
    externals: BTreeMap<Date, Decimal>,
    /// Every closed value day, from `base_day`, as computed with every external posting known
    /// now. After each operation what has been booked for a closed day equals this (business,
    /// "Adjustments add up"), so it is also the record of what has been booked.
    days: Vec<DayEnd>,
    /// The positions, `min_monthly_balance` aside (computed from `days`).
    positions: Positions,
    postings: Vec<Posting>,
    /// The expected events by booking day.
    expected: BTreeMap<Date, BTreeMap<Expected, u32>>,
}

impl Account {
    /// A new account (plan 10 spec, "The reference model": `open`). Positions start at 0 and the
    /// minimum is 0 in the opening month (product, "Positions").
    // OPEN: in the opening month a back-valued withdrawal can make a day negative; the minimum
    // then follows the lowest end-of-day balance, min(0, balance), as product's `lower_min` "debits
    // the minimum down to the balance", rather than staying at 0. No fee depends on it.
    pub fn open(transit: i32, opened_on: Date) -> Account {
        Account::new(
            transit,
            opened_on,
            opened_on,
            State {
                balance: Decimal::ZERO,
                accrued: Decimal::ZERO,
                min: Decimal::ZERO,
            },
        )
    }

    /// The worked examples' state (product, "Acceptance tests"): started `start`, open on
    /// `open_day` (a first of a month) with `balance`, nothing accrued, the minimum at the
    /// sentinel as after the previous month's `reset_min`.
    pub fn seed(transit: i32, start: Date, open_day: Date, balance: Decimal) -> Account {
        assert_eq!(
            open_day.day(),
            1,
            "a seeded account opens on a first of a month"
        );
        assert!(
            start < open_day,
            "a seeded account started in an earlier month"
        );
        let mut a = Account::new(
            transit,
            start,
            open_day,
            State {
                balance,
                accrued: Decimal::ZERO,
                min: rules::SENTINEL,
            },
        );
        a.positions.balance = balance;
        a.closed_through = Some(open_day.yesterday().expect("a date within jiff's range"));
        a
    }

    fn new(transit: i32, opened_on: Date, base_day: Date, base: State) -> Account {
        Account {
            transit,
            opened_on,
            base_day,
            base,
            open_day: base_day,
            closed_through: None,
            failed_through: None,
            failed_day: None,
            announced: false,
            externals: BTreeMap::new(),
            days: Vec::new(),
            positions: Positions::default(),
            postings: Vec::new(),
            expected: BTreeMap::new(),
        }
    }

    pub fn record(&mut self, booking: Date, event: Expected) {
        *self
            .expected
            .entry(booking)
            .or_default()
            .entry(event)
            .or_insert(0) += 1;
    }

    /// Books one posting: its position change, the ledger entry, the event. A zero amount is
    /// neither stored nor published (product, "Zero amounts").
    fn book(&mut self, booking: Date, posting: Posting, out: &mut Vec<Expected>) {
        if posting.amount.is_zero() {
            return;
        }
        self.positions.apply(posting.posting_type, posting.amount);
        let event = posting.expected();
        self.record(booking, event.clone());
        out.push(event);
        self.postings.push(posting);
    }

    /// Closes every day from the open day to the day before `to` (plan 10 spec, `roll`): each
    /// day's scheduled postings, then its `day_closed` with every position.
    pub fn roll(&mut self, to: Date, booking: Booking) -> Vec<Expected> {
        let mut out = Vec::new();
        // Index item 6: late booking depends only on whether the failure was announced.
        if self.open_day < to {
            assert_eq!(
                matches!(booking, Booking::Late(_)),
                self.announced,
                "a roll is booked late if and only if the account's failure was announced"
            );
        }
        while self.open_day < to {
            let day = self.open_day;
            let (booked_on, late) = match booking {
                Booking::OwnDay => (day, false),
                Booking::Late(on) => (on, true),
            };
            let end = rules::day_end(
                self.last_state(),
                day,
                self.external_on(day),
                self.opened_on,
            );
            for (posting_type, amount) in end.amounts.each() {
                self.book(
                    booked_on,
                    Posting {
                        booking_date: booked_on,
                        value_date: day,
                        posting_type,
                        amount,
                        adjustment: false,
                        txn_id: None,
                    },
                    &mut out,
                );
            }
            self.days.push(end);
            let closed = Expected::DayClosed {
                day,
                positions: self.positions(),
                late,
            };
            self.record(booked_on, closed.clone());
            out.push(closed);
            self.closed_through = Some(day);
            self.open_day = rules::next_day(day);
            // A roll of the failed day is its repair (index item 6).
            if self.failed_day.is_some_and(|f| f <= day) {
                self.failed_day = None;
                self.announced = false;
            }
        }
        out
    }

    /// A deposit or withdrawal (plan 10 spec, `post`).
    pub fn post(&mut self, cmd: Cmd, accepted: Date, business: Date) -> Vec<Expected> {
        // Index, "Documents this direction supersedes": a malformed amount is answered 400 and
        // nothing is recorded.
        if !rules::valid_amount(cmd.amount) {
            return Vec::new();
        }
        let mut out = Vec::new();
        // Index item 5: the account rolls first if due; after an announcement, late.
        if business > self.open_day {
            // A flagged account is announced at the midnight before any later command reaches
            // it (index item 6), so a flagged, unannounced account is never rolled by a command.
            assert!(
                self.failed_day.is_none() || self.announced,
                "a command rolls a flagged account the sweep has not announced"
            );
            let booking = if self.announced {
                Booking::Late(business)
            } else {
                Booking::OwnDay
            };
            out = self.roll(business, booking);
        }
        assert_eq!(
            business, self.open_day,
            "a command's business date is max(clock, open day)"
        );

        let reason = if !rules::valid_value_date(cmd.value_date, accepted, business, self.opened_on)
        {
            Some(Reason::InvalidValueDate)
        } else if cmd.kind == Kind::Withdrawal && cmd.amount > self.positions.balance {
            // Business, "Withdrawal": rejected if the amount exceeds the booked balance.
            Some(Reason::InsufficientFunds)
        } else {
            None
        };
        if let Some(reason) = reason {
            let rejected = Expected::Rejected {
                txn_id: cmd.txn_id,
                reason,
            };
            self.record(business, rejected.clone());
            out.push(rejected);
            return out;
        }

        let (posting_type, signed) = match cmd.kind {
            Kind::Deposit => (PostingType::Deposit, cmd.amount),
            Kind::Withdrawal => (PostingType::Withdrawal, -cmd.amount),
        };
        *self.externals.entry(cmd.value_date).or_default() += signed;
        self.book(
            business,
            Posting {
                booking_date: business,
                value_date: cmd.value_date,
                posting_type,
                amount: cmd.amount,
                adjustment: false,
                txn_id: Some(cmd.txn_id),
            },
            &mut out,
        );
        if cmd.value_date < self.open_day {
            self.correct(cmd.value_date, business, cmd.txn_id, &mut out);
        }
        out
    }

    /// Business, "Corrections from a back-dated deposit": every closed day from `from` is
    /// computed again with every external posting known now, and each difference from what has
    /// been booked is an adjustment booked on `booking`, value-dated its day.
    // OPEN: an adjustment's `txn_id` is its cause's (deposit-product.md, "Consequences": "the cause
    // is its `txn_id` and `parent_sequence`, as for `interest_adjusted`"); `null` is only for
    // scheduled postings (index, "Events").
    fn correct(&mut self, from: Date, booking: Date, cause: Uuid, out: &mut Vec<Expected>) {
        assert!(
            from >= self.base_day,
            "a value date before the model's first day"
        );
        let start = self.days.partition_point(|d| d.day < from);
        let before = self.days.split_off(start);
        for old in before {
            let end = rules::day_end(
                self.last_state(),
                old.day,
                self.external_on(old.day),
                self.opened_on,
            );
            for ((posting_type, new), (_, booked)) in
                end.amounts.each().into_iter().zip(old.amounts.each())
            {
                self.book(
                    booking,
                    Posting {
                        booking_date: booking,
                        value_date: old.day,
                        posting_type,
                        amount: new - booked,
                        adjustment: true,
                        txn_id: Some(cause),
                    },
                    out,
                );
            }
            self.days.push(end);
        }
    }

    fn last_state(&self) -> &State {
        self.days.last().map(|d| &d.after).unwrap_or(&self.base)
    }

    fn external_on(&self, day: Date) -> Decimal {
        self.externals.get(&day).copied().unwrap_or_default()
    }

    /// The positions now: postings summed, and the minimum as of the last closed day.
    // OPEN: after a back-valued posting the minimum is that of the closed days recomputed with it
    // (product, "Positions": "the lowest end-of-day balance so far in the current month"; business,
    // fee waiver "as known at this day-end, so including back-dated deposits booked by then").
    pub fn positions(&self) -> Positions {
        Positions {
            min_monthly_balance: self.last_state().min,
            ..self.positions.clone()
        }
    }

    pub fn postings(&self) -> &[Posting] {
        &self.postings
    }

    pub fn expected(&self, booking: Date) -> BTreeMap<Expected, u32> {
        self.expected.get(&booking).cloned().unwrap_or_default()
    }

    pub fn forget_through(&mut self, through: Date) {
        self.expected = self.expected.split_off(&rules::next_day(through));
    }

    pub fn flag(&mut self, day: Date) {
        assert_eq!(day, self.open_day, "an account is flagged on its open day");
        self.failed_day = Some(day);
    }

    /// Plan 10 spec, "Failures": at a midnight the account stays flagged, `day_end_failed` for
    /// the day just ended, `since` the first day not closed, booked on the sweep's date.
    pub fn announce(&mut self, run_date: Date) -> Expected {
        let since = self
            .failed_day
            .expect("announce: the account is not flagged");
        let day = run_date.yesterday().expect("a date within jiff's range");
        self.failed_through = Some(self.failed_through.map_or(day, |f| f.max(day)));
        self.announced = true;
        let event = Expected::DayEndFailed { day, since };
        self.record(run_date, event.clone());
        event
    }

    pub fn clear(&mut self) {
        self.failed_day = None;
        self.announced = false;
    }

    pub fn cancel(&mut self, txn_id: Uuid, booking: Date) -> Expected {
        let event = Expected::Rejected {
            txn_id,
            reason: Reason::CancelledByOperator,
        };
        self.record(booking, event.clone());
        event
    }

    pub fn state(&self) -> AccountState {
        AccountState {
            open_day: self.open_day,
            closed_through: self.closed_through,
            failed_through: self.failed_through,
            failed_day: self.failed_day,
        }
    }
}
