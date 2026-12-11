//! The fault schedule (spec, "Failures and repairs injected"): which faults happen on which
//! day, in what order, and the findings they make right.
//!
//! [`Schedule::from`] places the profile's faults from the profile and the generator alone, so
//! a run is repeatable: day F and cohorts A and B of the day-end failure, the two commands
//! answered `503 account_under_repair` on F + 1 (one resent after the repair, one abandoned),
//! the kills, and account X with the day of its rewrite. The driver runs
//! [`Schedule::steps`] in order each day; the faults themselves are the stack's
//! ([`Faults`]).
//!
//! The model knows no product in force: the poison threshold lives here, as a test device, and
//! the driver tells the model when an account is flagged, announced, repaired or cleared.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use jiff::ToSpan;
use jiff::civil::Date;
use rust_decimal::Decimal;
use uuid::Uuid;

pub use crate::stack::Faults;

use crate::generate::{self, AccountPlan, Generator, Kind, Planned, Side};
use crate::profile::Profile;
use crate::stack::product_path;
use crate::verify::{Allowed, Check, Rule};

/// The poisoned product's threshold, and the cohorts' deposit: 5,000,000,000.00. The poisoned
/// accrual divides by zero at or above it (spec, the fault table).
pub const POISON_DEPOSIT: Decimal = Decimal::from_parts(0x6A52_8800, 0x74, 0, false, 2);
/// The accrual of Everyday Savings version 2, as `products/everyday_savings.v2.json` has it.
const ACCRUAL: &str =
    "round(accountType.interest.get_fee(value_date, 0, max(0, account.balance)) / 365, 10)";
/// The poisoned accrual: the same, divided by zero once the balance reaches the threshold.
const POISONED_ACCRUAL: &str = "round(accountType.interest.get_fee(value_date, 0, \
     max(0, account.balance)) / 365 / (account.balance >= 5000000000 ? 0 : 1), 10)";
/// The poisoned product's file name, in the stack's products directory.
pub const POISONED_FILE: &str = "everyday_savings.v2.poisoned.json";

/// Accounts in cohort A (announced, repaired late) and cohort B (fixed before announced).
const COHORT_A: usize = 3;
const COHORT_B: usize = 2;
/// The amount of each of the two F + 1 deposits answered `account_under_repair`.
const PARKED_AMOUNT: Decimal = Decimal::from_parts(25_000, 0, 0, false, 2);
/// The stream tag of the commands the schedule places (the generator's are 1 to 4).
const TAG_FAULT: u64 = 5;

/// Writes the poisoned product into `dir`: Everyday Savings version 2 with its accrual divided
/// by `(account.balance >= 5000000000 ? 0 : 1)`, the same name, version and shape, another
/// fingerprint (spec, the fault table). Returns its path.
pub fn write_poisoned_product(dir: &Path) -> Result<PathBuf, String> {
    let source = product_path();
    let text =
        std::fs::read_to_string(&source).map_err(|e| format!("{}: {e}", source.display()))?;
    let quoted = format!("\"{ACCRUAL}\"");
    if text.matches(&quoted).count() != 1 {
        return Err(format!(
            "{}: the accrual {ACCRUAL} is not there exactly once",
            source.display()
        ));
    }
    let poisoned = text.replace(&quoted, &format!("\"{POISONED_ACCRUAL}\""));
    std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    let path = dir.join(POISONED_FILE);
    std::fs::write(&path, poisoned).map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(path)
}

/// An account the schedule uses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Member {
    pub number: u32,
    pub opening_txn: Uuid,
    pub transit: i32,
}

impl Member {
    fn of(p: &AccountPlan) -> Member {
        Member {
            number: p.number,
            opening_txn: p.opening_txn,
            transit: p.transit,
        }
    }
}

/// A command sent to a cohort A account on F + 1: answered `503 account_under_repair`, nothing
/// recorded (sync-posting spec, "The failure cohort").
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Parked {
    pub member: Member,
    pub command: Planned,
}

/// The day-end failure (spec, the first three rows of the fault table).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    /// Day F: the poisoned product is deployed, cohort A deposits the threshold.
    pub day: Date,
    pub cohort_a: Vec<Member>,
    pub cohort_b: Vec<Member>,
    /// Each cohort's deposit of [`POISON_DEPOSIT`], by account number: A's on F, B's on F + 2.
    pub deposits: BTreeMap<u32, Planned>,
    /// Resent with the same `txn_id` and body after the fix: decided and booked on F + 2,
    /// value-dated F + 1.
    pub retried: Parked,
    /// Abandoned: never resent, it has no event.
    pub cancelled: Parked,
}

impl Failure {
    /// F + 1: announced as failed at the midnight after F, and again at the next.
    pub fn second(&self) -> Date {
        self.day + 1.day()
    }

    /// F + 2: the day of the fix.
    pub fn repair(&self) -> Date {
        self.day + 2.days()
    }

    pub fn in_a(&self, number: u32) -> bool {
        self.cohort_a.iter().any(|m| m.number == number)
    }

    pub fn in_b(&self, number: u32) -> bool {
        self.cohort_b.iter().any(|m| m.number == number)
    }

    fn parked(&self) -> [&Parked; 2] {
        [&self.retried, &self.cancelled]
    }
}

/// The product a restart deploys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Product {
    Poisoned,
    Corrected,
}

/// What is killed and started again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kill {
    /// The ledger service, without a graceful shutdown.
    Ledger,
    /// Kafka Connect.
    Connect,
    /// A consumer: `readstore`, `gl`, `archiver` or `recon`.
    Consumer(&'static str),
}

/// When, during a day's intake, a kill happens.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum When {
    /// Once half the day's commands are sent.
    Halfway,
    /// Once every account has closed the day before: the consumers are then writing it.
    Closes,
}

/// One step of a day, in the order the driver runs them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Step {
    /// The clock moves to the day, 12:00 UTC.
    Clock,
    /// The service restarts (gracefully) with the product.
    RestartLedger(Product),
    /// Wait until every cohort A account's `day_end_failed` for the date is observed.
    WaitAnnounced(Date),
    /// Cohort B's deposits, and their outcome events.
    DepositCohortB,
    /// Wait for cohort A's late `day_closed` for F and F + 1.
    WaitLateClosed,
    /// Roll each cohort B account through the operator API.
    RollCohortB,
    /// Resend the cohort's `retried` command, answered `account_under_repair` on F + 1: it is
    /// decided now (its partner `cancelled` is abandoned).
    ResendRepaired,
    /// The openings and the day's commands; the kills happen meanwhile.
    Intake(Vec<(Kill, When)>),
    /// The barrier.
    Barrier,
    /// Account X's rewritten event onto `events`.
    Rewrite,
}

/// When each fault happens, and what it makes right.
#[derive(Clone, Debug, Default)]
pub struct Schedule {
    failure: Option<Failure>,
    kills: BTreeMap<Date, Vec<(Kill, When)>>,
    /// The day after whose barrier account X's event is rewritten, and X.
    rewrite: Option<(Date, Member)>,
}

/// A day near the directed cases: a month-end, the three days after it, and the 13th to the
/// 15th. Day F and the two days around it stay clear of them.
fn directed_near(d: Date) -> bool {
    d == d.last_of_month() || (1..=3).contains(&d.day()) || (13..=15).contains(&d.day())
}

fn days(first: Date, last: Date) -> Vec<Date> {
    first.series(1.day()).take_while(|d| *d <= last).collect()
}

impl Schedule {
    /// No fault.
    pub fn none() -> Schedule {
        Schedule::default()
    }

    /// The profile's faults, placed from the profile and its generator. A day-end failure the
    /// run has no room for (no day F fits, or too few free accounts for its cohorts) is an
    /// error: the run fails at its start, naming it, rather than run without it.
    pub fn from(profile: &Profile, generator: &Generator) -> Result<Schedule, String> {
        let faults = profile.faults;
        let (first, last) = (profile.first_day, profile.last_day);
        let plans = generator.accounts();
        let all = days(first, last);

        // the accounts the schedule may use: open from the first day, outside every directed
        // case, and not the first two (the tests' lost answer and unanswered opening)
        let directed: BTreeSet<u32> = all
            .iter()
            .flat_map(|d| generator.directed(*d))
            .map(|d| d.account)
            .collect();
        let mut free: BTreeMap<i32, Vec<&AccountPlan>> = BTreeMap::new();
        for p in plans.iter().filter(|p| {
            p.open_day == first
                && p.number >= 2
                && !generator.is_reserved(p.number)
                && !directed.contains(&p.number)
        }) {
            free.entry(p.transit).or_default().push(p);
        }
        // round-robin over the transits, so a cohort spans them
        let mut take = |n: usize| -> Vec<Member> {
            let mut out = Vec::new();
            while out.len() < n {
                let before = out.len();
                for list in free.values_mut() {
                    if out.len() < n && !list.is_empty() {
                        out.push(Member::of(list.remove(0)));
                    }
                }
                if out.len() == before {
                    break;
                }
            }
            out
        };

        let mut schedule = Schedule::none();
        let mut busy: BTreeSet<Date> = BTreeSet::new();

        if faults.day_end_failure {
            // F: from the third day, F + 3 within the run, F − 1 to F + 3 clear of the
            // directed cases when the run allows
            let fits = |d: &Date| *d >= first + 2.days() && *d + 3.days() <= last;
            let f = all
                .iter()
                .copied()
                .filter(fits)
                .find(|d| (-1..=3).all(|k| !directed_near(*d + k.days())))
                .or_else(|| all.iter().copied().find(fits));
            let a = take(COHORT_A);
            let b = take(COHORT_B);
            let Some(f) = f else {
                return Err(format!(
                    "the day-end failure does not fit {first}..={last}: day F needs two days \
                     before it and F + 3 within the run"
                ));
            };
            if a.len() < 2 || b.is_empty() {
                return Err(format!(
                    "the day-end failure: cohort A has {} accounts (2 at least) and cohort B {} \
                     (1 at least) of those open from the first day outside the directed cases",
                    a.len(),
                    b.len()
                ));
            }
            {
                let seed = profile.seed;
                let mut deposits = BTreeMap::new();
                for (m, day) in a
                    .iter()
                    .map(|m| (m, f))
                    .chain(b.iter().map(|m| (m, f + 2.days())))
                {
                    deposits.insert(
                        m.number,
                        Planned {
                            kind: Kind::Ordinary,
                            txn_id: generate::placed_txn(seed, TAG_FAULT, m.number, day, 0),
                            side: Side::Deposit,
                            amount: POISON_DEPOSIT,
                            value_date: day,
                        },
                    );
                }
                let parked = |m: Member| {
                    let day = f + 1.day();
                    Parked {
                        member: m,
                        command: Planned {
                            kind: Kind::Ordinary,
                            txn_id: generate::placed_txn(seed, TAG_FAULT, m.number, day, 1),
                            side: Side::Deposit,
                            amount: PARKED_AMOUNT,
                            value_date: day,
                        },
                    }
                };
                schedule.failure = Some(Failure {
                    day: f,
                    retried: parked(a[0]),
                    cancelled: parked(a[1]),
                    cohort_a: a,
                    cohort_b: b,
                    deposits,
                });
                busy.extend((-1..=3).map(|k| f + k.days()));
            }
        }

        if faults.service_kill {
            // the busiest day: the most commands, openings and their deposits included
            let count = |d: Date| -> usize {
                let opening = plans.iter().filter(|p| p.open_day == d).count();
                let directed: usize = generator.directed(d).iter().map(|x| x.commands.len()).sum();
                let random: usize = plans
                    .iter()
                    .filter(|p| p.open_day <= d)
                    .map(|p| generator.day(p.number, d).len())
                    .sum();
                2 * opening + directed + random
            };
            let busiest = all
                .iter()
                .copied()
                .filter(|d| !busy.contains(d))
                .max_by_key(|d| (count(*d), std::cmp::Reverse(*d)));
            if let Some(d) = busiest {
                schedule.kill(d, Kill::Ledger, When::Halfway);
                busy.insert(d);
            }
        }

        // the other faults on evenly spaced days of those left: not the first or last day,
        // nor around F, nor the busiest
        let mut placed: Vec<(Kill, When)> = Vec::new();
        if faults.connect_kill {
            placed.push((Kill::Connect, When::Halfway));
        }
        if faults.consumer_kills {
            placed.push((Kill::Consumer("readstore"), When::Halfway));
            placed.push((Kill::Consumer("gl"), When::Closes));
            placed.push((Kill::Consumer("archiver"), When::Halfway));
            placed.push((Kill::Consumer("recon"), When::Closes));
        }
        let slots = placed.len() + usize::from(faults.rewritten_event);
        let left: Vec<Date> = all
            .iter()
            .copied()
            .filter(|d| *d > first && *d < last && !busy.contains(d))
            .collect();
        if slots > 0 && !left.is_empty() {
            let at = |i: usize| left[((i + 1) * left.len() / (slots + 1)).min(left.len() - 1)];
            for (i, (kill, when)) in placed.into_iter().enumerate() {
                schedule.kill(at(i), kill, when);
            }
            if faults.rewritten_event
                && let Some(x) = take(1).pop()
            {
                schedule.rewrite = Some((at(slots - 1), x));
            }
        }
        Ok(schedule)
    }

    fn kill(&mut self, day: Date, kill: Kill, when: When) {
        self.kills.entry(day).or_default().push((kill, when));
    }

    /// The day-end failure, if the profile has it.
    pub fn failure(&self) -> Option<&Failure> {
        self.failure.as_ref()
    }

    /// The day after whose barrier account X's event is rewritten, and X.
    pub fn rewrite(&self) -> Option<(Date, Member)> {
        self.rewrite
    }

    /// The kills, by day.
    pub fn kills(&self) -> &BTreeMap<Date, Vec<(Kill, When)>> {
        &self.kills
    }

    /// The day's steps, in order (spec, "The clock and the day barrier"; on F + 2, "The order
    /// on F + 2").
    pub fn steps(&self, day: Date) -> Vec<Step> {
        let mut steps = vec![Step::Clock];
        if let Some(f) = &self.failure {
            if day == f.day {
                steps.push(Step::RestartLedger(Product::Poisoned));
            } else if day == f.repair() {
                steps.extend([
                    Step::WaitAnnounced(f.second()),
                    Step::DepositCohortB,
                    Step::RestartLedger(Product::Corrected),
                    Step::WaitLateClosed,
                    Step::RollCohortB,
                    Step::ResendRepaired,
                ]);
            }
        }
        steps.push(Step::Intake(
            self.kills.get(&day).cloned().unwrap_or_default(),
        ));
        steps.push(Step::Barrier);
        if self.rewrite.is_some_and(|(d, _)| d == day) {
            steps.push(Step::Rewrite);
        }
        steps
    }

    /// Account `number`'s commands on `day`, given the generator's (directed ones included):
    /// on F, cohort A's deposit of the threshold comes last; on F + 1 cohort A receives only the
    /// two commands answered `account_under_repair` (spec, "No commands for cohort A"), and on
    /// F + 2 its commands are sent after its repair ([`Schedule::steps`]). Cohort B's deposit is a step of its own
    /// ([`Step::DepositCohortB`]).
    pub fn commands(&self, day: Date, number: u32, mut planned: Vec<Planned>) -> Vec<Planned> {
        let Some(f) = &self.failure else {
            return planned;
        };
        if !f.in_a(number) {
            return planned;
        }
        if day == f.day {
            planned.push(f.deposits[&number].clone());
            planned
        } else if day == f.second() {
            f.parked()
                .into_iter()
                .filter(|p| p.member.number == number)
                .map(|p| p.command.clone())
                .collect()
        } else {
            planned
        }
    }

    /// The accounts flagged once their commands on `day` have run (cohort A on F), with the
    /// deposit that flags each.
    pub fn flagged_after(&self, day: Date) -> Vec<(Member, Uuid)> {
        match &self.failure {
            Some(f) if f.day == day => f
                .cohort_a
                .iter()
                .map(|m| (*m, f.deposits[&m.number].txn_id))
                .collect(),
            _ => vec![],
        }
    }

    /// The findings the schedule makes right, and requires nowhere (spec, "Expected findings"):
    /// cohort A in the GL's `accounts_failed` on F and F + 1. Reconciliation's checks hold no
    /// allowance: a lasting discrepancy is never allowed, and an account the schedule touched may
    /// be in `not_comparable` ([`touched_accounts`]). The rewrite's one audit finding is added by
    /// the driver once it knows the version it rewrote.
    pub fn allowed(&self) -> Allowed {
        let mut allowed = Allowed::none();
        if let Some(f) = &self.failure {
            let days = [f.day, f.second()];
            for m in &f.cohort_a {
                allowed.add(
                    Rule::new(Check::V7)
                        .opened_by(m.opening_txn)
                        .on(days)
                        .detail("in accounts_failed"),
                );
            }
        }
        allowed
    }

    /// The opening `txn_id`s of the accounts a fault touches: the day-end failure's cohorts A
    /// and B, the parked accounts and the rewritten account X, from the same fields as
    /// [`Schedule::allowed`]. Kills touch no account: they cause only duplicates.
    pub fn touched(&self) -> BTreeSet<Uuid> {
        let mut out = BTreeSet::new();
        if let Some(f) = &self.failure {
            out.extend(f.cohort_a.iter().map(|m| m.opening_txn));
            out.extend(f.cohort_b.iter().map(|m| m.opening_txn));
            out.extend(f.parked().iter().map(|p| p.member.opening_txn));
        }
        if let Some((_, x)) = self.rewrite {
            out.insert(x.opening_txn);
        }
        out
    }
}

/// The ledger's ids of the accounts a fault of `schedule` touches ([`Schedule::touched`]), by
/// `ids` (opening `txn_id` to the ledger's id); an account the ledger never opened is left out.
/// Only these may be in a read-store check's `not_comparable` (V9).
pub fn touched_accounts(schedule: &Schedule, ids: &BTreeMap<Uuid, i64>) -> BTreeSet<i64> {
    schedule
        .touched()
        .iter()
        .filter_map(|t| ids.get(t).copied())
        .collect()
}
