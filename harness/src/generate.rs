//! The deterministic workload (spec, "The workload"): accounts, each day's commands and the
//! directed cases, all derived from the seed.
//!
//! Every stream is keyed by a hash of `(seed, tag, account number, day)`, so any account's
//! commands for any day can be regenerated alone, in any order and in parallel, and the
//! generator holds no random state.

use std::collections::{BTreeMap, HashMap, HashSet};

use jiff::ToSpan;
use jiff::civil::Date;
use rand_chacha::ChaCha8Rng;
use rand_chacha::rand_core::{RngCore, SeedableRng};
use rust_decimal::Decimal;
use uuid::{Builder, Uuid};

use crate::profile::{Intake, Profile};

/// The largest ordinary command, 10,000.00. With the commands per day and the days of a run it
/// keeps every ordinary account far below the poison threshold of 5,000,000,000.00.
pub const AMOUNT_CAP: Decimal = Decimal::from_parts(1_000_000, 0, 0, false, 2);
const AMOUNT_CAP_CENTS: i64 = 1_000_000;
/// The largest opening deposit, 100,000.00.
pub const OPENING_CAP: Decimal = Decimal::from_parts(10_000_000, 0, 0, false, 2);
/// A withdrawal that certainly exceeds any ordinary balance: 4,000,000,000.00, which
/// `Generator::max_ordinary_balance` stays under for every profile.
pub const CERTAIN_OVERDRAFT: Decimal = Decimal::from_parts(0x21DB_A000, 0x5D, 0, false, 2);
/// The share of the mix that is deposits.
pub const DEPOSIT_SHARE: f64 = 0.6;

// Shares of the draws (spec, "Value dates", "Rejections", "HTTP-level cases"). Each draw is one
// kind; the shared head comes first, then the side's own tail.
const UNKNOWN_ACCOUNT: f64 = 0.0005;
const MALFORMED: f64 = 0.0005;
const DUPLICATE: f64 = 0.005;
const CONFLICT: f64 = 0.0005;
const OUT_OF_WINDOW: f64 = 0.002;
const BACK_VALUED_DEPOSIT: f64 = 0.01;
const BACK_VALUED_WITHDRAWAL: f64 = 0.005;
const CERTAIN_OVERDRAFT_SHARE: f64 = 0.01;

const TAG_ACCOUNT: u64 = 1;
const TAG_DAY: u64 = 2;
const TAG_DIRECTED: u64 = 3;
const TAG_SAMPLE: u64 = 4;
const TAG_SHARE: u64 = 6; // faults.rs has TAG_FAULT = 5

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Side {
    Deposit,
    Withdrawal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Kind {
    Ordinary,
    BackValued,
    /// A value date the platform rejects (`invalid_value_date`).
    OutOfWindow,
    /// A withdrawal larger than any balance (`insufficient_funds`).
    CertainOverdraft,
    /// Sent twice with the same `txn_id` and body.
    Duplicate,
    /// The same `txn_id` as the command just before it, another amount: sent only after that
    /// command's outcome has been observed (`409`).
    ConflictAfterOutcome,
    /// The driver sends a body that does not parse (`400`); side, amount and value date are
    /// not meaningful.
    Malformed,
    /// The driver sends the command to an account id that does not exist (`404`).
    UnknownAccount,
}

/// One planned command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Planned {
    pub kind: Kind,
    pub txn_id: Uuid,
    pub side: Side,
    pub amount: Decimal,
    pub value_date: Date,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountPlan {
    pub number: u32,
    pub opening_txn: Uuid,
    pub transit: i32,
    pub open_day: Date,
    pub opening_deposit: Decimal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Case {
    /// A deposit sent 1 to 3 days after a month-end, value-dated the month-end.
    BackDatedAcrossMonthEnd,
    /// A deposit, then a back-valued withdrawal larger than the balance on its value day: an
    /// earlier day goes negative. On the day after a month-end it makes that month-end's
    /// balance negative. The account is reserved: the random mix never touches it.
    NegativeBackValuedWithdrawal,
    /// An account that opens the day before a month-end (no command: the opening is in
    /// `Generator::accounts`).
    OpenedBeforeMonthEnd,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Directed {
    pub case: Case,
    pub day: Date,
    pub account: u32,
    pub commands: Vec<Planned>,
}

pub struct Generator {
    seed: u64,
    commands_per_day: u32,
    first_day: Date,
    last_day: Date,
    profile: Profile,
    plans: Vec<AccountPlan>,
    reserved: HashSet<u32>,
    directed: BTreeMap<Date, Vec<Directed>>,
    /// A staircase's stair day (plan 13), and its draws.
    stair_day: Option<Date>,
    stair_total: u64,
    /// Each eligible account's index among them, in account order (open on or before the stair
    /// day, not reserved).
    stair_index: HashMap<u32, u32>,
    /// Mixed intake: the stair day's batch accounts (eligible as the stair's are, in the batch set).
    stair_batch: u32,
}

impl Generator {
    pub fn new(profile: &Profile) -> Generator {
        let seed = profile.seed;
        let (first, last) = (profile.first_day, profile.last_day);
        let transit_ids: Vec<i32> = profile.transits.iter().map(|t| t.0).collect();

        let month_ends: Vec<Date> = day_range(first, last)
            .filter(|d| *d == d.last_of_month())
            .collect();
        // an account opened the day before a month-end, when that day is a later day
        let eves: Vec<Date> = month_ends
            .iter()
            .map(|m| *m - 1.day())
            .filter(|e| *e > first)
            .collect();

        let n = profile.accounts;
        let later_n = ((n as f64 * profile.later_share).round() as u32)
            .max(eves.len() as u32)
            .min(n);
        let first_n = n - later_n;
        let spread_days = (last - first).get_days();

        let mut plans = Vec::with_capacity(n as usize);
        for number in 0..n {
            let mut rng = stream(seed, TAG_ACCOUNT, number as u64, 0);
            let transit = transit_ids[(rng.next_u64() % transit_ids.len() as u64) as usize];
            let open_day = if number < first_n {
                first
            } else {
                let i = (number - first_n) as usize;
                match eves.get(i) {
                    Some(eve) => *eve,
                    // spread over the run, leaving its first and last day
                    None if spread_days >= 3 => {
                        first + (1 + (rng.next_u64() % (spread_days as u64 - 1)) as i32).days()
                    }
                    None => first,
                }
            };
            let opening_deposit = opening_deposit(&mut rng);
            let opening_txn = txn_id(&mut rng, open_day, 0);
            plans.push(AccountPlan {
                number,
                opening_txn,
                transit,
                open_day,
                opening_deposit,
            });
        }

        // The directed cases.
        let mut directed: BTreeMap<Date, Vec<Directed>> = BTreeMap::new();
        let mut reserved = HashSet::new();

        // negative back-valued withdrawals: the day after each month-end, and mid-month
        // (the 15th) when the days around it allow, whether or not the day carries random commands
        let mut negative_days: Vec<(Date, Date)> = Vec::new(); // (day, value date)
        let mut months: Vec<Date> = Vec::new();
        for d in day_range(first, last) {
            let m = d.first_of_month();
            if months.last() != Some(&m) {
                months.push(m);
            }
        }
        let mut cases: Vec<(Date, Date)> = Vec::new();
        for m in &month_ends {
            let day = *m + 1.day();
            if day <= last {
                cases.push((day, *m));
            }
        }
        for m in &months {
            let day = m.with().day(15).build().expect("the 15th exists");
            if day - 2.days() >= first && day <= last {
                cases.push((day, day - 2.days()));
            }
        }
        cases.sort();
        negative_days.extend(cases);
        for (i, (day, value)) in negative_days.iter().enumerate() {
            if first_n as usize <= i {
                break; // far too few accounts for the profile; the rest are skipped
            }
            let account = first_n - 1 - i as u32;
            reserved.insert(account);
            let plan = &plans[account as usize];
            let mut rng = stream(seed, TAG_DIRECTED, day_key(*day), account as u64);
            let amount = plan.opening_deposit + Decimal::new(1_000 * 100, 2);
            let deposit = Planned {
                kind: Kind::Ordinary,
                txn_id: txn_id(&mut rng, *day, 0),
                side: Side::Deposit,
                amount,
                value_date: *day,
            };
            let withdrawal = Planned {
                kind: Kind::BackValued,
                txn_id: txn_id(&mut rng, *day, 1),
                side: Side::Withdrawal,
                amount,
                value_date: *value,
            };
            directed.entry(*day).or_default().push(Directed {
                case: Case::NegativeBackValuedWithdrawal,
                day: *day,
                account,
                commands: vec![deposit, withdrawal],
            });
        }

        // back-dated deposits across each month-end, on the first 3 days after it
        let ordinary_first = first_n.saturating_sub(reserved.len() as u32).max(1);
        for m in month_ends.iter().filter(|m| **m < last) {
            for k in 1..=3 {
                let day = *m + k.days();
                if day > last {
                    continue;
                }
                let mut rng = stream(seed, TAG_DIRECTED, day_key(day), u64::MAX);
                let account = (rng.next_u64() % ordinary_first as u64) as u32;
                let cents = 100 * 100 + (rng.next_u64() % 90_000) as i64;
                directed.entry(day).or_default().push(Directed {
                    case: Case::BackDatedAcrossMonthEnd,
                    day,
                    account,
                    commands: vec![Planned {
                        kind: Kind::BackValued,
                        txn_id: txn_id(&mut rng, day, 0),
                        side: Side::Deposit,
                        amount: Decimal::new(cents, 2),
                        value_date: *m,
                    }],
                });
            }
        }

        // accounts opened the day before a month-end
        for (i, eve) in eves.iter().enumerate() {
            let account = first_n + i as u32;
            directed.entry(*eve).or_default().push(Directed {
                case: Case::OpenedBeforeMonthEnd,
                day: *eve,
                account,
                commands: vec![],
            });
        }

        // the stair's draws are spread over its eligible accounts, in account order
        let stair_day = profile.stair_day();
        let stair_total = match profile.load {
            crate::profile::Load::Staircase(p) => p.total(),
            _ => 0,
        };
        let mut stair_index = HashMap::new();
        let mut stair_batch = 0;
        if let Some(stair) = stair_day {
            for a in plans
                .iter()
                .filter(|a| a.open_day <= stair && !reserved.contains(&a.number))
            {
                if is_online(profile, a.number) {
                    stair_index.insert(a.number, stair_index.len() as u32);
                } else {
                    stair_batch += 1;
                }
            }
        }

        Generator {
            seed,
            commands_per_day: profile.commands_per_day,
            first_day: first,
            last_day: last,
            profile: profile.clone(),
            plans,
            reserved,
            directed,
            stair_day,
            stair_total,
            stair_index,
            stair_batch,
        }
    }

    pub fn accounts(&self) -> Vec<AccountPlan> {
        self.plans.clone()
    }

    /// Does `day` carry the random mix?
    pub fn has_commands(&self, day: Date) -> bool {
        self.profile.has_commands(day)
    }

    /// Is the account kept out of the random mix (a directed negative-day account)?
    pub fn is_reserved(&self, account: u32) -> bool {
        self.reserved.contains(&account)
    }

    /// A staircase's eligible accounts: open on or before its stair day, and not reserved
    /// (0 for any other load). The stair's draws are spread over them.
    pub fn stair_eligible(&self) -> u32 {
        self.stair_index.len() as u32
    }

    /// Mixed intake: whether `account` posts online ([`is_online`]).
    pub fn is_online(&self, account: u32) -> bool {
        is_online(&self.profile, account)
    }

    /// Mixed intake: the stair day's batch accounts, each drawing `commands_per_day`; 0 on any
    /// other intake.
    pub fn stair_batch_accounts(&self) -> u32 {
        self.stair_batch
    }

    /// The account's draws of the random mix on `day`: on a staircase's stair day its share of
    /// the stair's `total` (`total / n`, one more for the first `total % n` eligible accounts),
    /// on another command day `commands_per_day`; 0 before its opening, on a day without
    /// commands, or for a reserved account.
    pub fn draws_on(&self, account: u32, day: Date) -> u32 {
        let Some(plan) = self.plans.get(account as usize) else {
            return 0;
        };
        if day < plan.open_day
            || day > self.last_day
            || !self.has_commands(day)
            || self.reserved.contains(&account)
        {
            return 0;
        }
        if self.stair_day == Some(day) {
            return match self.stair_index.get(&account) {
                Some(k) => {
                    let n = self.stair_index.len() as u64;
                    (self.stair_total / n + u64::from((*k as u64) < self.stair_total % n)) as u32
                }
                // mixed intake: a batch account draws `commands_per_day` on the stair day
                None if !self.is_online(account) => self.commands_per_day,
                None => 0,
            };
        }
        self.commands_per_day
    }

    /// The most draws any account gets on `day` (a command day).
    fn most_draws_on(&self, day: Date) -> u64 {
        if self.stair_day == Some(day) {
            let n = self.stair_index.len() as u64;
            let stair = if n == 0 {
                0
            } else {
                self.stair_total.div_ceil(n)
            };
            let batch = if self.stair_batch > 0 {
                self.commands_per_day as u64
            } else {
                0
            };
            stair.max(batch)
        } else {
            self.commands_per_day as u64
        }
    }

    /// The account's random commands on `day`, in the order they are sent: none before its
    /// opening, on a day without commands, or for a reserved account.
    pub fn day(&self, account: u32, day: Date) -> Vec<Planned> {
        let draws = self.draws_on(account, day);
        if draws == 0 {
            return vec![];
        }
        let plan = &self.plans[account as usize];
        let mut rng = stream(self.seed, TAG_DAY, account as u64, day_key(day));
        let mut out = Vec::with_capacity(draws as usize + 1);
        let mut seq = 0;
        for _ in 0..draws {
            draw(&mut rng, day, plan.open_day, &mut seq, &mut out);
        }
        out
    }

    /// The directed cases placed on `day`.
    pub fn directed(&self, day: Date) -> Vec<Directed> {
        self.directed.get(&day).cloned().unwrap_or_default()
    }

    /// `n` draws for an account that opened 30 days ago, from stream `stream_id`: what the
    /// share tests count.
    pub fn sample(&self, stream_id: u64, n: usize) -> Vec<Planned> {
        let mut rng = stream(self.seed, TAG_SAMPLE, stream_id, 0);
        let day = self.first_day + 30.days();
        let open = self.first_day;
        let mut out = Vec::with_capacity(n + n / 100);
        let mut seq = 0;
        for _ in 0..n {
            draw(&mut rng, day, open, &mut seq, &mut out);
        }
        out
    }

    /// An upper bound on any ordinary account's balance over the run: the opening cap, the
    /// amount cap times every command it could receive (each command day's largest
    /// per-account draws), and the directed deposits.
    pub fn max_ordinary_balance(&self) -> Decimal {
        let draws: u64 = day_range(self.first_day, self.last_day)
            .filter(|d| self.has_commands(*d))
            .map(|d| self.most_draws_on(d))
            .sum();
        let commands =
            draws as i64 + 3 * self.directed.values().map(|v| v.len() as i64).sum::<i64>();
        OPENING_CAP
            + Decimal::new(AMOUNT_CAP_CENTS * commands, 2)
            + OPENING_CAP
            + Decimal::new(1_000 * 100, 2)
    }
}

fn day_range(first: Date, last: Date) -> impl Iterator<Item = Date> {
    let mut d = first;
    std::iter::from_fn(move || {
        if d > last {
            return None;
        }
        let cur = d;
        d += 1.day();
        Some(cur)
    })
}

fn day_key(d: Date) -> u64 {
    d.year() as u64 * 10_000 + d.month() as u64 * 100 + d.day() as u64
}

fn splitmix(x: &mut u64) -> u64 {
    *x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Mixed intake (spec, "Mixed measurement"): whether `account` posts online, a seeded draw below
/// `online_share`, fixed for the run. On any other intake every account is online.
pub fn is_online(profile: &Profile, account: u32) -> bool {
    profile.intake != Intake::Mixed
        || unit(&mut stream(profile.seed, TAG_SHARE, account as u64, 0)) < profile.online_share
}

/// A `txn_id` for a command the fault schedule places (its tag apart from the generator's):
/// deterministic in `(seed, tag, account, day, seq)`, a UUIDv7 like the generator's.
pub(crate) fn placed_txn(seed: u64, tag: u64, account: u32, day: Date, seq: u32) -> Uuid {
    let mut rng = stream(seed, tag, account as u64, day_key(day));
    txn_id(&mut rng, day, seq)
}

/// A ChaCha stream keyed by a hash of `(seed, tag, a, b)`.
fn stream(seed: u64, tag: u64, a: u64, b: u64) -> ChaCha8Rng {
    let mut state = seed;
    for v in [tag, a, b] {
        state ^= v.wrapping_mul(0xD6E8_FEB8_6659_FD93);
        let mut s = state;
        state = splitmix(&mut s);
    }
    let mut key = [0u8; 32];
    for chunk in key.chunks_mut(8) {
        chunk.copy_from_slice(&splitmix(&mut state).to_le_bytes());
    }
    ChaCha8Rng::from_seed(key)
}

fn unit(rng: &mut ChaCha8Rng) -> f64 {
    (rng.next_u64() >> 11) as f64 / (1u64 << 53) as f64
}

/// A UUIDv7 whose time is the simulated day (12:00 UTC, the clock's time) plus the sequence in
/// milliseconds, with random bits from the stream.
fn txn_id(rng: &mut ChaCha8Rng, day: Date, seq: u32) -> Uuid {
    let noon = day
        .at(12, 0, 0, 0)
        .in_tz("UTC")
        .expect("UTC exists")
        .timestamp()
        .as_millisecond() as u64;
    let mut bytes = [0u8; 10];
    rng.fill_bytes(&mut bytes);
    Builder::from_unix_timestamp_millis(noon + seq as u64, &bytes).into_uuid()
}

/// A log-normal amount (median 50.00), in cents, capped at `AMOUNT_CAP` and at least 0.01.
fn amount(rng: &mut ChaCha8Rng) -> Decimal {
    let (u1, u2) = (1.0 - unit(rng), unit(rng));
    let z = (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos();
    let cents = ((3.9 + z).exp() * 100.0).round() as i64;
    Decimal::new(cents.clamp(1, AMOUNT_CAP_CENTS), 2)
}

/// Opening deposits from bands: 50% 100 to 1,000; 35% 1,000 to 10,000; 15% 10,000 to 100,000.
fn opening_deposit(rng: &mut ChaCha8Rng) -> Decimal {
    let band = unit(rng);
    let (lo, hi) = if band < 0.50 {
        (100 * 100, 1_000 * 100)
    } else if band < 0.85 {
        (1_000 * 100, 10_000 * 100)
    } else {
        (10_000 * 100, 100_000 * 100)
    };
    Decimal::new(lo + (rng.next_u64() % (hi - lo + 1) as u64) as i64, 2)
}

/// One draw: a command, plus a conflicting copy of it after it when the draw is a conflict.
fn draw(rng: &mut ChaCha8Rng, day: Date, open_day: Date, seq: &mut u32, out: &mut Vec<Planned>) {
    // every random value is drawn up front, so the stream's position never depends on the kind
    let is_deposit = unit(rng) < DEPOSIT_SHARE;
    let u = unit(rng);
    let amt = amount(rng);
    let id = txn_id(rng, day, *seq);
    let back = 1 + (rng.next_u64() % 5) as i32;
    let oow = rng.next_u64() % 8;
    *seq += 1;

    let side = if is_deposit {
        Side::Deposit
    } else {
        Side::Withdrawal
    };
    let age = (day - open_day).get_days();
    let mut c = Planned {
        kind: Kind::Ordinary,
        txn_id: id,
        side,
        amount: amt,
        value_date: day,
    };

    let mut edge = UNKNOWN_ACCOUNT;
    if u < edge {
        c.kind = Kind::UnknownAccount;
    } else if u < {
        edge += MALFORMED;
        edge
    } {
        c.kind = Kind::Malformed;
    } else if u < {
        edge += DUPLICATE;
        edge
    } {
        c.kind = Kind::Duplicate;
    } else if u < {
        edge += CONFLICT;
        edge
    } {
        out.push(c.clone());
        c.kind = Kind::ConflictAfterOutcome;
        c.amount += Decimal::ONE;
    } else if u < {
        edge += OUT_OF_WINDOW;
        edge
    } {
        c.kind = Kind::OutOfWindow;
        // more than 5 days back (6 to 9), or a day ahead (1 to 3)
        c.value_date = if oow < 4 {
            day - (6 + oow as i32).days()
        } else {
            day + (oow as i32 - 3).days()
        };
    } else if is_deposit {
        if u < edge + BACK_VALUED_DEPOSIT && age >= 1 {
            c.kind = Kind::BackValued;
            c.value_date = day - back.min(age).days();
        }
    } else if u < edge + BACK_VALUED_WITHDRAWAL && age >= 1 {
        c.kind = Kind::BackValued;
        c.value_date = day - back.min(age).days();
    } else if u >= edge + BACK_VALUED_WITHDRAWAL
        && u < edge + BACK_VALUED_WITHDRAWAL + CERTAIN_OVERDRAFT_SHARE
    {
        c.kind = Kind::CertainOverdraft;
        c.amount = CERTAIN_OVERDRAFT;
    }
    out.push(c);
}
