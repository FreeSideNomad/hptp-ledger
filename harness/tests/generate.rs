use harness::control::{Overrides, WorkerShape};
use harness::generate::{AMOUNT_CAP, Case, DEPOSIT_SHARE, Generator, Kind, Planned, Side};
use harness::profile::{Load, Profile};
use harness::stair::StairPlan;
use jiff::ToSpan;
use jiff::civil::Date;
use rust_decimal::Decimal;
use std::collections::BTreeMap;

fn load(name: &str) -> Profile {
    Profile::load(format!(
        "{}/profiles/{name}.toml",
        env!("CARGO_MANIFEST_DIR")
    ))
    .unwrap()
}

fn days(p: &Profile) -> Vec<Date> {
    let mut d = p.first_day;
    let mut v = vec![];
    while d <= p.last_day {
        v.push(d);
        d = d.checked_add(1.day()).unwrap();
    }
    v
}

#[test]
fn the_same_seed_gives_the_same_commands_in_any_order_and_in_parallel() {
    let p = load("ci");
    let g = Generator::new(&p);
    let all_days = days(&p);
    let cells: Vec<(u32, Date)> = (0..40u32)
        .flat_map(|a| all_days.iter().take(8).map(move |&d| (a, d)))
        .collect();
    let forward: Vec<Vec<Planned>> = cells.iter().map(|&(a, d)| g.day(a, d)).collect();
    assert!(forward.iter().any(|v| !v.is_empty()));

    // another generator, reverse order
    let g2 = Generator::new(&p);
    let mut reverse: Vec<Vec<Planned>> = cells.iter().rev().map(|&(a, d)| g2.day(a, d)).collect();
    reverse.reverse();
    assert_eq!(forward, reverse);

    // in parallel, four threads taking strided cells
    let g3 = Generator::new(&p);
    let mut parallel: Vec<Option<Vec<Planned>>> = vec![None; cells.len()];
    std::thread::scope(|s| {
        let handles: Vec<_> = (0..4)
            .map(|t| {
                let (g3, cells) = (&g3, &cells);
                s.spawn(move || {
                    (t..cells.len())
                        .step_by(4)
                        .rev()
                        .map(|i| (i, g3.day(cells[i].0, cells[i].1)))
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        for h in handles {
            for (i, v) in h.join().unwrap() {
                parallel[i] = Some(v);
            }
        }
    });
    let parallel: Vec<Vec<Planned>> = parallel.into_iter().map(Option::unwrap).collect();
    assert_eq!(forward, parallel);
    assert_eq!(g.accounts(), g2.accounts());
}

#[test]
fn a_different_seed_gives_different_commands() {
    let p = load("ci");
    let mut q = p.clone();
    q.seed += 1;
    let (a, b) = (Generator::new(&p), Generator::new(&q));
    assert_ne!(a.accounts(), b.accounts());
    let d = p.first_day.checked_add(5.days()).unwrap();
    let differing = (0..50u32).filter(|&n| a.day(n, d) != b.day(n, d)).count();
    assert!(differing >= 49, "only {differing} of 50 differ");
}

#[test]
fn each_account_has_a_transit_an_opening_deposit_and_a_day() {
    let p = load("ci");
    let g = Generator::new(&p);
    let plans = g.accounts();
    assert_eq!(plans.len(), 200);
    let later: Vec<_> = plans.iter().filter(|a| a.open_day > p.first_day).collect();
    assert_eq!(later.len(), 10, "5% open on later days");
    let ids: std::collections::BTreeSet<_> = plans.iter().map(|a| a.opening_txn).collect();
    assert_eq!(ids.len(), 200, "opening txn ids are distinct");
    for (i, a) in plans.iter().enumerate() {
        assert_eq!(a.number as usize, i);
        assert!(p.transits.iter().any(|(t, _)| *t == a.transit));
        assert!(a.opening_deposit >= Decimal::new(100 * 100, 2));
        assert!(a.open_day >= p.first_day && a.open_day <= p.last_day);
    }
    // both transits are used
    for (t, _) in &p.transits {
        assert!(plans.iter().any(|a| a.transit == *t));
    }
    // later accounts are spread over several days
    let distinct: std::collections::BTreeSet<_> = later.iter().map(|a| a.open_day).collect();
    assert!(distinct.len() >= 4);
    // no commands before opening
    let a = later[0];
    let before = a.open_day.checked_sub(1.day()).unwrap();
    assert!(g.day(a.number, before).is_empty());
}

#[test]
fn the_shares_are_within_four_standard_deviations_of_the_binomial_mean() {
    let p = load("ci");
    let g = Generator::new(&p);
    let n = 1_000_000usize;
    let sample = g.sample(0, n);
    let mut count: BTreeMap<Kind, f64> = BTreeMap::new();
    for c in &sample {
        *count.entry(c.kind).or_default() += 1.0;
    }
    let pd = DEPOSIT_SHARE;
    let expect = [
        (Kind::BackValued, pd * 0.01 + (1.0 - pd) * 0.005),
        (Kind::OutOfWindow, 0.002),
        (Kind::CertainOverdraft, (1.0 - pd) * 0.01),
        (Kind::Duplicate, 0.005),
        (Kind::ConflictAfterOutcome, 0.0005),
        (Kind::Malformed, 0.0005),
        (Kind::UnknownAccount, 0.0005),
    ];
    for (kind, share) in expect {
        let mean = n as f64 * share;
        let sd = (n as f64 * share * (1.0 - share)).sqrt();
        let got = count.get(&kind).copied().unwrap_or(0.0);
        assert!(
            (got - mean).abs() <= 4.0 * sd,
            "{kind:?}: {got} outside {mean} +- 4*{sd}"
        );
    }
    // withdrawals are drawn from the mix
    let withdrawals = sample.iter().filter(|c| c.side == Side::Withdrawal).count() as f64;
    let mean = n as f64 * (1.0 - pd);
    let sd = (n as f64 * pd * (1.0 - pd)).sqrt();
    assert!((withdrawals - mean).abs() <= 4.0 * sd);
}

#[test]
fn a_conflict_reuses_the_txn_id_of_the_command_before_it_with_another_amount() {
    let g = Generator::new(&load("ci"));
    let sample = g.sample(1, 200_000);
    let mut seen = 0;
    for (i, c) in sample.iter().enumerate() {
        if c.kind == Kind::ConflictAfterOutcome {
            let before = &sample[i - 1];
            assert_eq!(before.txn_id, c.txn_id);
            assert_ne!(before.amount, c.amount);
            assert_eq!(before.kind, Kind::Ordinary);
            seen += 1;
        }
    }
    assert!(seen > 0);
}

#[test]
fn back_valued_and_out_of_window_value_dates_are_what_the_spec_says() {
    let p = load("ci");
    let g = Generator::new(&p);
    let day = p.first_day.checked_add(20.days()).unwrap();
    let mut back = 0;
    let mut oow = 0;
    for a in 0..200u32 {
        for c in g.day(a, day) {
            match c.kind {
                Kind::Ordinary | Kind::CertainOverdraft | Kind::Duplicate => {
                    assert_eq!(c.value_date, day)
                }
                Kind::BackValued => {
                    let n = (day - c.value_date).get_days();
                    assert!((1..=5).contains(&n), "back {n}");
                    back += 1;
                }
                Kind::OutOfWindow => {
                    let n = (day - c.value_date).get_days();
                    assert!(!(0..=5).contains(&n), "oow {n}");
                    oow += 1;
                }
                _ => {}
            }
        }
    }
    assert!(
        back > 0 && oow > 0,
        "saw {back} back-valued, {oow} out-of-window"
    );
}

#[test]
fn back_valued_dates_are_truncated_at_opening() {
    let p = load("ci");
    let g = Generator::new(&p);
    for a in g.accounts() {
        let open = a.open_day;
        for k in 0..3 {
            let day = open.checked_add(k.days()).unwrap();
            if day > p.last_day {
                continue;
            }
            for c in g.day(a.number, day) {
                if c.kind == Kind::BackValued {
                    assert!(c.value_date >= open, "{c:?} opened {open}");
                }
            }
        }
    }
}

#[test]
fn no_ordinary_account_can_reach_the_poison_threshold() {
    let poison = Decimal::new(5_000_000_000 * 100, 2);
    // plan 13: the staircase, with a history of 200 commands an account
    let staircase = with_history(load("staircase"), 200);
    assert_eq!(staircase.commands_per_day, 200);
    let profiles = ["ci", "smoke", "soak", "throughput", "baseline"]
        .into_iter()
        .map(|n| (n, load(n)))
        .chain([("staircase", staircase)]);
    for (name, p) in profiles {
        let g = Generator::new(&p);
        let bound = g.max_ordinary_balance();
        assert!(
            bound < Decimal::new(4_000_000_000 * 100, 2),
            "{name}: {bound}"
        );
        assert!(bound < poison);
    }
    // and the actual run: no account's deposits (opening included) reach it, nor the cap
    let p = load("ci");
    let g = Generator::new(&p);
    let mut max = Decimal::ZERO;
    for a in g.accounts() {
        let mut total = a.opening_deposit;
        for d in days(&p) {
            for c in g.day(a.number, d) {
                if c.kind != Kind::CertainOverdraft {
                    assert!(c.amount <= AMOUNT_CAP + Decimal::ONE, "{c:?}");
                }
                if c.side == Side::Deposit {
                    total += c.amount;
                }
            }
        }
        max = max.max(total);
    }
    assert!(max < g.max_ordinary_balance());
}

#[test]
fn a_certain_overdraft_exceeds_any_possible_balance() {
    let g = Generator::new(&load("ci"));
    let c = g
        .sample(2, 20_000)
        .into_iter()
        .find(|c| c.kind == Kind::CertainOverdraft)
        .unwrap();
    assert_eq!(c.side, Side::Withdrawal);
    assert!(c.amount > g.max_ordinary_balance());
}

fn month_ends(p: &Profile) -> Vec<Date> {
    days(p)
        .into_iter()
        .filter(|d| *d == d.last_of_month())
        .collect()
}

#[test]
fn each_directed_case_lands_on_its_day() {
    for name in ["ci", "smoke", "soak", "throughput", "baseline"] {
        let p = load(name);
        let g = Generator::new(&p);
        let plans = g.accounts();
        let mut total = 0;
        for d in days(&p) {
            for x in g.directed(d) {
                assert_eq!(x.day, d, "{name}");
                total += 1;
                match x.case {
                    Case::BackDatedAcrossMonthEnd => {
                        let m = x.commands[0].value_date;
                        assert_eq!(m, m.last_of_month(), "{name}: value date is a month-end");
                        let after = (d - m).get_days();
                        assert!((1..=3).contains(&after), "{name}: {after} days after");
                        assert_eq!(x.commands.len(), 1);
                        assert_eq!(x.commands[0].side, Side::Deposit);
                        assert!(plans[x.account as usize].open_day <= m);
                    }
                    Case::NegativeBackValuedWithdrawal => {
                        assert_eq!(x.commands.len(), 2);
                        let (dep, wd) = (&x.commands[0], &x.commands[1]);
                        assert_eq!(dep.side, Side::Deposit);
                        assert_eq!(wd.side, Side::Withdrawal);
                        assert_eq!(dep.value_date, d);
                        assert!(wd.value_date < d && (d - wd.value_date).get_days() <= 5);
                        let plan = &plans[x.account as usize];
                        assert!(plan.open_day <= wd.value_date);
                        // the withdrawal exceeds the balance on its value day (the opening
                        // deposit, as a reserved account has no other commands), and the
                        // deposit before it covers it today.
                        assert!(wd.amount > plan.opening_deposit);
                        assert!(plan.opening_deposit + dep.amount >= wd.amount);
                        // reserved: the random mix never touches the account
                        for k in days(&p) {
                            assert!(g.day(x.account, k).is_empty());
                        }
                    }
                    Case::OpenedBeforeMonthEnd => {
                        let plan = &plans[x.account as usize];
                        assert_eq!(plan.open_day, d);
                        assert_eq!(d.checked_add(1.day()).unwrap(), d.last_of_month());
                        assert!(x.commands.is_empty());
                    }
                }
            }
        }
        assert!(total > 0, "{name}");
    }
}

#[test]
fn directed_cases_are_placed_after_each_month_end_and_before_it() {
    for name in ["ci", "smoke", "soak", "throughput", "baseline"] {
        let p = load(name);
        let g = Generator::new(&p);
        for m in month_ends(&p) {
            if m >= p.last_day {
                continue;
            }
            let backdated: Vec<Date> = days(&p)
                .into_iter()
                .filter(|&d| {
                    g.directed(d).iter().any(|x| {
                        x.case == Case::BackDatedAcrossMonthEnd && x.commands[0].value_date == m
                    })
                })
                .collect();
            let want: Vec<Date> = (1..=3)
                .map(|k| m.checked_add(k.days()).unwrap())
                .filter(|d| *d <= p.last_day)
                .collect();
            assert_eq!(backdated, want, "{name}: back-dated deposits after {m}");
        }
        for m in month_ends(&p) {
            let eve = m.checked_sub(1.day()).unwrap();
            let want = eve > p.first_day;
            let got = g
                .directed(eve)
                .iter()
                .any(|x| x.case == Case::OpenedBeforeMonthEnd);
            assert_eq!(got, want, "{name}: account opened on {eve}");
        }
    }
}

#[test]
fn the_negative_day_case_crosses_a_month_end_in_each_profile() {
    for name in ["ci", "smoke", "soak", "throughput", "baseline"] {
        let p = load(name);
        let g = Generator::new(&p);
        let crossing = days(&p).into_iter().any(|d| {
            g.directed(d).iter().any(|x| {
                x.case == Case::NegativeBackValuedWithdrawal
                    && x.commands[1].value_date.month() != d.month()
            })
        });
        assert!(crossing, "{name}");
    }
}

#[test]
fn days_without_commands_in_the_throughput_profile_have_none() {
    let p = load("throughput");
    let g = Generator::new(&p);
    let ranges = p.full_volume_days.clone().unwrap();
    for d in days(&p) {
        let in_volume = ranges.iter().any(|r| r.contains(&d));
        let mut any = false;
        for a in 0..300u32 {
            any |= !g.day(a, d).is_empty();
        }
        assert_eq!(any, in_volume, "{d}");
    }
    // directed cases are placed on their spec days, gap days included
    let gap_directed = |d| {
        g.directed(d)
            .iter()
            .any(|x| x.case != Case::OpenedBeforeMonthEnd && !x.commands.is_empty())
    };
    for d in [(2027, 1, 3), (2027, 1, 15)] {
        let d = jiff::civil::date(d.0, d.1, d.2);
        assert!(!p.has_commands(d));
        assert!(gap_directed(d), "{d} is a gap day with a directed case");
    }
}

#[test]
fn txn_ids_are_unique_uuid_v7_carrying_the_simulated_day() {
    let p = load("ci");
    let g = Generator::new(&p);
    let d = p.first_day.checked_add(3.days()).unwrap();
    let mut seen = std::collections::BTreeSet::new();
    for a in 0..200u32 {
        for c in g.day(a, d) {
            assert_eq!(c.txn_id.get_version_num(), 7);
            if c.kind != Kind::ConflictAfterOutcome {
                assert!(seen.insert(c.txn_id));
            }
            let (secs, _) = c.txn_id.get_timestamp().unwrap().to_unix();
            let expect = d
                .at(12, 0, 0, 0)
                .in_tz("UTC")
                .unwrap()
                .timestamp()
                .as_second();
            assert_eq!(secs as i64, expect);
        }
    }
}

/// `profile` with `history_per_account` `h` applied, as `POST /runs` does.
fn with_history(profile: Profile, h: u32) -> Profile {
    let o = Overrides {
        history_per_account: Some(h),
        ..Overrides::default()
    };
    let shape = WorkerShape {
        workers: 4,
        containers: 8,
        group: 10,
        max_lines_per_s: 0,
    };
    o.apply(profile, None, shape).0
}

/// `staircase.toml` with 300 accounts and a stair of 2 steps × 20 s at 100 and 200 TPS, no
/// warm-up: 6,000 draws.
fn small_stair() -> Profile {
    let mut p = load("staircase");
    p.accounts = 300;
    p.load = Load::Staircase(StairPlan {
        start: 100.0,
        step: 100.0,
        steps: 2,
        step_secs: 20,
        warmup_secs: 0,
        history_c: 16,
    });
    p
}

/// Plan 13 spec, "What the stair day carries": exactly `total` draws on the stair day, spread
/// over the eligible accounts, `total / n` each and one more for the first `total % n`.
#[test]
fn the_stair_day_has_exactly_total_draws() {
    let p = small_stair();
    let stair = p.stair_day().unwrap();
    assert_eq!(stair, jiff::civil::date(2027, 1, 2));
    let g = Generator::new(&p);
    let n = g.stair_eligible();
    assert!(
        n > 0 && n < 300,
        "{n}: the reserved accounts are not eligible"
    );
    let total = 6_000u64;
    let mut sum = 0u64;
    let mut counts = vec![];
    for a in 0..p.accounts {
        let k = g.draws_on(a, stair);
        if g.is_reserved(a) {
            assert_eq!(k, 0, "reserved {a}");
            assert!(g.day(a, stair).is_empty());
            continue;
        }
        sum += k as u64;
        counts.push(k);
        // a conflict's second command is the draw's extra
        let planned = g.day(a, stair).len() as u32;
        assert!(planned >= k, "{a}: {planned} < {k}");
        assert!(planned <= k + k / 50 + 2, "{a}: {planned} for {k} draws");
    }
    assert_eq!(sum, total);
    assert_eq!(counts.len() as u32, n);
    // in account order: the first `total % n` carry one more
    let (base, extra) = ((total / n as u64) as u32, (total % n as u64) as usize);
    for (i, c) in counts.iter().enumerate() {
        assert_eq!(*c, base + (i < extra) as u32, "eligible {i}");
    }
    // nothing after the stair day, nor on the openings' day (no commands there)
    for d in [p.first_day, p.last_day] {
        assert!((0..p.accounts).all(|a| g.draws_on(a, d) == 0), "{d}");
    }
}

#[test]
fn history_day_draws_are_commands_per_day() {
    let p = with_history(small_stair(), 7);
    assert_eq!(p.commands_per_day, 7);
    let g = Generator::new(&p);
    let history = jiff::civil::date(2027, 1, 1);
    assert!(p.has_commands(history) && !p.is_measured_day(history));
    for a in 0..p.accounts {
        let want = if g.is_reserved(a) { 0 } else { 7 };
        assert_eq!(g.draws_on(a, history), want, "{a}");
        assert!(g.day(a, history).len() as u32 >= want);
    }
    // a closed profile: commands_per_day on every command day, as before
    let ci = load("ci");
    let g = Generator::new(&ci);
    assert_eq!(g.stair_eligible(), 0);
    let a = (0..ci.accounts).find(|a| !g.is_reserved(*a)).unwrap();
    assert_eq!(g.draws_on(a, ci.last_day), ci.commands_per_day);
}

/// The balance bound counts each command day's largest per-account draws: a stair of 545,000
/// draws over 1,000 accounts is 545 an account that day.
#[test]
fn the_balance_bound_counts_the_stair_days_draws() {
    let mut p = load("staircase");
    p.accounts = 1_000;
    let g = Generator::new(&p);
    let stair = p.stair_day().unwrap();
    let most = (0..p.accounts).map(|a| g.draws_on(a, stair)).max().unwrap();
    assert!(most >= 545, "{most}");
    let openings = Decimal::new(2 * 100_000 * 100, 2);
    assert!(
        g.max_ordinary_balance() >= AMOUNT_CAP * Decimal::from(most) + openings,
        "{}",
        g.max_ordinary_balance()
    );
}

/// Mixed measurement: a seeded, fixed split; the stair over the online accounts only; each batch
/// account draws `commands_per_day` on the stair day. The counts are the spec's ("The run"):
/// if they differ, the spec's and the README's numbers are wrong; fix those, not these.
#[test]
fn a_mixed_profile_splits_the_accounts_and_keeps_the_stair_online() {
    let p = load("mixed");
    let g = Generator::new(&p);
    let again = Generator::new(&p);
    let stair = p.stair_day().unwrap();
    let online: Vec<u32> = (0..p.accounts).filter(|a| g.is_online(*a)).collect();
    assert!(online.iter().all(|a| again.is_online(*a)));
    assert_eq!(online.len(), 4_970);
    assert_eq!(g.stair_eligible(), 4_970);
    assert_eq!(g.stair_batch_accounts(), 5_029);
    let stair_draws: u64 = online
        .iter()
        .map(|a| u64::from(g.draws_on(*a, stair)))
        .sum();
    assert_eq!(stair_draws, 545_000);
    let batch: Vec<u32> = (0..p.accounts).filter(|a| !g.is_online(*a)).collect();
    for a in batch.iter().filter(|a| !g.is_reserved(**a)) {
        assert_eq!(g.draws_on(*a, stair), p.commands_per_day);
    }
    // the first files' lines at commands_per_day 60: no malformed line, no conflicting copy
    let first_lines = batch
        .iter()
        .flat_map(|a| g.day(*a, stair))
        .filter(|c| !matches!(c.kind, Kind::Malformed | Kind::ConflictAfterOutcome))
        .count();
    assert_eq!(first_lines, 301_590);
    let directed: usize = g
        .directed(stair)
        .iter()
        .filter(|d| !g.is_online(d.account))
        .map(|d| d.commands.len())
        .sum();
    assert_eq!(directed, 1);
    // on another intake every account is online
    let s = load("staircase");
    let gs = Generator::new(&s);
    assert!((0..s.accounts).all(|a| gs.is_online(a)));
    assert_eq!(gs.stair_batch_accounts(), 0);
}
