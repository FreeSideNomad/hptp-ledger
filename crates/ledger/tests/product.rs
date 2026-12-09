mod support;

use ledger::product;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use support::product_path;
use transaction_rules::*;

fn v2() -> AccountTypeRuntime {
    product::load(&product_path("everyday_savings.v2.json")).unwrap()
}

use support::d;

/// The worked examples' starting point (deposit-product.md, Acceptance tests): opened 1 December
/// 2026, open day 1 January 2027, `balance` as stated, `min_monthly_balance` at the sentinel, the
/// other positions at zero, in the 1 January snapshot as well.
fn january(rt: &AccountTypeRuntime, balance: Decimal) -> Account {
    let acc = rt
        .open_live(OpenParams {
            start_date: Some(d(2026, 12, 1)),
            ..Default::default()
        })
        .unwrap();
    let mut s = rt.save_state(&acc).unwrap();
    s.open_day = d(2027, 1, 1);
    s.positions = vec![Decimal::ZERO; s.positions.len()];
    s.positions[0] = balance;
    s.positions[6] = dec!(1000000000000);
    s.snapshots = vec![(d(2027, 1, 1), s.positions.clone())];
    rt.load_state(s).unwrap()
}

fn tx(kind: &str, amount: Decimal, value_date: Date) -> ExternalTransaction {
    ExternalTransaction {
        transaction_type: kind.into(),
        amount,
        value_date,
    }
}

fn named(rt: &AccountTypeRuntime, ts: &[Transaction], name: &str) -> Vec<Decimal> {
    ts.iter()
        .filter(|t| {
            rt.product().transaction_type_name(t.transaction_type) == Some(name) && !t.adjustment
        })
        .map(|t| t.amount)
        .collect()
}

/// (value date, type, amount) of the adjustments, in the engine's order (value date, type).
fn adjustments(rt: &AccountTypeRuntime, ts: &[Transaction]) -> Vec<(Date, String, Decimal)> {
    ts.iter()
        .filter(|t| t.adjustment)
        .map(|t| {
            (
                t.value_date,
                rt.product()
                    .transaction_type_name(t.transaction_type)
                    .unwrap()
                    .to_string(),
                t.amount,
            )
        })
        .collect()
}

/// Advance to `booked`, then post `deposit` back-dated to `value`, with the stored postings
/// value-dated on or after it as history. Returns what the back-dated posting produced.
fn back_dated(
    rt: &AccountTypeRuntime,
    acc: &mut Account,
    stored: &mut Vec<Transaction>,
    booked: Date,
    amount: Decimal,
    value: Date,
) -> Vec<Transaction> {
    rt.advance(acc, booked).unwrap();
    stored.extend(rt.take_postings(acc));
    let history: Vec<_> = stored
        .iter()
        .filter(|t| t.value_date >= value)
        .cloned()
        .collect();
    rt.post_back_valued(acc, &tx("deposit", amount, value), &history)
        .unwrap();
    let out = rt.take_postings(acc);
    stored.extend(out.clone());
    out
}

fn pos(rt: &AccountTypeRuntime, acc: &Account, name: &str) -> Decimal {
    rt.position(acc, name).unwrap()
}

#[test]
fn v2_loads_and_declares_no_compatible_version() {
    let rt = v2();
    let p = rt.product();
    assert_eq!(
        (p.name.as_str(), p.version, p.max_back_value_days),
        ("everyday_savings", 2, 10)
    );
    assert!(p.compatible_versions.is_empty());
    assert_eq!(p.positions[6], "min_monthly_balance");
    assert!(p.transaction_types.iter().all(|t| !t.frozen));
}

#[test]
fn example_2_the_fee_is_waived_at_a_steady_balance() {
    let rt = v2();
    let mut acc = january(&rt, dec!(25000));
    rt.advance(&mut acc, d(2027, 2, 1)).unwrap();
    let ts = rt.take_postings(&mut acc);
    assert_eq!(named(&rt, &ts, "capitalise"), vec![dec!(38.22)]);
    assert_eq!(named(&rt, &ts, "fee_waived"), vec![dec!(5.00)]);
    assert!(named(&rt, &ts, "fee").is_empty());
    assert_eq!(pos(&rt, &acc, "balance"), dec!(25030.58));
}

#[test]
fn example_5_corrects_januarys_capitalisation_and_tax() {
    let rt = v2();
    let mut acc = january(&rt, dec!(5000));
    let mut stored = Vec::new();
    let out = back_dated(
        &rt,
        &mut acc,
        &mut stored,
        d(2027, 2, 2),
        dec!(1000),
        d(2027, 1, 30),
    );
    assert_eq!(
        adjustments(&rt, &out),
        vec![
            (d(2027, 1, 30), "accrual".into(), dec!(0.0410958904)),
            (d(2027, 1, 31), "accrual".into(), dec!(0.0410958904)),
            (d(2027, 1, 31), "capitalise".into(), dec!(0.08)),
            (d(2027, 1, 31), "withholding_tax".into(), dec!(0.02)),
            (d(2027, 2, 1), "accrual".into(), dec!(0.0410983562)),
        ]
    );
    assert_eq!(pos(&rt, &acc, "balance"), dec!(6005.16));
    assert_eq!(pos(&rt, &acc, "accrued"), dec!(0.2488421932));
    assert_eq!(pos(&rt, &acc, "interest_paid"), dec!(6.45));
    assert_eq!(pos(&rt, &acc, "tax_withheld"), dec!(1.29));
}

#[test]
fn example_9_a_back_dated_deposit_refunds_the_fee() {
    let rt = v2();
    let mut acc = january(&rt, dec!(1500));
    let mut stored = Vec::new();
    rt.advance(&mut acc, d(2027, 1, 28)).unwrap();
    stored.extend(rt.take_postings(&mut acc));
    rt.post(&mut acc, &tx("withdrawal", dec!(600), d(2027, 1, 28)))
        .unwrap();
    stored.extend(rt.take_postings(&mut acc));
    let out = back_dated(
        &rt,
        &mut acc,
        &mut stored,
        d(2027, 2, 2),
        dec!(200),
        d(2027, 1, 28),
    );
    let accrual = dec!(0.0082191781);
    assert_eq!(
        adjustments(&rt, &out),
        vec![
            (d(2027, 1, 28), "accrual".into(), accrual),
            (d(2027, 1, 29), "accrual".into(), accrual),
            (d(2027, 1, 30), "accrual".into(), accrual),
            (d(2027, 1, 31), "accrual".into(), accrual),
            (d(2027, 1, 31), "capitalise".into(), dec!(0.04)),
            (d(2027, 1, 31), "withholding_tax".into(), dec!(0.01)),
            (d(2027, 1, 31), "fee_waived".into(), dec!(5)),
            (d(2027, 1, 31), "fee".into(), dec!(-5)),
            (d(2027, 2, 1), "accrual".into(), dec!(0.0084258904)),
        ]
    );
    assert_eq!(pos(&rt, &acc, "balance"), dec!(1101.48));
    assert_eq!(pos(&rt, &acc, "fees_charged"), dec!(0));
    assert_eq!(pos(&rt, &acc, "fees_waived"), dec!(5));
}

#[test]
fn example_10_a_back_dated_deposit_lifts_the_fee_cap() {
    let rt = v2();
    let mut acc = january(&rt, dec!(3));
    let mut stored = Vec::new();
    let out = back_dated(
        &rt,
        &mut acc,
        &mut stored,
        d(2027, 2, 2),
        dec!(10),
        d(2027, 1, 30),
    );
    assert_eq!(
        adjustments(&rt, &out),
        vec![
            (d(2027, 1, 30), "accrual".into(), dec!(0.0004109589)),
            (d(2027, 1, 31), "accrual".into(), dec!(0.0004109589)),
            (d(2027, 1, 31), "fee_waived".into(), dec!(-2)),
            (d(2027, 1, 31), "fee".into(), dec!(2)),
            (d(2027, 2, 1), "accrual".into(), dec!(0.0003287671)),
        ]
    );
    assert_eq!(pos(&rt, &acc, "balance"), dec!(8));
}

#[test]
fn a_minimum_of_zero_is_recorded() {
    // example 7's account: 0.00 from 31 January, so February's fee is 0.00 charged, 5.00 waived
    let rt = v2();
    let mut acc = january(&rt, dec!(3));
    rt.advance(&mut acc, d(2027, 3, 1)).unwrap();
    let ts = rt.take_postings(&mut acc);
    let feb: Vec<_> = ts
        .iter()
        .filter(|t| t.value_date == d(2027, 2, 28))
        .cloned()
        .collect();
    assert_eq!(named(&rt, &feb, "fee_waived"), vec![dec!(5)]);
    assert!(named(&rt, &feb, "fee").is_empty());
}

#[test]
fn a_v1_state_does_not_load_under_v2() {
    let v1 = product::load(&product_path("everyday_savings.v1.json")).unwrap();
    let acc = v1
        .open_live(OpenParams {
            start_date: Some(d(2027, 1, 1)),
            ..Default::default()
        })
        .unwrap();
    let state = v1.save_state(&acc).unwrap();
    assert!(v2().load_state(state).is_err());
}

fn opened(rt: &AccountTypeRuntime, start: Date, deposit: Decimal) -> (Account, Vec<Transaction>) {
    let mut acc = rt
        .open_live(OpenParams {
            start_date: Some(start),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        rt.post(&mut acc, &tx("deposit", deposit, start)).unwrap(),
        PostOutcome::Posted
    );
    let stored = rt.take_postings(&mut acc);
    (acc, stored)
}

fn dated(rt: &AccountTypeRuntime, ts: &[Transaction], name: &str) -> Vec<(Date, Decimal)> {
    ts.iter()
        .filter(|t| {
            rt.product().transaction_type_name(t.transaction_type) == Some(name) && !t.adjustment
        })
        .map(|t| (t.value_date, t.amount))
        .collect()
}

#[test]
fn example_3_a_small_balance_pays_the_fee() {
    let rt = v2();
    let mut acc = january(&rt, dec!(800));
    rt.advance(&mut acc, d(2027, 2, 1)).unwrap();
    let ts = rt.take_postings(&mut acc);
    assert_eq!(named(&rt, &ts, "fee"), vec![dec!(5.00)]);
    assert!(named(&rt, &ts, "fee_waived").is_empty());
    assert_eq!(pos(&rt, &acc, "balance"), dec!(795.82));
}

#[test]
fn example_7_the_fee_is_capped_by_the_balance() {
    let rt = v2();
    let mut acc = january(&rt, dec!(3));
    rt.advance(&mut acc, d(2027, 2, 1)).unwrap();
    let ts = rt.take_postings(&mut acc);
    assert_eq!(named(&rt, &ts, "fee"), vec![dec!(3.00)]);
    assert_eq!(named(&rt, &ts, "fee_waived"), vec![dec!(2.00)]);
    assert_eq!(pos(&rt, &acc, "balance"), dec!(0));
}

#[test]
fn a_negative_month_end_balance_charges_no_fee() {
    // 5.00 on the books: January's month-end charged fee 5.00. A withdrawal of 8.00 back-valued
    // to 30 January makes that month-end's balance negative, so the re-run refunds the fee and
    // waives the whole 5.00 -- the fee is never negative.
    let rt = v2();
    let mut acc = january(&rt, dec!(5));
    let mut stored = Vec::new();
    rt.advance(&mut acc, d(2027, 2, 2)).unwrap();
    let first = rt.take_postings(&mut acc);
    assert_eq!(named(&rt, &first, "fee"), vec![dec!(5.00)]);
    assert!(named(&rt, &first, "fee_waived").is_empty());
    stored.extend(first);
    // the engine rejects a withdrawal that leaves today's balance negative, so a later deposit
    // makes room for the back-valued one: January's month-end goes negative, today's does not
    assert_eq!(
        rt.post(&mut acc, &tx("deposit", dec!(20), d(2027, 2, 2)))
            .unwrap(),
        PostOutcome::Posted
    );
    stored.extend(rt.take_postings(&mut acc));
    let history: Vec<_> = stored
        .iter()
        .filter(|t| t.value_date >= d(2027, 1, 30))
        .cloned()
        .collect();
    assert_eq!(
        rt.post_back_valued(
            &mut acc,
            &tx("withdrawal", dec!(8), d(2027, 1, 30)),
            &history,
        )
        .unwrap(),
        PostOutcome::Posted
    );
    let out = rt.take_postings(&mut acc);
    let month_end: Vec<_> = adjustments(&rt, &out)
        .into_iter()
        .filter(|(date, kind, _)| {
            *date == d(2027, 1, 31) && (kind == "fee" || kind == "fee_waived")
        })
        .collect();
    assert_eq!(
        month_end,
        vec![
            (d(2027, 1, 31), "fee_waived".into(), dec!(5)),
            (d(2027, 1, 31), "fee".into(), dec!(-5)),
        ]
    );
    assert_eq!(pos(&rt, &acc, "fees_charged"), dec!(0));
    assert_eq!(pos(&rt, &acc, "fees_waived"), dec!(5));
}

#[test]
fn a_balance_below_the_fee_charges_what_it_covers() {
    let rt = v2();
    let mut acc = january(&rt, dec!(3));
    rt.advance(&mut acc, d(2027, 2, 1)).unwrap();
    let ts = rt.take_postings(&mut acc);
    assert_eq!(named(&rt, &ts, "fee"), vec![dec!(3.00)]);
    assert_eq!(named(&rt, &ts, "fee_waived"), vec![dec!(2.00)]);
}

#[test]
fn the_fee_and_waiver_add_up_to_five() {
    // a low minimum: the month-end expressions are evaluated straight on a state whose balance and
    // minimum are set, so negative balances (reachable only by a back-valued withdrawal) are covered
    let rt = v2();
    for balance in [dec!(-10), dec!(0), dec!(2.50), dec!(5), dec!(7)] {
        let acc = january(&rt, balance);
        let mut s = rt.save_state(&acc).unwrap();
        s.positions[6] = dec!(0);
        s.snapshots = vec![(d(2027, 1, 1), s.positions.clone())];
        let mut acc = rt.load_state(s).unwrap();
        rt.advance(&mut acc, d(2027, 2, 1)).unwrap();
        let ts = rt.take_postings(&mut acc);
        let fee: Decimal = named(&rt, &ts, "fee").iter().sum();
        let waived: Decimal = named(&rt, &ts, "fee_waived").iter().sum();
        assert_eq!(fee + waived, dec!(5), "balance {balance}");
        assert!(fee >= Decimal::ZERO, "balance {balance}: fee {fee}");
    }
}

#[test]
fn example_8_month_end_interest_lifts_the_balance_over_the_minimum() {
    let rt = v2();
    let mut acc = january(&rt, dec!(1500));
    rt.advance(&mut acc, d(2027, 1, 31)).unwrap();
    rt.take_postings(&mut acc);
    rt.post(&mut acc, &tx("withdrawal", dec!(500.50), d(2027, 1, 31)))
        .unwrap();
    rt.advance(&mut acc, d(2027, 2, 1)).unwrap();
    let ts = rt.take_postings(&mut acc);
    assert_eq!(named(&rt, &ts, "capitalise"), vec![dec!(1.89)]);
    assert_eq!(named(&rt, &ts, "withholding_tax"), vec![dec!(0.38)]);
    assert_eq!(named(&rt, &ts, "fee_waived"), vec![dec!(5.00)]);
    assert!(named(&rt, &ts, "fee").is_empty());
    assert_eq!(pos(&rt, &acc, "balance"), dec!(1001.01));
}

#[test]
fn two_months_fee_then_waiver() {
    let rt = v2();
    let mut acc = january(&rt, dec!(800));
    rt.advance(&mut acc, d(2027, 2, 1)).unwrap();
    let jan = rt.take_postings(&mut acc);
    assert_eq!(named(&rt, &jan, "fee"), vec![dec!(5.00)]);
    rt.post(&mut acc, &tx("deposit", dec!(24204.18), d(2027, 2, 1)))
        .unwrap(); // 25,000.00
    rt.advance(&mut acc, d(2027, 3, 1)).unwrap();
    let feb = rt.take_postings(&mut acc);
    assert_eq!(named(&rt, &feb, "fee_waived"), vec![dec!(5.00)]);
    assert!(named(&rt, &feb, "fee").is_empty());
}

#[test]
fn opening_dates_capitalise_on_month_ends_and_skip_the_opening_months_fee() {
    let rt = v2();
    for (start, month_ends, first_fee) in [
        (
            d(2027, 2, 10),
            vec![d(2027, 2, 28), d(2027, 3, 31)],
            d(2027, 3, 31),
        ),
        (
            d(2027, 4, 30),
            vec![d(2027, 4, 30), d(2027, 5, 31)],
            d(2027, 5, 31),
        ),
        (
            d(2026, 11, 30),
            vec![d(2026, 11, 30), d(2026, 12, 31)],
            d(2026, 12, 31),
        ),
    ] {
        let (mut acc, _) = opened(&rt, start, dec!(500));
        rt.advance(&mut acc, month_ends[1].tomorrow().unwrap())
            .unwrap();
        let ts = rt.take_postings(&mut acc);
        let caps: Vec<Date> = dated(&rt, &ts, "capitalise")
            .into_iter()
            .map(|x| x.0)
            .collect();
        assert_eq!(caps, month_ends, "{start}");
        assert_eq!(
            dated(&rt, &ts, "fee"),
            vec![(first_fee, dec!(5.00))],
            "{start}"
        );
    }
}

#[test]
fn repeated_back_dating_adjusts_only_by_its_own_effect() {
    // example 4, then 1,000.00 value-dated 8 January booked 11 January (deposit-product.md)
    let rt = v2();
    let mut acc = january(&rt, dec!(9000));
    let mut stored = Vec::new();
    let first = back_dated(
        &rt,
        &mut acc,
        &mut stored,
        d(2027, 1, 10),
        dec!(2000),
        d(2027, 1, 7),
    );
    let each = dec!(0.0958904110);
    assert_eq!(
        adjustments(&rt, &first),
        vec![
            (d(2027, 1, 7), "accrual".into(), each),
            (d(2027, 1, 8), "accrual".into(), each),
            (d(2027, 1, 9), "accrual".into(), each),
        ]
    );
    let second = back_dated(
        &rt,
        &mut acc,
        &mut stored,
        d(2027, 1, 11),
        dec!(1000),
        d(2027, 1, 8),
    );
    let each = dec!(0.0547945205);
    assert_eq!(
        adjustments(&rt, &second),
        vec![
            (d(2027, 1, 8), "accrual".into(), each),
            (d(2027, 1, 9), "accrual".into(), each),
            (d(2027, 1, 10), "accrual".into(), each),
        ]
    );
}

/// E13 with no frozen types: after random deposits (some back-dated across month-ends) and
/// withdrawals, the stored totals per (value date, type), adjustments included, and the final
/// positions equal a from-scratch forecast with every stored external posting at its value date.
#[test]
fn stored_totals_equal_a_forecast_with_every_accepted_posting_at_its_value_date() {
    let rt = v2();
    let mut month_end_corrections = 0;
    let mut seed: u64 = 0x5eed;
    let mut next = |n: u64| {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (seed >> 33) % n
    };
    for _account in 0..20 {
        let start = d(2026, 12, 31);
        let (mut acc, mut stored) = opened(&rt, start, Decimal::new(next(300_000) as i64 + 1, 2));
        let mut day = start;
        let end = d(2027, 3, 3);
        while day < end {
            day = day.tomorrow().unwrap();
            rt.advance(&mut acc, day).unwrap();
            stored.extend(rt.take_postings(&mut acc));
            for _ in 0..next(3) {
                let amount = Decimal::new(next(150_000) as i64 + 1, 2);
                if next(2) == 0 {
                    rt.post(&mut acc, &tx("withdrawal", amount, day)).unwrap(); // may be rejected
                } else {
                    let back = next(6).min(u64::try_from((day - start).get_days()).unwrap());
                    let value = day
                        .checked_sub(jiff::Span::new().days(back as i64))
                        .unwrap();
                    if value == day {
                        rt.post(&mut acc, &tx("deposit", amount, value)).unwrap();
                    } else {
                        let history: Vec<_> = stored
                            .iter()
                            .filter(|t| t.value_date >= value)
                            .cloned()
                            .collect();
                        rt.post_back_valued(&mut acc, &tx("deposit", amount, value), &history)
                            .unwrap();
                    }
                }
                stored.extend(rt.take_postings(&mut acc));
            }
        }
        let mut external: std::collections::BTreeMap<Date, Vec<ExternalTransaction>> =
            std::collections::BTreeMap::new();
        for t in stored.iter().filter(|t| !t.system_generated) {
            let name = rt
                .product()
                .transaction_type_name(t.transaction_type)
                .unwrap();
            external
                .entry(t.value_date)
                .or_default()
                .push(tx(name, t.amount, t.value_date));
        }
        let mut f = rt
            .open(OpenParams {
                start_date: Some(start),
                ..Default::default()
            })
            .unwrap();
        rt.forecast_with_external(&mut f, end, &external).unwrap();
        let totals = |ts: &mut dyn Iterator<Item = &Transaction>| {
            let mut m: std::collections::BTreeMap<(Date, u16), Decimal> = Default::default();
            for t in ts {
                if !rt.product().transaction_types[usize::from(t.transaction_type)].internal {
                    *m.entry((t.value_date, t.transaction_type)).or_default() += t.amount;
                }
            }
            m.retain(|_, v| !v.is_zero());
            m
        };
        assert_eq!(
            totals(&mut stored.iter()),
            totals(&mut f.transactions.iter())
        );
        assert_eq!(acc.positions, f.positions);
        month_end_corrections += stored
            .iter()
            .filter(|t| t.adjustment && t.transaction_type >= 3)
            .count();
    }
    assert!(
        month_end_corrections > 0,
        "the sequences must correct a month-end"
    );
}
