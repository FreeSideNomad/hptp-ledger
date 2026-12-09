//! The product's rules, from `docs/business/deposit-account.md` (cited as "business") and
//! `docs/design/deposit-product.md` (cited as "product"). Every number is a literal here, with
//! the line it comes from; nothing is read from the product file or the engine.

use jiff::Span;
use jiff::civil::Date;
use rust_decimal::{Decimal, RoundingStrategy};

/// Business, "Parameters": interest bands (marginal), 0 – 10,000.00 at 1.50%.
const BAND_1_TOP: Decimal = Decimal::from_parts(10_000, 0, 0, false, 0);
const BAND_1_RATE: Decimal = Decimal::from_parts(15, 0, 0, false, 3);
/// Business, "Parameters": 10,000.00 – 50,000.00 at 2.00%.
const BAND_2_TOP: Decimal = Decimal::from_parts(50_000, 0, 0, false, 0);
const BAND_2_RATE: Decimal = Decimal::from_parts(20, 0, 0, false, 3);
/// Business, "Parameters": above 50,000.00 at 2.50% (no upper bound in the business rule).
const BAND_3_RATE: Decimal = Decimal::from_parts(25, 0, 0, false, 3);
/// Business, "Parameters": day count actual/365 (365 also in leap years).
const DAYS_IN_YEAR: Decimal = Decimal::from_parts(365, 0, 0, false, 0);
/// Business, "Parameters": daily accrual precision, 10 decimal places.
const ACCRUAL_DP: u32 = 10;
/// Business, "Parameters": currency precision, 2 decimal places.
const CENTS_DP: u32 = 2;
/// Business, "Parameters": withholding tax, 20% of the gross interest capitalised.
const TAX_RATE: Decimal = Decimal::from_parts(20, 0, 0, false, 2);
/// Business, "Parameters": monthly maintenance fee, 5.00.
const FEE: Decimal = Decimal::from_parts(500, 0, 0, false, 2);
/// Business, "Parameters": fee waiver at a minimum end-of-day value-dated balance ≥ 1,000.00.
const WAIVER_MINIMUM: Decimal = Decimal::from_parts(100_000, 0, 0, false, 2);
/// Business, "Parameters": maximum back-dating, 5 days before the accepted day.
const REQUEST_WINDOW_DAYS: i64 = 5;
/// Business, "Parameters": processed at most 10 days after the value date
/// (product: `max_back_value_days` is 10).
const PROCESSING_LIMIT_DAYS: i64 = 10;

/// Product, "Positions": `min_monthly_balance` is 1,000,000,000,000.00 (the sentinel) before the
/// month's first day-end; `reset_min` sets it back at each month-end.
pub const SENTINEL: Decimal = Decimal::from_parts(0xD4A5_1000, 0xE8, 0, false, 0);

/// Business, "Parameters": rounding to cents and the accrual are half to even everywhere.
fn round(amount: Decimal, dp: u32) -> Decimal {
    amount.round_dp_with_strategy(dp, RoundingStrategy::MidpointNearestEven)
}

/// Business, "Daily interest accrual": the annual amount summed over the marginal bands. A
/// negative balance earns nothing (index, "Decisions": back-dated withdrawals, "interest treats a
/// negative balance as zero").
pub(crate) fn annual_interest(balance: Decimal) -> Decimal {
    let b = balance.max(Decimal::ZERO);
    let band_1 = b.min(BAND_1_TOP);
    let band_2 = (b.min(BAND_2_TOP) - BAND_1_TOP).max(Decimal::ZERO);
    let band_3 = (b - BAND_2_TOP).max(Decimal::ZERO);
    band_1 * BAND_1_RATE + band_2 * BAND_2_RATE + band_3 * BAND_3_RATE
}

/// Business, "Daily interest accrual": `round_half_even(annual / 365, 10)`.
pub(crate) fn daily_accrual(balance: Decimal) -> Decimal {
    round(annual_interest(balance) / DAYS_IN_YEAR, ACCRUAL_DP)
}

pub(crate) fn days_before(day: Date, n: i64) -> Date {
    day.checked_sub(Span::new().days(n))
        .expect("a date within jiff's range")
}

pub(crate) fn next_day(day: Date) -> Date {
    day.tomorrow().expect("a date within jiff's range")
}

/// Business, "Deposit" and "Withdrawal": amount > 0, at most 2 decimal places.
pub(crate) fn valid_amount(amount: Decimal) -> bool {
    amount > Decimal::ZERO && amount.round_dp(CENTS_DP) == amount
}

/// Plan 10 spec, "Rejections", in the platform's order: a value date after the accepted day,
/// more than 5 days before it, or before opening; then more than 10 days before the business
/// date. A value date exactly 5 (or 10) days back is allowed: "up to 5 days before".
// OPEN: business says the 10-day processing limit is "for a deposit"; the spec's "Rejections" and
// the index ("Value date": "the same window rules for deposits and withdrawals") apply it to both.
pub(crate) fn valid_value_date(
    value: Date,
    accepted: Date,
    business: Date,
    opened_on: Date,
) -> bool {
    value <= accepted
        && value >= days_before(accepted, REQUEST_WINDOW_DAYS)
        && value >= opened_on
        && value >= days_before(business, PROCESSING_LIMIT_DAYS)
}

/// The scheduled amounts of one value day (product, "Schedules and scheduled transactions").
/// A zero amount is not posted (product, "Zero amounts").
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Amounts {
    pub accrual: Decimal,
    pub capitalise: Decimal,
    pub withholding_tax: Decimal,
    pub fee_waived: Decimal,
    pub fee: Decimal,
}

/// The value-dated state between two day-ends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct State {
    /// The end-of-day value-dated balance.
    pub balance: Decimal,
    /// Accrued interest, the carried rounding included.
    pub accrued: Decimal,
    /// `min_monthly_balance` (product, "Positions").
    pub min: Decimal,
}

/// One computed value day: its scheduled amounts and the state after its day-end.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DayEnd {
    pub day: Date,
    pub amounts: Amounts,
    pub after: State,
}

/// The day-end of `day`, from the state after the day before and the signed sum of the external
/// postings value-dated `day`. A pure function of the value-dated history: business, "What the
/// bank does", in the product's order (product, "Schedules and scheduled transactions").
pub(crate) fn day_end(before: &State, day: Date, externals: Decimal, opened_on: Date) -> DayEnd {
    let mut balance = before.balance + externals;
    let mut accrued = before.accrued;
    let mut min = before.min;
    // 1. Accrual on the end-of-day value-dated balance (business, "Daily interest accrual").
    let mut amounts = Amounts {
        accrual: daily_accrual(balance),
        ..Amounts::default()
    };
    accrued += amounts.accrual;

    // Product, "Schedules": `month_end` from the start date, so every month-end the account is
    // open on, the opening month's included (business: "at the day-end of the last calendar day
    // of each month").
    let month_end = day == day.last_of_month();
    if month_end {
        // Business, "Month-end" step 1: gross = round_half_even(accrued, 2), credited if > 0;
        // the rest stays in accrued.
        let gross = round(accrued, CENTS_DP);
        if gross > Decimal::ZERO {
            amounts.capitalise = gross;
            accrued -= gross;
            balance += gross;
            // Step 2: tax = round_half_even(gross × 20%, 2), debited if > 0.
            let tax = round(gross * TAX_RATE, CENTS_DP);
            if tax > Decimal::ZERO {
                amounts.withholding_tax = tax;
                balance -= tax;
            }
        }
    }

    // The minimum end-of-day balance; on the month-end day, after interest and tax and before the
    // fee (business, "Month-end" step 3; product, `lower_min` after `capitalise`).
    min = min.min(balance);

    // Step 3: no fee in the opening month (business; product, `fee_month_end`).
    if month_end && day.first_of_month() > opened_on {
        if min >= WAIVER_MINIMUM {
            amounts.fee_waived = FEE;
        } else {
            // Never more than the balance, and never negative (business, amended 2026-12-09:
            // a balance of zero or less is charged nothing and the whole 5.00 is waived).
            amounts.fee = FEE.min(balance).max(Decimal::ZERO);
            amounts.fee_waived = FEE - amounts.fee;
        }
        balance -= amounts.fee;
    }
    if month_end {
        // Product, `reset_min`: the sentinel for the next month.
        min = SENTINEL;
    }

    DayEnd {
        day,
        amounts,
        after: State {
            balance,
            accrued,
            min,
        },
    }
}

impl Amounts {
    /// Each scheduled posting type with its amount, in the product's order.
    pub(crate) fn each(&self) -> [(crate::PostingType, Decimal); 5] {
        use crate::PostingType as T;
        [
            (T::Accrual, self.accrual),
            (T::Capitalise, self.capitalise),
            (T::WithholdingTax, self.withholding_tax),
            (T::FeeWaived, self.fee_waived),
            (T::Fee, self.fee),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literals() {
        assert_eq!(SENTINEL, Decimal::new(1_000_000_000_000, 0));
        assert_eq!(FEE.to_string(), "5.00");
        assert_eq!(WAIVER_MINIMUM.to_string(), "1000.00");
        assert_eq!(BAND_1_RATE.to_string(), "0.015");
        assert_eq!(TAX_RATE.to_string(), "0.20");
    }

    #[test]
    fn example_1_annual() {
        assert_eq!(
            annual_interest(Decimal::new(60_000, 0)),
            Decimal::new(1200, 0)
        );
        assert_eq!(daily_accrual(Decimal::new(-1, 0)), Decimal::ZERO);
    }
}
