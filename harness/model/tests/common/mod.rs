//! Helpers shared by the model's tests. Every figure the tests use comes from the documents
//! named in each file's header.
#![allow(dead_code)]

use std::collections::BTreeMap;

use harness_model::{
    Cmd, EventType, Expected, Item, Kind, Model, Positions, PostingType, multiset,
};
use jiff::civil::{Date, date};
use rust_decimal::Decimal;
use uuid::Uuid;

pub const TRANSIT: i32 = 1;

pub fn d(y: i16, m: i8, day: i8) -> Date {
    date(y, m, day)
}

pub fn id(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

/// The worked examples' account: "opened in an earlier month and starts 1 January with the stated
/// balance and no accrued interest" (deposit-account.md, "Worked examples"), seeded as
/// deposit-product.md's acceptance tests seed it: start date 1 December 2026, open day
/// 1 January 2027, the minimum at the sentinel.
pub fn seeded(balance: Decimal) -> (Model, Uuid) {
    let mut m = Model::new();
    let key = id(1);
    m.seed(key, TRANSIT, d(2026, 12, 1), d(2027, 1, 1), balance);
    (m, key)
}

pub fn deposit(txn: u128, amount: Decimal, value_date: Date) -> Cmd {
    Cmd {
        txn_id: id(txn),
        kind: Kind::Deposit,
        amount,
        value_date,
    }
}

pub fn withdrawal(txn: u128, amount: Decimal, value_date: Date) -> Cmd {
    Cmd {
        txn_id: id(txn),
        kind: Kind::Withdrawal,
        amount,
        value_date,
    }
}

/// A posting on its own day: accepted, business and value date the same.
pub fn post_on(m: &mut Model, key: Uuid, cmd: Cmd) -> Vec<Expected> {
    let day = cmd.value_date;
    m.post(key, cmd, day, day)
}

pub fn scheduled(
    event: EventType,
    posting_type: PostingType,
    value_date: Date,
    amount: Decimal,
) -> Expected {
    Expected::Posted {
        event,
        posting_type,
        value_date,
        amount,
        adjustment: false,
        item: None,
        month: None,
        txn_id: None,
    }
}

pub fn accrual(value_date: Date, amount: Decimal) -> Expected {
    scheduled(
        EventType::InterestAccrued,
        PostingType::Accrual,
        value_date,
        amount,
    )
}

pub fn external(kind: Kind, txn: u128, value_date: Date, amount: Decimal) -> Expected {
    let (event, posting_type) = match kind {
        Kind::Deposit => (EventType::Deposited, PostingType::Deposit),
        Kind::Withdrawal => (EventType::Withdrawn, PostingType::Withdrawal),
    };
    Expected::Posted {
        event,
        posting_type,
        value_date,
        amount,
        adjustment: false,
        item: None,
        month: None,
        txn_id: Some(id(txn)),
    }
}

pub fn interest_adjusted(txn: u128, value_date: Date, amount: Decimal) -> Expected {
    Expected::Posted {
        event: EventType::InterestAdjusted,
        posting_type: PostingType::Accrual,
        value_date,
        amount,
        adjustment: true,
        item: None,
        month: None,
        txn_id: Some(id(txn)),
    }
}

pub fn month_end_adjusted(txn: u128, item: Item, value_date: Date, amount: Decimal) -> Expected {
    Expected::Posted {
        event: EventType::MonthEndAdjusted,
        posting_type: item.posting_type(),
        value_date,
        amount,
        adjustment: true,
        item: Some(item),
        month: Some(format!(
            "{:04}-{:02}",
            value_date.year(),
            value_date.month()
        )),
        txn_id: Some(id(txn)),
    }
}

/// The posting events among `events` whose value date is `day`.
pub fn on_value_day(events: &[Expected], day: Date) -> BTreeMap<Expected, u32> {
    multiset(
        events
            .iter()
            .filter(|e| matches!(e, Expected::Posted { value_date, .. } if *value_date == day))
            .cloned(),
    )
}

pub fn day_closed(events: &[Expected], day: Date) -> (Positions, bool) {
    events
        .iter()
        .find_map(|e| match e {
            Expected::DayClosed {
                day: closed,
                positions,
                late,
            } if *closed == day => Some((positions.clone(), *late)),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no day_closed for {day}"))
}

/// What deposit-account.md and deposit-product.md say of every event: no zero amount is
/// published, and the internal `lower_min` and `reset_min` never are (the type has no variant
/// for them, so only the amounts need checking).
pub fn assert_no_zero(events: &[Expected]) {
    for e in events {
        if let Expected::Posted { amount, .. } = e {
            assert!(!amount.is_zero(), "zero amount expected: {e:?}");
        }
    }
}
