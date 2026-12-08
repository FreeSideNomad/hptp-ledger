//! Test support: product version 2, and linked event bytes the ledger's own code serialises.
#![allow(dead_code)]
use jiff::Timestamp;
use jiff::civil::{Date, date};
use ledger::events::{AccountEvents, OutboxRow};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::path::Path;
use transaction_rules::{AccountType, Transaction};
use uuid::Uuid;

/// Product version 2, as the ledger loads it.
pub fn product() -> AccountType {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../products/everyday_savings.v2.json");
    ledger::product::load(&path).unwrap().product().clone()
}

/// The type index of `name` in product version 2.
pub fn type_index(name: &str) -> u16 {
    product()
        .transaction_types
        .iter()
        .position(|t| t.name == name)
        .unwrap() as u16
}

/// A posting of `name` for `amount`, value-dated `value_date`, at `sequence`.
pub fn posting(name: &str, amount: Decimal, value_date: Date, sequence: u64) -> Transaction {
    Transaction {
        value_date,
        transaction_type: type_index(name),
        amount,
        system_generated: false,
        sequence,
        parent: None,
        adjustment: false,
        positions_after: Vec::new(),
    }
}

/// A deposit of 200 value-dated 2027-01-30, sequence 1.
pub fn transaction() -> Transaction {
    posting("deposit", dec!(200), date(2027, 1, 30), 1)
}

/// Account 1 of transit 1: opened on 2027-02-02, a deposit of 200 (value date 2027-01-30), a
/// rejected withdrawal, then `day_closed` for 2027-02-02 with `balance` 200.
pub fn events() -> Vec<OutboxRow> {
    let p = product();
    let day = date(2027, 2, 2);
    let mut e = AccountEvents::new(1, 1, 0, None, Timestamp::UNIX_EPOCH);
    e.account_opened(&p.name, p.version, day, Uuid::nil());
    e.postings(&p, day, Some(Uuid::nil()), &[transaction()])
        .unwrap();
    e.rejected(
        day,
        Uuid::nil(),
        "withdrawal",
        dec!(900),
        day,
        "insufficient_funds",
        "balance >= amount",
    );
    let mut positions = vec![Decimal::ZERO; p.positions.len()];
    positions[0] = dec!(200);
    e.day_closed(&p, day, day, &positions, false);
    e.rows
}
