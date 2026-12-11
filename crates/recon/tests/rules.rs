//! The position rules: which positions are checked, and how a posting type moves them.
use recon::error::ReconError;
use recon::rules::PositionRules;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::path::Path;
use transaction_rules::AccountType;

/// Product version 2, as the ledger loads it.
fn product() -> AccountType {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../products/everyday_savings.v2.json");
    ledger::product::load(&path).unwrap().product().clone()
}

fn index(name: &str) -> usize {
    product().positions.iter().position(|p| p == name).unwrap()
}

#[test]
fn every_position_but_min_monthly_balance_is_checked() {
    let rules = PositionRules::new(&product());
    let mut expected = product().positions.clone();
    expected.retain(|p| p != "min_monthly_balance");
    assert_eq!(rules.checked(), expected.as_slice());
}

#[test]
fn a_posting_moves_positions_by_its_types_rules() {
    let rules = PositionRules::new(&product());
    let mut positions = vec![Decimal::ZERO; product().positions.len()];
    rules
        .move_by_type(&mut positions, "deposit", dec!(200))
        .unwrap();
    assert_eq!(positions[index("balance")], dec!(200));
    rules
        .move_by_type(&mut positions, "withdrawal", dec!(50))
        .unwrap();
    assert_eq!(positions[index("balance")], dec!(150));
    rules
        .move_by_type(&mut positions, "fee", dec!(-5.00))
        .unwrap();
    assert_eq!(positions[index("balance")], dec!(155));
    assert_eq!(positions[index("fees_charged")], dec!(-5));
}

#[test]
fn an_internal_type_is_refused() {
    let rules = PositionRules::new(&product());
    let internal = product()
        .transaction_types
        .iter()
        .find(|t| t.internal)
        .unwrap()
        .name
        .clone();
    let mut positions = vec![Decimal::ZERO; product().positions.len()];
    assert!(matches!(
        rules.move_by_type(&mut positions, &internal, dec!(1)),
        Err(ReconError::UnknownPostingType(_))
    ));
}
