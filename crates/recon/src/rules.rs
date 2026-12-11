//! Which positions reconciliation can recompute from posting events, and how a posting moves them.
use crate::error::ReconError;
use crate::posting::Posting;
use ::readstore::body::REPORTABLE_POSITIONS;
use rust_decimal::Decimal;
use std::collections::{BTreeMap, HashMap};
use transaction_rules::{AccountType, Op, Timing};

/// The position rules of one product.
#[derive(Debug, Clone)]
pub struct PositionRules {
    positions: Vec<String>,
    /// Per non-internal type: (position index, +1 for `Credit`, −1 for `Debit`).
    moves: HashMap<String, Vec<(usize, Decimal)>>,
    checked: Vec<String>,
    checked_at: Vec<usize>,
}

/// The names of `product`'s positions that are both checked and reportable, in its order.
pub fn checked_reportable(product: &AccountType) -> Vec<String> {
    PositionRules::new(product)
        .checked_reportable()
        .into_iter()
        .map(|(_, n)| n.to_string())
        .collect()
}

impl PositionRules {
    /// The non-internal types' `Credit` and `Debit` rules. A position is checked when no internal
    /// type moves it and no type sets it.
    pub fn new(product: &AccountType) -> PositionRules {
        let at = |name: &str| product.positions.iter().position(|p| p == name);
        let mut moves = HashMap::new();
        let mut unchecked = vec![false; product.positions.len()];
        for t in &product.transaction_types {
            let mut m = Vec::new();
            for (op, position) in &t.rules {
                let Some(i) = at(position) else { continue };
                match op {
                    Op::Credit if !t.internal => m.push((i, Decimal::ONE)),
                    Op::Debit if !t.internal => m.push((i, Decimal::NEGATIVE_ONE)),
                    _ => unchecked[i] = true,
                }
            }
            if !t.internal {
                moves.insert(t.name.clone(), m);
            }
        }
        let checked_at: Vec<usize> = (0..product.positions.len())
            .filter(|i| !unchecked[*i])
            .collect();
        PositionRules {
            checked: checked_at
                .iter()
                .map(|i| product.positions[*i].clone())
                .collect(),
            checked_at,
            positions: product.positions.clone(),
            moves,
        }
    }

    /// The product's positions, in its order.
    pub fn positions(&self) -> &[String] {
        &self.positions
    }

    /// The positions compared at each `day_closed`, in the product's order.
    pub fn checked(&self) -> &[String] {
        &self.checked
    }

    /// The rules recon by query runs with (spec "Positions at X", start check): refused for a
    /// product with a schedule or instalment of any timing but `EndOfDay` (a `StartOfDay` one
    /// books X+1's start-of-day postings on X, and `Timing` may gain other variants), and for a
    /// product with a reportable position that is not checked.
    pub fn for_recon(product: &AccountType) -> Result<PositionRules, ReconError> {
        let refused = |why: String| ReconError::Config(format!("product {}: {why}", product.name));
        for s in &product.scheduled_transactions {
            if s.timing != Timing::EndOfDay {
                return Err(refused(format!(
                    "scheduled {} is {:?}, not EndOfDay",
                    s.transaction_type, s.timing
                )));
            }
        }
        let instalment = product.instalment.as_ref();
        if let Some(i) = instalment.filter(|i| i.timing != Timing::EndOfDay) {
            return Err(refused(format!(
                "instalment {} is {:?}, not EndOfDay",
                i.transaction_type, i.timing
            )));
        }
        let rules = PositionRules::new(product);
        for p in &product.positions {
            if REPORTABLE_POSITIONS.contains(&p.as_str()) && !rules.checked.contains(p) {
                return Err(refused(format!("reportable position {p} is not checked")));
            }
        }
        Ok(rules)
    }

    /// The positions both checked and in `readstore`'s `REPORTABLE_POSITIONS`, in the
    /// product's order, with their index.
    pub fn checked_reportable(&self) -> Vec<(usize, &str)> {
        self.checked_at
            .iter()
            .map(|i| (*i, self.positions[*i].as_str()))
            .filter(|(_, n)| REPORTABLE_POSITIONS.contains(n))
            .collect()
    }

    /// Move `positions` by `amount` of a posting of `posting_type`, signed by the type's
    /// rules.
    pub fn move_by_type(
        &self,
        positions: &mut [Decimal],
        posting_type: &str,
        amount: Decimal,
    ) -> Result<(), ReconError> {
        let m = self
            .moves
            .get(posting_type)
            .ok_or_else(|| ReconError::UnknownPostingType(posting_type.to_string()))?;
        for (i, sign) in m {
            positions[*i] += sign * amount;
        }
        Ok(())
    }

    /// Move `positions` by `p`'s amount, signed by its type's rules.
    pub fn move_by(&self, positions: &mut [Decimal], p: &Posting) -> Result<(), ReconError> {
        self.move_by_type(positions, &p.posting_type, p.amount)
    }

    /// Each checked position whose reported value is not the recomputed one: (position,
    /// reported, recomputed), in the product's order.
    pub fn breaks(
        &self,
        recomputed: &[Decimal],
        reported: &BTreeMap<String, Decimal>,
    ) -> Vec<(String, Option<Decimal>, Decimal)> {
        self.checked_at
            .iter()
            .filter_map(|i| {
                let name = &self.positions[*i];
                let r = reported.get(name).copied();
                (r != Some(recomputed[*i])).then(|| (name.clone(), r, recomputed[*i]))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use transaction_rules::InstalmentType;

    pub(crate) fn savings() -> AccountType {
        serde_json::from_str(include_str!("../../../products/everyday_savings.v2.json")).unwrap()
    }

    #[test]
    fn the_savings_product_is_accepted_with_its_reportable_positions() {
        let r = PositionRules::for_recon(&savings()).unwrap();
        let names: Vec<&str> = r.checked_reportable().into_iter().map(|(_, n)| n).collect();
        assert_eq!(
            names,
            [
                "balance",
                "interest_paid",
                "tax_withheld",
                "fees_charged",
                "fees_waived"
            ]
        );
        assert_eq!(r.checked_reportable()[1], (2, "interest_paid"));
        assert_eq!(checked_reportable(&savings()), names);
    }

    #[test]
    fn only_end_of_day_schedules_and_instalments_are_accepted() {
        let mut p = savings();
        p.instalment = Some(InstalmentType {
            timing: Timing::EndOfDay,
            schedule: "month_end".into(),
            transaction_type: "withdrawal".into(),
            solve_for_zero_position: "balance".into(),
            solve_for_date: "end".into(),
        });
        assert!(
            p.scheduled_transactions
                .iter()
                .all(|s| s.timing == Timing::EndOfDay)
        );
        assert!(PositionRules::for_recon(&p).is_ok());
    }

    #[test]
    fn a_start_of_day_schedule_is_refused() {
        let mut p = savings();
        p.scheduled_transactions[0].timing = Timing::StartOfDay;
        assert!(
            matches!(PositionRules::for_recon(&p), Err(ReconError::Config(m)) if m.contains("StartOfDay, not EndOfDay"))
        );
        let mut p = savings();
        p.instalment = Some(InstalmentType {
            timing: Timing::StartOfDay,
            schedule: "month_end".into(),
            transaction_type: "withdrawal".into(),
            solve_for_zero_position: "balance".into(),
            solve_for_date: "end".into(),
        });
        assert!(
            matches!(PositionRules::for_recon(&p), Err(ReconError::Config(m)) if m.contains("StartOfDay, not EndOfDay"))
        );
    }

    #[test]
    fn a_reportable_position_that_is_not_checked_is_refused() {
        // An internal type that moves `fees_waived` makes it unchecked.
        let mut p = savings();
        let t = p
            .transaction_types
            .iter_mut()
            .find(|t| t.name == "lower_min")
            .unwrap();
        t.rules.push((Op::Credit, "fees_waived".into()));
        assert!(
            matches!(PositionRules::for_recon(&p), Err(ReconError::Config(m)) if m.contains("fees_waived"))
        );
        // So does a `Set` of `balance` by a non-internal type.
        let mut p = savings();
        p.add_transaction_type("reset", false).set("balance");
        assert!(
            matches!(PositionRules::for_recon(&p), Err(ReconError::Config(m)) if m.contains("balance"))
        );
    }

    #[test]
    fn move_by_type_signs_by_the_rules_and_refuses_an_unknown_type() {
        let r = PositionRules::new(&savings());
        let mut pos = vec![Decimal::ZERO; r.positions().len()];
        r.move_by_type(&mut pos, "deposit", dec!(100)).unwrap();
        r.move_by_type(&mut pos, "fee", dec!(5)).unwrap();
        r.move_by_type(&mut pos, "capitalise", dec!(2)).unwrap();
        assert_eq!(pos[..5], [dec!(97), dec!(-2), dec!(2), dec!(0), dec!(5)]);
        assert_eq!(
            r.move_by_type(&mut pos, "lower_min", dec!(1)),
            Err(ReconError::UnknownPostingType("lower_min".into()))
        );
        assert_eq!(
            r.move_by_type(&mut pos, "invented", dec!(1)),
            Err(ReconError::UnknownPostingType("invented".into()))
        );
    }
}
