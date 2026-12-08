//! Which positions reconciliation can recompute from posting events, and how a posting moves them.
use crate::error::ReconError;
use crate::posting::Posting;
use rust_decimal::Decimal;
use std::collections::{BTreeMap, HashMap};
use transaction_rules::{AccountType, Op};

/// The position rules of one product.
#[derive(Debug, Clone)]
pub struct PositionRules {
    positions: Vec<String>,
    /// Per non-internal type: (position index, +1 for `Credit`, −1 for `Debit`).
    moves: HashMap<String, Vec<(usize, Decimal)>>,
    checked: Vec<String>,
    checked_at: Vec<usize>,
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

    /// Move `positions` by `p`'s amount, signed by its type's rules.
    pub fn move_by(&self, positions: &mut [Decimal], p: &Posting) -> Result<(), ReconError> {
        let m = self
            .moves
            .get(&p.posting_type)
            .ok_or_else(|| ReconError::UnknownPostingType(p.posting_type.clone()))?;
        for (i, sign) in m {
            positions[*i] += sign * p.amount;
        }
        Ok(())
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
