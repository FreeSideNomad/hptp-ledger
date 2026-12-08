//! Versioned mapping rules (plan 8, "Mapping rules"): a posting maps to one debit and one
//! credit GL account by its account's product and its posting type, with the rule whose
//! `effective_from` is the latest on or before its booking date.
use crate::GlError;
use crate::line::Line;
use jiff::civil::Date;
use rust_decimal::Decimal;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    rules: Vec<Rule>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rule {
    product: String,
    posting_type: String,
    effective_from: Date,
    debit: String,
    credit: String,
}

/// The two sides of one posting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub debit: String,
    pub credit: String,
    /// The posting's amount, unsigned.
    pub gl_amount: Decimal,
    /// The `effective_from` of the rule applied.
    pub effective_from: Date,
}

#[derive(Debug, Clone)]
pub struct Rules {
    /// (product, posting type) → (effective_from → (debit, credit)).
    by_type: BTreeMap<(String, String), BTreeMap<Date, (String, String)>>,
    sha256: String,
}

impl Rules {
    /// Read and check the rules file at `path`.
    pub fn load(path: &Path) -> Result<Rules, GlError> {
        let bytes =
            std::fs::read(path).map_err(|e| GlError::Rules(format!("{}: {e}", path.display())))?;
        let file: File = serde_json::from_slice(&bytes)
            .map_err(|e| GlError::Rules(format!("{}: {e}", path.display())))?;
        let mut by_type: BTreeMap<_, BTreeMap<_, _>> = BTreeMap::new();
        for r in file.rules {
            if r.debit.is_empty() || r.credit.is_empty() || r.debit == r.credit {
                return Err(GlError::Rules(format!(
                    "{} {} from {}: two different accounts are needed",
                    r.product, r.posting_type, r.effective_from
                )));
            }
            let versions = by_type
                .entry((r.product.clone(), r.posting_type.clone()))
                .or_default();
            if versions
                .insert(r.effective_from, (r.debit, r.credit))
                .is_some()
            {
                return Err(GlError::Rules(format!(
                    "{} {}: two rules from {}",
                    r.product, r.posting_type, r.effective_from
                )));
            }
        }
        Ok(Rules {
            by_type,
            sha256: ledger::events::hash(&bytes),
        })
    }

    /// The SHA-256 of the rules file's bytes, for the manifest.
    pub fn sha256(&self) -> &str {
        &self.sha256
    }

    fn rule(
        &self,
        product: &str,
        posting_type: &str,
        day: Date,
    ) -> Option<(Date, &(String, String))> {
        self.by_type
            .get(&(product.to_string(), posting_type.to_string()))?
            .range(..=day)
            .next_back()
            .map(|(d, sides)| (*d, sides))
    }

    /// Map `line` of an account of `product`. A negative amount swaps the sides.
    pub fn entry(&self, product: &str, line: &Line) -> Result<Entry, GlError> {
        let (effective_from, (debit, credit)) = self
            .rule(product, &line.posting_type, line.booking_date)
            .ok_or_else(|| GlError::NoRule {
                product: product.into(),
                posting_type: line.posting_type.clone(),
                booking_date: Some(line.booking_date),
            })?;
        let (debit, credit) = if line.amount.is_sign_negative() && !line.amount.is_zero() {
            (credit, debit)
        } else {
            (debit, credit)
        };
        Ok(Entry {
            debit: debit.clone(),
            credit: credit.clone(),
            gl_amount: line.amount.abs(),
            effective_from,
        })
    }

    /// The start check (addition 3): every one of `types` of `product` has a rule in effect on
    /// `day`, or, with no day known, has a rule at all.
    pub fn check(&self, product: &str, types: &[&str], day: Option<Date>) -> Result<(), GlError> {
        for t in types {
            let covered = match day {
                Some(d) => self.rule(product, t, d).is_some(),
                None => self
                    .by_type
                    .contains_key(&(product.to_string(), (*t).to_string())),
            };
            if !covered {
                return Err(GlError::NoRule {
                    product: product.into(),
                    posting_type: (*t).into(),
                    booking_date: day,
                });
            }
        }
        Ok(())
    }
}
