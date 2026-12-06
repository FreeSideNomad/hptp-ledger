//! The deployment's product: one version per deployment (`PRODUCT_PATH`).
use crate::LedgerError;
use std::path::Path;
use transaction_rules::{AccountType, AccountTypeRuntime};

/// The runtime of the product JSON file at `path`.
pub fn load(path: &Path) -> Result<AccountTypeRuntime, LedgerError> {
    let json = std::fs::read_to_string(path)
        .map_err(|e| LedgerError::Engine(format!("{}: {e}", path.display())))?;
    let product: AccountType = serde_json::from_str(&json)
        .map_err(|e| LedgerError::Engine(format!("{}: {e}", path.display())))?;
    Ok(AccountTypeRuntime::new(product)?)
}

/// A fingerprint of the whole product: its JSON with keys sorted, hashed with 64-bit FNV-1a.
/// Two products with the same version and shape but different formulas differ here.
pub fn fingerprint(rt: &AccountTypeRuntime) -> Result<String, LedgerError> {
    // serde_json::Value keeps object keys sorted, so the text is the same for equal products
    let text = serde_json::to_string(&serde_json::to_value(rt.product())?)?;
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in text.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    Ok(format!("{h:016x}"))
}
