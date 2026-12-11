//! What recon by query reads from each store (plan 9b, "Reads"): the shapes the readers return
//! and the comparisons take.
use crate::rules::PositionRules;
use jiff::civil::Date;
use rust_decimal::Decimal;
use std::collections::BTreeMap;

/// One group of the ledger's day summary: an account's postings booked on D of one type,
/// adjustment, value date and sign.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SummaryRow {
    pub account_id: i64,
    pub product: String,
    pub product_version: i32,
    pub posting_type: String,
    pub adjustment: bool,
    pub value_date: Date,
    /// Whether the group's amounts are negative (`amount < 0`); zero is not negative.
    pub negative: bool,
    pub count: u64,
    pub sum: Decimal,
}

/// One account's positions in the ledger, as read for the positions comparison.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerAccount {
    pub id: i64,
    pub product: String,
    pub product_version: i32,
    /// The current `open_day`, read with the positions: the ledger has finished day-end for X
    /// once it is after X.
    pub open_day: Date,
    /// `engine_state.positions`, in the product's order.
    pub positions: Vec<Decimal>,
    /// The X `later` was read for: the read store's X when the account was read.
    pub as_of: Date,
    /// The postings booked after `as_of`: (`booking_date`, posting type, sum).
    pub later: Vec<(Date, String, Decimal)>,
}

/// The read store's `positions_as_of`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreAsOf {
    pub version: i64,
    /// The applied `day_closed`'s day; `None` after a repair snapshot.
    pub day: Option<Date>,
    /// The applied `day_closed`'s `late`; `None` after a repair snapshot, or in a document
    /// written before the field existed.
    pub late: Option<bool>,
}

/// One read-store `accounts` document, as recon reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreAccount {
    pub id: i64,
    pub rev: i64,
    pub opened_on: Option<Date>,
    pub closed_through: Option<Date>,
    pub diverged: bool,
    /// The reportable positions, by name.
    pub positions: BTreeMap<String, Decimal>,
    pub as_of: Option<StoreAsOf>,
}

impl StoreAccount {
    /// Ready for D: closed through D or later, and not diverged.
    pub fn ready(&self, day: Date) -> bool {
        !self.diverged && self.closed_through.is_some_and(|c| c >= day)
    }
}

/// The read store's postings of a day: (account, posting type, adjustment) → (count, sum).
pub type StorePostings = BTreeMap<(i64, String, bool), (u64, Decimal)>;

/// One GL day: the manifest's `accounts` and `rules`, and `accounts.parquet`'s rows.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct GlDay {
    /// The accounts the GL counted on the day.
    pub accounts: Vec<i64>,
    /// The SHA-256 of the rules file the GL mapped the day with.
    pub rules: String,
    /// (`account_id`, `gl_account`) → (debit, credit, legs).
    pub rows: BTreeMap<(i64, String), (Decimal, Decimal, i64)>,
    /// Files whose length or SHA-256 differs from the manifest.
    pub damaged: Vec<String>,
}

/// The position rules of every product recon runs, by (name, version).
pub type ProductRules = BTreeMap<(String, i32), PositionRules>;
