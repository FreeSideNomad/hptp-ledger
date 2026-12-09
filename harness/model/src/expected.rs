//! What the model expects the ledger to publish and hold: the events V2 compares, with exactly
//! V2's fields (plan 10 spec, "Verifying a run"), the positions and the postings.
//!
//! Event and posting type names are the index's "Events" table and deposit-product.md's
//! "Transaction types" and "Postings and events".

use std::collections::BTreeMap;

use jiff::civil::Date;
use rust_decimal::Decimal;
use uuid::Uuid;

/// The kinds of posting events (index, "Events"; deposit-product.md, "Postings and events").
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum EventType {
    Deposited,
    Withdrawn,
    InterestAccrued,
    InterestAdjusted,
    InterestCapitalised,
    TaxWithheld,
    FeeCharged,
    FeeWaived,
    MonthEndAdjusted,
}

impl EventType {
    pub fn as_str(self) -> &'static str {
        match self {
            EventType::Deposited => "deposited",
            EventType::Withdrawn => "withdrawn",
            EventType::InterestAccrued => "interest_accrued",
            EventType::InterestAdjusted => "interest_adjusted",
            EventType::InterestCapitalised => "interest_capitalised",
            EventType::TaxWithheld => "tax_withheld",
            EventType::FeeCharged => "fee_charged",
            EventType::FeeWaived => "fee_waived",
            EventType::MonthEndAdjusted => "month_end_adjusted",
        }
    }
}

/// The published posting types (deposit-product.md, "Transaction types"). The internal
/// `lower_min` and `reset_min` are never published, so they have no variant.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PostingType {
    Deposit,
    Withdrawal,
    Accrual,
    Capitalise,
    WithholdingTax,
    FeeWaived,
    Fee,
}

impl PostingType {
    pub fn as_str(self) -> &'static str {
        match self {
            PostingType::Deposit => "deposit",
            PostingType::Withdrawal => "withdrawal",
            PostingType::Accrual => "accrual",
            PostingType::Capitalise => "capitalise",
            PostingType::WithholdingTax => "withholding_tax",
            PostingType::FeeWaived => "fee_waived",
            PostingType::Fee => "fee",
        }
    }

    /// The event a posting of this type publishes (deposit-product.md, "Postings and events").
    pub fn event(self, adjustment: bool) -> EventType {
        match (self, adjustment) {
            (PostingType::Deposit, _) => EventType::Deposited,
            (PostingType::Withdrawal, _) => EventType::Withdrawn,
            (PostingType::Accrual, false) => EventType::InterestAccrued,
            (PostingType::Accrual, true) => EventType::InterestAdjusted,
            (_, true) => EventType::MonthEndAdjusted,
            (PostingType::Capitalise, false) => EventType::InterestCapitalised,
            (PostingType::WithholdingTax, false) => EventType::TaxWithheld,
            (PostingType::Fee, false) => EventType::FeeCharged,
            (PostingType::FeeWaived, false) => EventType::FeeWaived,
        }
    }

    /// The `item` of a `month_end_adjusted` for this type, if it has one.
    pub fn item(self) -> Option<Item> {
        match self {
            PostingType::Capitalise => Some(Item::InterestCapitalised),
            PostingType::WithholdingTax => Some(Item::TaxWithheld),
            PostingType::Fee => Some(Item::FeeCharged),
            PostingType::FeeWaived => Some(Item::FeeWaived),
            _ => None,
        }
    }
}

/// `month_end_adjusted`'s `item` (deposit-account.md, "What the platform reports").
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Item {
    InterestCapitalised,
    TaxWithheld,
    FeeCharged,
    FeeWaived,
}

impl Item {
    pub fn as_str(self) -> &'static str {
        match self {
            Item::InterestCapitalised => "interest_capitalised",
            Item::TaxWithheld => "tax_withheld",
            Item::FeeCharged => "fee_charged",
            Item::FeeWaived => "fee_waived",
        }
    }

    pub fn posting_type(self) -> PostingType {
        match self {
            Item::InterestCapitalised => PostingType::Capitalise,
            Item::TaxWithheld => PostingType::WithholdingTax,
            Item::FeeCharged => PostingType::Fee,
            Item::FeeWaived => PostingType::FeeWaived,
        }
    }
}

/// The rejection reasons the model produces (plan 10 spec, "Rejections"; index item 7 for the
/// operator's cancel). `invalid_amount` is answered `400` by the HTTP API and never recorded, and
/// no account closes in this platform, so the model never expects either.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Reason {
    InvalidValueDate,
    InsufficientFunds,
    CancelledByOperator,
}

impl Reason {
    pub fn as_str(self) -> &'static str {
        match self {
            Reason::InvalidValueDate => "invalid_value_date",
            Reason::InsufficientFunds => "insufficient_funds",
            Reason::CancelledByOperator => "cancelled_by_operator",
        }
    }
}

/// The seven product positions, by name (deposit-product.md, "Positions").
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Positions {
    pub balance: Decimal,
    pub accrued: Decimal,
    pub interest_paid: Decimal,
    pub tax_withheld: Decimal,
    pub fees_charged: Decimal,
    pub fees_waived: Decimal,
    pub min_monthly_balance: Decimal,
}

impl Positions {
    /// The positions as `day_closed` names them.
    pub fn by_name(&self) -> [(&'static str, Decimal); 7] {
        [
            ("balance", self.balance),
            ("accrued", self.accrued),
            ("interest_paid", self.interest_paid),
            ("tax_withheld", self.tax_withheld),
            ("fees_charged", self.fees_charged),
            ("fees_waived", self.fees_waived),
            ("min_monthly_balance", self.min_monthly_balance),
        ]
    }

    /// Applies one posting, each type to its positions in its own direction
    /// (deposit-product.md, "Transaction types": the postings column).
    pub(crate) fn apply(&mut self, posting_type: PostingType, amount: Decimal) {
        match posting_type {
            PostingType::Deposit => self.balance += amount,
            PostingType::Withdrawal => self.balance -= amount,
            PostingType::Accrual => self.accrued += amount,
            PostingType::Capitalise => {
                self.balance += amount;
                self.accrued -= amount;
                self.interest_paid += amount;
            }
            PostingType::WithholdingTax => {
                self.balance -= amount;
                self.tax_withheld += amount;
            }
            PostingType::FeeWaived => self.fees_waived += amount,
            PostingType::Fee => {
                self.balance -= amount;
                self.fees_charged += amount;
            }
        }
    }
}

/// One posting the ledger must hold (for V4 and V6).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Posting {
    pub booking_date: Date,
    pub value_date: Date,
    pub posting_type: PostingType,
    /// Signed in its type's own direction: a `fee` adjustment of −5.00 is a refund.
    pub amount: Decimal,
    pub adjustment: bool,
    /// The command's id; `None` for scheduled postings.
    pub txn_id: Option<Uuid>,
}

impl Posting {
    /// The event this posting publishes.
    pub fn expected(&self) -> Expected {
        Expected::Posted {
            event: self.posting_type.event(self.adjustment),
            posting_type: self.posting_type,
            value_date: self.value_date,
            amount: self.amount,
            adjustment: self.adjustment,
            item: if self.adjustment {
                self.posting_type.item()
            } else {
                None
            },
            // OPEN: business, "What the platform reports", gives `interest_capitalised`,
            // `tax_withheld` and `fee_*` a month; the index adds `month` to `month_end_adjusted`
            // only, so ordinary month-end events expect none (their value date is the month-end).
            month: if self.adjustment && self.posting_type.item().is_some() {
                Some(month(self.value_date))
            } else {
                None
            },
            txn_id: self.txn_id,
        }
    }
}

/// `YYYY-MM` of a date (index, "Events": `month_end_adjusted.month`).
pub fn month(day: Date) -> String {
    format!("{:04}-{:02}", day.year(), day.month())
}

/// One expected event, with exactly the fields V2 compares (plan 10 spec, "Verifying a run").
/// Its account and booking day are where the model files it, not fields of its own.
/// Amounts and positions are `Decimal`, so 5.0 and 5.00 compare equal.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Expected {
    /// `account_opened`: the opening command's `txn_id` and `opened_on`.
    // OPEN: V2 names `account_opened` without fields; the model expects `txn_id` and `opened_on`
    // and leaves `product` and `product_version` out (it knows no product in force).
    AccountOpened { txn_id: Uuid, opened_on: Date },
    /// A posting event: `deposited` … `month_end_adjusted`.
    Posted {
        event: EventType,
        posting_type: PostingType,
        value_date: Date,
        amount: Decimal,
        adjustment: bool,
        item: Option<Item>,
        month: Option<String>,
        txn_id: Option<Uuid>,
    },
    /// `transaction_rejected`.
    Rejected { txn_id: Uuid, reason: Reason },
    /// `day_closed`: the day, every position after it, and whether a repair booked it late.
    DayClosed {
        day: Date,
        positions: Positions,
        late: bool,
    },
    /// `day_end_failed`.
    DayEndFailed { day: Date, since: Date },
}

/// A multiset of events, so comparison ignores their order.
pub fn multiset(events: impl IntoIterator<Item = Expected>) -> BTreeMap<Expected, u32> {
    let mut bag = BTreeMap::new();
    for e in events {
        *bag.entry(e).or_insert(0) += 1;
    }
    bag
}
