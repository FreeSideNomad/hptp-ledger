//! The reference model of the load harness: what the ledger must hold and publish, computed from
//! the business rules alone (`docs/business/deposit-account.md`, `docs/design/deposit-product.md`
//! product version 2, and the decisions of the per-account day-end index). It never reads the
//! engine, the product file or any hptp-ledger crate; its only dependencies are `rust_decimal`,
//! `jiff` and `uuid`.
//!
//! The driver feeds it, per account and in the order it ran them, every accepted command
//! ([`Model::post`]), every clock move ([`Model::roll`]) and every failure event of the fault
//! schedule ([`Model::flag`], [`Model::announce`], [`Model::clear`], [`Model::cancel`]). Each
//! operation returns its expected events and files them by booking day, where the verifier reads
//! them as multisets ([`Model::expected`]).

mod account;
mod expected;
mod rules;

use std::collections::{BTreeMap, BTreeSet};

use jiff::civil::Date;
use rust_decimal::Decimal;
use uuid::Uuid;

use account::Account;
pub use expected::{
    EventType, Expected, Item, Positions, Posting, PostingType, Reason, month, multiset,
};
pub use rules::SENTINEL;

/// A deposit or a withdrawal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Deposit,
    Withdrawal,
}

/// A customer command as the driver sent it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cmd {
    pub txn_id: Uuid,
    pub kind: Kind,
    pub amount: Decimal,
    pub value_date: Date,
}

/// Where a roll books its days: each on its own day, or, once the account's failure was
/// announced, all on the repair day with `late: true` (index item 6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Booking {
    OwnDay,
    Late(Date),
}

/// An account's day-end state, as the ledger's repair read and the read store report it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AccountState {
    /// The day not yet closed.
    pub open_day: Date,
    /// The last day closed.
    pub closed_through: Option<Date>,
    /// The last day announced failed; kept after a repair, as the ledger keeps it.
    pub failed_through: Option<Date>,
    /// The ledger's flag (`account.day_end_failed`): the open day its day-end failed on, while the
    /// account is flagged. Not a consumer's `failed_day` (contract 4's `since` of the last
    /// `day_end_failed` applied).
    pub failed_day: Option<Date>,
}

/// Every account the driver opened, keyed by its opening `txn_id`.
#[derive(Default)]
pub struct Model {
    accounts: BTreeMap<Uuid, Account>,
}

impl Model {
    pub fn new() -> Model {
        Model::default()
    }

    fn account(&mut self, key: Uuid) -> &mut Account {
        self.accounts
            .get_mut(&key)
            .unwrap_or_else(|| panic!("no account opened by {key}"))
    }

    fn get(&self, key: Uuid) -> &Account {
        self.accounts
            .get(&key)
            .unwrap_or_else(|| panic!("no account opened by {key}"))
    }

    /// Opens an account: `account_opened`, booked on `opened_on`.
    pub fn open(&mut self, key: Uuid, transit: i32, opened_on: Date) -> Vec<Expected> {
        assert!(!self.accounts.contains_key(&key), "{key} opened twice");
        let mut account = Account::open(transit, opened_on);
        let event = Expected::AccountOpened {
            txn_id: key,
            opened_on,
        };
        account.record(opened_on, event.clone());
        self.accounts.insert(key, account);
        vec![event]
    }

    /// An account as the worked examples state it (deposit-product.md, "Acceptance tests"):
    /// started on `start` in an earlier month, open on `open_day` (a first of a month) with
    /// `balance`, nothing accrued, the minimum at the sentinel. Publishes nothing. The balance is
    /// set without a posting, so for a seeded account [`Model::postings`] do not sum to the
    /// balance position (they sum to its change since `open_day`).
    pub fn seed(&mut self, key: Uuid, transit: i32, start: Date, open_day: Date, balance: Decimal) {
        assert!(!self.accounts.contains_key(&key), "{key} opened twice");
        self.accounts
            .insert(key, Account::seed(transit, start, open_day, balance));
    }

    /// A deposit or withdrawal, accepted on `accepted` and run on `business`: the posting and its
    /// adjustments, or one `transaction_rejected`, booked on `business`. If `business` is after
    /// the open day, the account rolls first, as the ledger rolls it (index item 5), and the
    /// roll's events come first in the result. A malformed amount returns nothing: the HTTP API
    /// answers it `400` and nothing is recorded.
    pub fn post(&mut self, key: Uuid, cmd: Cmd, accepted: Date, business: Date) -> Vec<Expected> {
        self.account(key).post(cmd, accepted, business)
    }

    /// Closes every day from the open day to the day before `to`.
    pub fn roll(&mut self, key: Uuid, to: Date, booking: Booking) -> Vec<Expected> {
        self.account(key).roll(to, booking)
    }

    /// The fault schedule says the account's day-end could not be computed after its last
    /// command on `day` (its open day).
    pub fn flag(&mut self, key: Uuid, day: Date) {
        self.account(key).flag(day);
    }

    /// The sweep after the midnight before `run_date` finds the account still flagged:
    /// `day_end_failed`, booked on `run_date`.
    pub fn announce(&mut self, key: Uuid, run_date: Date) -> Expected {
        self.account(key).announce(run_date)
    }

    /// An operator cancels a parked posting: `transaction_rejected`, `cancelled_by_operator`,
    /// booked on `booking`.
    pub fn cancel(&mut self, key: Uuid, txn_id: Uuid, booking: Date) -> Expected {
        self.account(key).cancel(txn_id, booking)
    }

    /// The flag is cleared (by a fix before any announcement): the account's days are booked on
    /// their own days. It also ends an announcement, so later rolls are on their own days.
    pub fn clear(&mut self, key: Uuid) {
        self.account(key).clear();
    }

    /// The seven positions now.
    pub fn positions(&self, key: Uuid) -> Positions {
        self.get(key).positions()
    }

    /// The booked balance (all postings, whatever their value date).
    pub fn balance(&self, key: Uuid) -> Decimal {
        self.get(key).positions().balance
    }

    /// Every posting the ledger must hold for the account, in the order the model booked them.
    pub fn postings(&self, key: Uuid) -> Vec<Posting> {
        self.get(key).postings().to_vec()
    }

    /// The account's transit and `opened_on` (for the totals per transit and day, V6 to V8).
    pub fn opened(&self, key: Uuid) -> (i32, Date) {
        let a = self.get(key);
        (a.transit, a.opened_on)
    }

    pub fn state(&self, key: Uuid) -> AccountState {
        self.get(key).state()
    }

    /// The accounts open in `transit` on `day`: those with `opened_on <= day` (index,
    /// "Completeness": the GL counts T's accounts on D from `account_opened`).
    pub fn counted(&self, transit: i32, day: Date) -> BTreeSet<Uuid> {
        self.accounts
            .iter()
            .filter(|(_, a)| a.transit == transit && a.opened_on <= day)
            .map(|(k, _)| *k)
            .collect()
    }

    /// The multiset of events expected for the account on booking day `booking`.
    pub fn expected(&self, key: Uuid, booking: Date) -> BTreeMap<Expected, u32> {
        self.get(key).expected(booking)
    }

    /// Every account's key.
    pub fn accounts(&self) -> impl Iterator<Item = Uuid> + '_ {
        self.accounts.keys().copied()
    }

    /// Drops the expected events of booking days up to `through`, once verified, to bound the
    /// model's memory in long runs. Positions and postings are kept.
    pub fn forget_through(&mut self, through: Date) {
        for account in self.accounts.values_mut() {
            account.forget_through(through);
        }
    }
}
