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

pub const T1: i32 = 1;
pub const T2: i32 = 2;

/// The `seen` timestamp of every test message.
pub fn seen() -> Timestamp {
    "2027-02-03T00:00:00Z".parse().unwrap()
}

/// Linked events of one account, serialised by the ledger's own `AccountEvents`.
pub struct Chain {
    pub events: AccountEvents,
    pub product: AccountType,
    sequence: u64,
    pub positions: Vec<Decimal>,
}

impl Chain {
    pub fn new(account_id: i64, transit_id: i32) -> Chain {
        let product = product();
        Chain {
            events: AccountEvents::new(account_id, transit_id, 0, None, Timestamp::UNIX_EPOCH),
            positions: vec![Decimal::ZERO; product.positions.len()],
            product,
            sequence: 0,
        }
    }

    pub fn open(mut self, day: Date) -> Chain {
        let p = &self.product;
        self.events
            .account_opened(&p.name, p.version, day, Uuid::nil());
        self
    }

    pub fn post(mut self, name: &str, amount: Decimal, day: Date, value_date: Date) -> Chain {
        self.sequence += 1;
        let t = posting(name, amount, value_date, self.sequence);
        let pr = recon::rules::PositionRules::new(&self.product);
        pr.move_by(
            &mut self.positions,
            &recon::posting::Posting {
                sequence: 0,
                booking_date: day,
                value_date,
                posting_type: name.into(),
                adjustment: false,
                amount,
            },
        )
        .unwrap();
        self.events
            .postings(&self.product, day, None, &[t])
            .unwrap();
        self
    }

    pub fn deposit(self, amount: Decimal, day: Date) -> Chain {
        self.post("deposit", amount, day, day)
    }

    pub fn reject(mut self, day: Date, reason: &str) -> Chain {
        self.events
            .rejected(day, Uuid::nil(), "withdrawal", dec!(1), day, reason, "rule");
        self
    }

    /// `day_closed` for `day`, booked on `day`, with the positions the postings so far give.
    pub fn close(self, day: Date) -> Chain {
        let positions = self.positions.clone();
        self.close_with(day, &positions)
    }

    pub fn close_with(mut self, day: Date, positions: &[Decimal]) -> Chain {
        self.events
            .day_closed(&self.product, day, day, positions, false);
        self
    }

    pub fn fail(mut self, booking_date: Date, day: Date, since: Date) -> Chain {
        self.events
            .day_end_failed(booking_date, day, since, "engine");
        self
    }

    pub fn rows(&self) -> Vec<String> {
        self.events.rows.iter().map(|r| r.payload.clone()).collect()
    }

    pub fn last_hash(&self) -> Option<String> {
        self.events.last_hash()
    }

    pub fn version(&self) -> i64 {
        self.events.version()
    }

    /// The ledger's read of this account now, with the postings booked on or after `from`.
    pub fn snapshot(&self, from: Date, open_day: Date) -> ledger::repair::AccountSnapshot {
        let mut postings = Vec::new();
        let mut opened_on = None;
        let mut transit_id = 0;
        let mut account_id = 0;
        for r in &self.events.rows {
            let v: serde_json::Value = serde_json::from_str(&r.payload).unwrap();
            transit_id = r.transit_id;
            account_id = r.account_id;
            if v["event_type"] == "account_opened" {
                opened_on = Some(v["opened_on"].as_str().unwrap().parse().unwrap());
            }
            if let Some(p) = recon::posting::Posting::from_event(r.payload.as_bytes()).unwrap() {
                if p.booking_date >= from {
                    postings.push(ledger::repair::SnapshotPosting {
                        sequence: p.sequence,
                        booking_date: p.booking_date,
                        value_date: p.value_date,
                        posting_type: p.posting_type,
                        amount: p.amount,
                        adjustment: p.adjustment,
                        parent_sequence: None,
                        txn_id: None,
                    });
                }
            }
        }
        ledger::repair::AccountSnapshot {
            account_id,
            transit_id,
            product: self.product.name.clone(),
            product_version: self.product.version as i32,
            opened_on: opened_on.unwrap(),
            open_day,
            failed_day: None,
            failed_through: None,
            version: self.version(),
            last_hash: self.last_hash(),
            positions: self
                .product
                .positions
                .iter()
                .cloned()
                .zip(self.positions.iter().copied())
                .collect(),
            postings,
        }
    }
}

/// A reconciler of product version 2 from 2027-02-01, with nothing reported.
pub fn recon() -> recon::state::Recon {
    recon::state::Recon::new(
        vec![product()],
        date(2027, 2, 1),
        std::collections::BTreeMap::new(),
    )
}

/// Feed every row of `chain` to `r`, keyed by its account.
pub fn feed(r: &mut recon::state::Recon, chain: &Chain) {
    for (row, bytes) in chain.events.rows.iter().zip(chain.rows()) {
        r.handle(&row.account_id.to_string(), bytes.as_bytes(), seen());
    }
}

impl Chain {
    /// `account_closed` booked on `day`: the chain's last event (the ledger's `AccountEvents` has
    /// no method for it).
    pub fn close_account(mut self, day: Date) -> Chain {
        let last = self.events.rows.last().unwrap().clone();
        let version = self.events.version() + 1;
        let v = serde_json::json!({
            "event_id": format!("{}:{version}", last.account_id),
            "event_type": "account_closed",
            "account_id": last.account_id,
            "transit_id": last.transit_id,
            "version": version,
            "booking_date": day.to_string(),
            "recorded_at": Timestamp::UNIX_EPOCH.to_string(),
            "prev_hash": ledger::events::hash(last.payload.as_bytes()),
        });
        self.events.rows.push(OutboxRow {
            event_id: format!("{}:{version}", last.account_id),
            account_id: last.account_id,
            transit_id: last.transit_id,
            payload: v.to_string(),
        });
        self
    }
}
