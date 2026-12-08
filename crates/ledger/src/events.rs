//! Outbox events, as in the index's "Events" contract.
use crate::LedgerError;
use jiff::Timestamp;
use jiff::civil::Date;
use rust_decimal::Decimal;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use transaction_rules::{AccountType, Transaction};
use uuid::Uuid;

/// One outbox row.
#[derive(Debug, Clone, PartialEq)]
pub struct OutboxRow {
    pub event_id: String,
    pub account_id: i64,
    pub transit_id: i32,
    /// The event, serialised once: the bytes stored, published and hashed (contract 1).
    pub payload: String,
}

/// The event type of a posting, and for a month-end adjustment the item it adjusts.
pub fn posting_event_type(
    posting_type: &str,
    adjustment: bool,
) -> Result<(&'static str, Option<&'static str>), LedgerError> {
    let base = match posting_type {
        "deposit" => "deposited",
        "withdrawal" => "withdrawn",
        "accrual" => "interest_accrued",
        "capitalise" => "interest_capitalised",
        "withholding_tax" => "tax_withheld",
        "fee" => "fee_charged",
        "fee_waived" => "fee_waived",
        other => {
            return Err(LedgerError::Engine(format!(
                "no event for posting type {other}"
            )));
        }
    };
    Ok(match (posting_type, adjustment) {
        (_, false) => (base, None),
        ("accrual", true) => ("interest_adjusted", None),
        ("capitalise" | "withholding_tax" | "fee" | "fee_waived", true) => {
            ("month_end_adjusted", Some(base))
        }
        _ => {
            return Err(LedgerError::Engine(format!(
                "no event for an adjustment of {posting_type}"
            )));
        }
    })
}

/// SHA-256 of `bytes`, as 64 lowercase hexadecimal characters: the event chain's hash
/// (contract 1).
pub fn hash(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// The events of one account, numbered from the account's last version and linked from its
/// last hash (contract 1): each event's `prev_hash` is the hash of the previous event's bytes.
#[derive(Debug)]
pub struct AccountEvents {
    account_id: i64,
    transit_id: i32,
    recorded_at: Timestamp,
    version: i64,
    last_hash: Option<String>,
    pub rows: Vec<OutboxRow>,
}

impl AccountEvents {
    /// Events after `version`, the account's last event version (0 for a new account), whose
    /// event has the hash `last_hash` (`None` for a new account, or one whose events were written
    /// before the chain existed).
    pub fn new(
        account_id: i64,
        transit_id: i32,
        version: i64,
        last_hash: Option<String>,
        recorded_at: Timestamp,
    ) -> Self {
        AccountEvents {
            account_id,
            transit_id,
            recorded_at,
            version,
            last_hash,
            rows: Vec::new(),
        }
    }

    /// The hash of the last event: the account's `last_hash` to store with its update.
    pub fn last_hash(&self) -> Option<String> {
        self.last_hash.clone()
    }

    /// The version of the last event, or the starting version if there is none.
    pub fn version(&self) -> i64 {
        self.version
    }

    fn push(&mut self, event_type: &str, booking_date: Date, fields: Map<String, Value>) {
        self.version += 1;
        let mut payload = Map::new();
        payload.insert(
            "event_id".into(),
            json!(format!("{}:{}", self.account_id, self.version)),
        );
        payload.insert("event_type".into(), json!(event_type));
        payload.insert("account_id".into(), json!(self.account_id));
        payload.insert("transit_id".into(), json!(self.transit_id));
        payload.insert("version".into(), json!(self.version));
        payload.insert("booking_date".into(), json!(booking_date.to_string()));
        payload.insert("recorded_at".into(), json!(self.recorded_at.to_string()));
        payload.extend(fields);
        payload.insert("prev_hash".into(), json!(self.last_hash));
        let bytes = Value::Object(payload).to_string();
        self.last_hash = Some(hash(bytes.as_bytes()));
        self.rows.push(OutboxRow {
            event_id: format!("{}:{}", self.account_id, self.version),
            account_id: self.account_id,
            transit_id: self.transit_id,
            payload: bytes,
        });
    }

    /// `txn_id` is the opening command's: with asynchronous intake it is how the client learns
    /// its new account's id.
    pub fn account_opened(
        &mut self,
        product: &str,
        product_version: u32,
        opened_on: Date,
        txn_id: Uuid,
    ) {
        let fields = obj(json!({
            "product": product,
            "product_version": product_version,
            "opened_on": opened_on.to_string(),
            "txn_id": txn_id,
        }));
        self.push("account_opened", opened_on, fields);
    }

    /// One event per posting, in the order given.
    pub fn postings(
        &mut self,
        product: &AccountType,
        booking_date: Date,
        txn_id: Option<Uuid>,
        postings: &[Transaction],
    ) -> Result<(), LedgerError> {
        for t in postings {
            let name = product
                .transaction_type_name(t.transaction_type)
                .ok_or_else(|| {
                    LedgerError::Engine(format!("unknown type {}", t.transaction_type))
                })?;
            let (event_type, item) = posting_event_type(name, t.adjustment)?;
            let mut fields = obj(json!({
                "value_date": t.value_date.to_string(),
                "posting_type": name,
                "amount": t.amount.to_string(),
                "adjustment": t.adjustment,
                "sequence": t.sequence,
                "parent_sequence": t.parent,
                "txn_id": txn_id,
            }));
            if let Some(item) = item {
                fields.insert("item".into(), json!(item));
                fields.insert(
                    "month".into(),
                    json!(t.value_date.strftime("%Y-%m").to_string()),
                );
            }
            self.push(event_type, booking_date, fields);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn rejected(
        &mut self,
        booking_date: Date,
        txn_id: Uuid,
        posting_type: &str,
        amount: Decimal,
        value_date: Date,
        reason: &str,
        rule: &str,
    ) {
        let fields = obj(json!({
            "txn_id": txn_id,
            "posting_type": posting_type,
            "amount": amount.to_string(),
            "value_date": value_date.to_string(),
            "reason": reason,
            "rule": rule,
        }));
        self.push("transaction_rejected", booking_date, fields);
    }

    /// `positions` in the product's position order.
    pub fn day_closed(
        &mut self,
        product: &AccountType,
        booking_date: Date,
        day: Date,
        positions: &[Decimal],
        late: bool,
    ) {
        let by_name: Map<String, Value> = product
            .positions
            .iter()
            .zip(positions)
            .map(|(n, v)| (n.clone(), json!(v.to_string())))
            .collect();
        let fields = obj(json!({ "day": day.to_string(), "positions": by_name, "late": late }));
        self.push("day_closed", booking_date, fields);
    }

    /// `day` is the last day announced as failed; `since` the first day the account has not
    /// closed (contract 4).
    pub fn day_end_failed(&mut self, booking_date: Date, day: Date, since: Date, reason: &str) {
        let fields = obj(json!({
            "day": day.to_string(),
            "since": since.to_string(),
            "reason": reason
        }));
        self.push("day_end_failed", booking_date, fields);
    }
}

fn obj(v: Value) -> Map<String, Value> {
    match v {
        Value::Object(m) => m,
        _ => unreachable!("an object literal"),
    }
}
