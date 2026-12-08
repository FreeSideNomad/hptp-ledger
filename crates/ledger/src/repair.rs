//! The ledger's read of one account for a consumer whose event chain broke for it (contract 3).
//! The consumer replaces what it holds for the account with the snapshot and goes on from its
//! `version` and `last_hash` under contract 1's table.
//!
//! Consumers call it on the primary, with a role that may only select from `account` and
//! `ledger_entry`: one account, two indexed queries, only when a chain breaks.
use crate::LedgerError;
use jiff::civil::Date;
use rust_decimal::Decimal;
use tokio_postgres::{Client, IsolationLevel};
use transaction_rules::{AccountState, AccountType};
use uuid::Uuid;

/// One account as its last event left it.
#[derive(Debug, Clone, PartialEq)]
pub struct AccountSnapshot {
    pub account_id: i64,
    pub transit_id: i32,
    pub product: String,
    pub product_version: i32,
    pub opened_on: Date,
    /// The open business day: every day before it has been rolled.
    pub open_day: Date,
    /// The day of a `day_end_failed` the ledger has announced and not yet cleared. A failure
    /// not announced yet is not reported: it can still be fixed and booked on its own day.
    pub failed_day: Option<Date>,
    /// The last day the ledger announced as failed, cleared or not (contract 3): every day up
    /// to it is done for completeness (contract 4).
    pub failed_through: Option<Date>,
    /// The account's last event version.
    pub version: i64,
    /// The hash of that event (contract 1); `None` if it was written before the chain.
    pub last_hash: Option<String>,
    /// Every position now, named, in the product's order: the engine's current positions,
    /// today's postings included.
    pub positions: Vec<(String, Decimal)>,
    /// The postings booked on or after the date asked for, in sequence order.
    pub postings: Vec<SnapshotPosting>,
}

/// A stored posting, with the posting fields of the index's "Events".
#[derive(Debug, Clone, PartialEq)]
pub struct SnapshotPosting {
    pub sequence: i64,
    pub booking_date: Date,
    pub value_date: Date,
    pub posting_type: String,
    pub amount: Decimal,
    pub adjustment: bool,
    pub parent_sequence: Option<i64>,
    pub txn_id: Option<Uuid>,
}

fn date(s: String) -> Date {
    s.parse().expect("an ISO date from PostgreSQL")
}

/// Account `account_id`, with its postings booked on or after `from`, read in one snapshot
/// (repeatable read, read only); `None` if there is no such account. `product` must be the
/// account's: the same name and version, and the same shape as its stored state (the names and
/// order of positions and transaction types), or the read is refused with
/// [`LedgerError::Engine`].
pub async fn read_account(
    c: &mut Client,
    product: &AccountType,
    account_id: i64,
    from: Date,
) -> Result<Option<AccountSnapshot>, LedgerError> {
    let tx = c
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await?;
    let Some(a) = tx
        .query_opt(
            "SELECT transit_id, product, product_version, opened_on::text, open_day::text,
                    day_end_failed::text, failure_announced, version, last_hash, engine_state,
                    failed_through::text
             FROM account WHERE id = $1",
            &[&account_id],
        )
        .await?
    else {
        return Ok(None);
    };
    let rows = tx
        .query(
            "SELECT sequence, booking_date::text, value_date::text, txn_type, amount, adjustment,
                    parent_sequence, txn_id
             FROM ledger_entry WHERE account_id = $1 AND booking_date >= $2::text::date
             ORDER BY sequence",
            &[&account_id, &from.to_string()],
        )
        .await?;
    tx.commit().await?;

    let (name, version): (String, i32) = (a.get(1), a.get(2));
    let state: AccountState = serde_json::from_value(a.get(9))?;
    if name != product.name
        || version as u32 != product.version
        || state.shape != product.shape_hash()
    {
        return Err(LedgerError::Engine(format!(
            "account {account_id} is {name} version {version}, stored with another shape or \
             product than {} version {}",
            product.name, product.version
        )));
    }
    if state.positions.len() != product.positions.len() {
        return Err(LedgerError::Engine(format!(
            "account {account_id} has {} positions, {} has {}",
            state.positions.len(),
            product.name,
            product.positions.len()
        )));
    }
    let postings = rows
        .iter()
        .map(|r| {
            let t: i16 = r.get(3);
            let posting_type = product
                .transaction_type_name(t as u16)
                .ok_or_else(|| LedgerError::Engine(format!("unknown type {t}")))?
                .to_string();
            Ok(SnapshotPosting {
                sequence: r.get(0),
                booking_date: date(r.get(1)),
                value_date: date(r.get(2)),
                posting_type,
                amount: r.get(4),
                adjustment: r.get(5),
                parent_sequence: r.get(6),
                txn_id: r.get(7),
            })
        })
        .collect::<Result<Vec<_>, LedgerError>>()?;
    let announced: bool = a.get(6);
    Ok(Some(AccountSnapshot {
        account_id,
        transit_id: a.get(0),
        product: name,
        product_version: version,
        opened_on: date(a.get(3)),
        open_day: date(a.get(4)),
        failed_day: a
            .get::<_, Option<String>>(5)
            .filter(|_| announced)
            .map(date),
        failed_through: a.get::<_, Option<String>>(10).map(date),
        version: a.get(7),
        last_hash: a.get(8),
        positions: product
            .positions
            .iter()
            .cloned()
            .zip(state.positions)
            .collect(),
        postings,
    }))
}
