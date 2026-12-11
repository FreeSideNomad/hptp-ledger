//! SQL on the ledger's tables. Dates cross the wire as ISO text.
use crate::LedgerError;
use crate::events::OutboxRow;
use crate::prepared::Prepared;
use jiff::Timestamp;
use jiff::civil::Date;
use rust_decimal::Decimal;
use serde_json::Value;
use tokio_postgres::GenericClient;
use transaction_rules::Transaction;
use uuid::Uuid;

/// An account row, with its transit's time zone.
#[derive(Debug, Clone)]
pub struct AccountRow {
    pub id: i64,
    pub transit_id: i32,
    pub time_zone: String,
    pub product: String,
    pub opened_on: Date,
    pub open_day: Date,
    pub engine_state: Value,
    pub pending: Option<Value>,
    pub version: i64,
    pub day_end_failed: Option<Date>,
    pub failure_announced: bool,
    /// The last day announced as failed, never cleared (contract 4).
    pub failed_through: Option<Date>,
    /// The hash of the account's last event (contract 1); `None` before the chain.
    pub last_hash: Option<String>,
}

/// What a write changes on the account row.
#[derive(Debug, Clone)]
pub struct AccountUpdate {
    pub open_day: Date,
    pub engine_state: Value,
    pub pending: Option<Value>,
    pub version: i64,
    pub day_end_failed: Option<Date>,
    pub failure_announced: bool,
    pub failed_through: Option<Date>,
    pub last_hash: Option<String>,
}

fn date(s: String) -> Date {
    s.parse().expect("an ISO date from PostgreSQL")
}

/// Lock the account row (`FOR UPDATE`) and read it, or `None` if there is no such account.
pub async fn lock_account(
    c: &impl GenericClient,
    p: &Prepared,
    id: i64,
) -> Result<Option<AccountRow>, LedgerError> {
    let row = p
        .query_opt(
            c,
            "SELECT a.transit_id, t.time_zone, a.product, a.opened_on::text, a.open_day::text,
                    a.engine_state, a.pending, a.version, a.day_end_failed::text, a.failure_announced,
                    a.last_hash, a.failed_through::text
             FROM account a JOIN transit t ON t.id = a.transit_id
             WHERE a.id = $1
             FOR UPDATE OF a",
            &[&id],
        )
        .await?;
    Ok(row.map(|r| AccountRow {
        id,
        transit_id: r.get(0),
        time_zone: r.get(1),
        product: r.get(2),
        opened_on: date(r.get(3)),
        open_day: date(r.get(4)),
        engine_state: r.get(5),
        pending: r.get(6),
        version: r.get(7),
        day_end_failed: r.get::<_, Option<String>>(8).map(date),
        failure_announced: r.get(9),
        last_hash: r.get(10),
        failed_through: r.get::<_, Option<String>>(11).map(date),
    }))
}

/// Read the account row without a lock, with its `product_version`, or `None` if there is no
/// such account: the account views and dry-runs (`crate::query`, `crate::preview`), in a
/// read-only transaction. [`lock_account`]'s columns, then `product_version`.
pub async fn read_account(
    c: &impl GenericClient,
    p: &Prepared,
    id: i64,
) -> Result<Option<(AccountRow, i32)>, LedgerError> {
    let row = p
        .query_opt(
            c,
            "SELECT a.transit_id, t.time_zone, a.product, a.opened_on::text, a.open_day::text,
                    a.engine_state, a.pending, a.version, a.day_end_failed::text, a.failure_announced,
                    a.last_hash, a.failed_through::text, a.product_version
             FROM account a JOIN transit t ON t.id = a.transit_id
             WHERE a.id = $1",
            &[&id],
        )
        .await?;
    Ok(row.map(|r| {
        (
            AccountRow {
                id,
                transit_id: r.get(0),
                time_zone: r.get(1),
                product: r.get(2),
                opened_on: date(r.get(3)),
                open_day: date(r.get(4)),
                engine_state: r.get(5),
                pending: r.get(6),
                version: r.get(7),
                day_end_failed: r.get::<_, Option<String>>(8).map(date),
                failure_announced: r.get(9),
                last_hash: r.get(10),
                failed_through: r.get::<_, Option<String>>(11).map(date),
            },
            r.get(12),
        )
    }))
}

pub async fn update_account(
    c: &impl GenericClient,
    p: &Prepared,
    id: i64,
    u: &AccountUpdate,
) -> Result<(), LedgerError> {
    p.execute(
        c,
        "UPDATE account SET open_day = $2::text::date, engine_state = $3, pending = $4, version = $5,
                day_end_failed = $6::text::date, failure_announced = $7, last_hash = $8,
                failed_through = $9::text::date
         WHERE id = $1",
        &[
            &id,
            &u.open_day.to_string(),
            &u.engine_state,
            &u.pending,
            &u.version,
            &u.day_end_failed.map(|d| d.to_string()),
            &u.failure_announced,
            &u.last_hash,
            &u.failed_through.map(|d| d.to_string()),
        ],
    )
    .await?;
    Ok(())
}

/// The transit's time zone, if the transit exists.
pub async fn transit_time_zone(
    c: &impl GenericClient,
    p: &Prepared,
    transit_id: i32,
) -> Result<Option<String>, LedgerError> {
    let row = p
        .query_opt(
            c,
            "SELECT time_zone FROM transit WHERE id = $1",
            &[&transit_id],
        )
        .await?;
    Ok(row.map(|r| r.get(0)))
}

/// Ledger entries for `postings`, all booked on `booking_date`.
pub async fn insert_ledger(
    c: &impl GenericClient,
    p: &Prepared,
    account_id: i64,
    booking_date: Date,
    txn_id: Option<Uuid>,
    postings: &[Transaction],
) -> Result<(), LedgerError> {
    if postings.is_empty() {
        return Ok(());
    }
    let seq: Vec<i64> = postings.iter().map(|t| t.sequence as i64).collect();
    let vd: Vec<String> = postings.iter().map(|t| t.value_date.to_string()).collect();
    let ty: Vec<i16> = postings.iter().map(|t| t.transaction_type as i16).collect();
    let amt: Vec<Decimal> = postings.iter().map(|t| t.amount).collect();
    let sys: Vec<bool> = postings.iter().map(|t| t.system_generated).collect();
    let par: Vec<Option<i64>> = postings
        .iter()
        .map(|t| t.parent.map(|p| p as i64))
        .collect();
    let adj: Vec<bool> = postings.iter().map(|t| t.adjustment).collect();
    p.execute(
        c,
        "INSERT INTO ledger_entry (account_id, sequence, booking_date, value_date, txn_type, amount,
                                   system_generated, parent_sequence, adjustment, txn_id)
         SELECT $1, s, $2::text::date, v::date, t, am, sg, p, adj, $3
         FROM unnest($4::bigint[], $5::text[], $6::smallint[], $7::numeric[], $8::bool[],
                     $9::bigint[], $10::bool[]) AS u(s, v, t, am, sg, p, adj)",
        &[&account_id, &booking_date.to_string(), &txn_id, &seq, &vd, &ty, &amt, &sys, &par, &adj],
    )
    .await?;
    Ok(())
}

/// Every stored posting of the account with a value date on or after `from`, in sequence
/// order: the history `post_back_valued` needs.
pub async fn history(
    c: &impl GenericClient,
    p: &Prepared,
    account_id: i64,
    from: Date,
) -> Result<Vec<Transaction>, LedgerError> {
    let rows = p
        .query(
            c,
            "SELECT sequence, value_date::text, txn_type, amount, system_generated, parent_sequence, adjustment
             FROM ledger_entry WHERE account_id = $1 AND value_date >= $2::text::date
             ORDER BY sequence",
            &[&account_id, &from.to_string()],
        )
        .await?;
    Ok(rows
        .iter()
        .map(|r| Transaction {
            sequence: r.get::<_, i64>(0) as u64,
            value_date: date(r.get(1)),
            transaction_type: r.get::<_, i16>(2) as u16,
            amount: r.get(3),
            system_generated: r.get(4),
            parent: r.get::<_, Option<i64>>(5).map(|p| p as u64),
            adjustment: r.get(6),
            positions_after: Vec::new(),
        })
        .collect())
}

/// When the api accepted a command and when the worker began handling it: written on every
/// outbox row of the command's transaction and sent as Kafka headers. Events no command caused
/// (the sweep's rolls, an operator's cancellation) carry none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Stamps {
    pub accepted_at: Option<Timestamp>,
    pub handled_at: Option<Timestamp>,
}

impl Stamps {
    pub const NONE: Stamps = Stamps {
        accepted_at: None,
        handled_at: None,
    };
}

/// Write `rows` to the outbox in the order given, each with `stamps`, and delete them again, in
/// the caller's transaction. Debezium reads each insert from the WAL (the `ledger_outbox`
/// publication publishes inserts only), so the table stays empty. Within one call an event id
/// may appear once.
pub async fn insert_outbox(
    c: &impl GenericClient,
    p: &Prepared,
    rows: &[OutboxRow],
    stamps: Stamps,
) -> Result<(), LedgerError> {
    if rows.is_empty() {
        return Ok(());
    }
    let ids: Vec<&str> = rows.iter().map(|r| r.event_id.as_str()).collect();
    let acc: Vec<i64> = rows.iter().map(|r| r.account_id).collect();
    let tr: Vec<i32> = rows.iter().map(|r| r.transit_id).collect();
    let pay: Vec<&str> = rows.iter().map(|r| r.payload.as_str()).collect();
    let accepted = stamps.accepted_at.map(|t| t.to_string());
    let handled = stamps.handled_at.map(|t| t.to_string());
    let written: Vec<i64> = p
        .query(
            c,
            "INSERT INTO outbox (event_id, account_id, transit_id, payload, accepted_at, handled_at)
             SELECT e, a, t, p, $5::text::timestamptz, $6::text::timestamptz
             FROM unnest($1::text[], $2::bigint[], $3::integer[], $4::text[]) AS u(e, a, t, p)
             RETURNING id",
            &[&ids, &acc, &tr, &pay, &accepted, &handled],
        )
        .await?
        .iter()
        .map(|r| r.get(0))
        .collect();
    p.execute(c, "DELETE FROM outbox WHERE id = ANY($1)", &[&written])
        .await?;
    Ok(())
}

/// Serialise commands with the same `txn_id` until the transaction ends, so a concurrent retry
/// waits and then finds the first one's outcome.
pub async fn lock_command(
    c: &impl GenericClient,
    p: &Prepared,
    txn_id: Uuid,
) -> Result<(), LedgerError> {
    p.execute(
        c,
        "SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))",
        &[&txn_id.to_string()],
    )
    .await?;
    Ok(())
}

/// The command and outcome stored for `txn_id`, if it was decided.
pub async fn outcome(
    c: &impl GenericClient,
    p: &Prepared,
    txn_id: Uuid,
) -> Result<Option<(Value, Value)>, LedgerError> {
    let row = p
        .query_opt(
            c,
            "SELECT command, outcome FROM command_outcome WHERE txn_id = $1",
            &[&txn_id],
        )
        .await?;
    Ok(row.map(|r| (r.get(0), r.get(1))))
}

pub async fn record_outcome(
    c: &impl GenericClient,
    p: &Prepared,
    txn_id: Uuid,
    command: &Value,
    outcome: &Value,
) -> Result<(), LedgerError> {
    p.execute(
        c,
        "INSERT INTO command_outcome (txn_id, command, outcome) VALUES ($1, $2, $3)",
        &[&txn_id, command, outcome],
    )
    .await?;
    Ok(())
}
