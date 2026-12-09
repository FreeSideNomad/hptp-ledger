//! The GL's own PostgreSQL database (plan 8, "What the GL holds"): progress records, the last
//! day written per transit, and the lines of days not yet written.
use crate::GlError;
use crate::line::Line;
use completeness::AccountProgress;
use jiff::civil::Date;
use std::collections::HashMap;
use tokio_postgres::{Client, GenericClient};
use uuid::Uuid;

const MIGRATION: &str = include_str!("../migrations/0001_gl.sql");
/// The advisory lock of one GL per database (and of its migration).
const LOCK: i64 = 0x0067_6c5f_6c6f_636b; // "gl_lock"

/// Create the schema if it is missing.
pub async fn migrate(c: &mut Client) -> Result<(), GlError> {
    let tx = c.transaction().await?;
    tx.execute("SELECT pg_advisory_xact_lock($1)", &[&(LOCK + 1)])
        .await?;
    tx.batch_execute(MIGRATION).await?;
    tx.commit().await?;
    Ok(())
}

/// Take the session's lock: one GL per database. `Busy` if another holds it.
pub async fn lock(c: &Client) -> Result<(), GlError> {
    let got: bool = c
        .query_one("SELECT pg_try_advisory_lock($1)", &[&LOCK])
        .await?
        .get(0);
    if got { Ok(()) } else { Err(GlError::Busy) }
}

/// What the store holds, as loaded at start.
#[derive(Debug, Default)]
pub struct Loaded {
    pub records: Vec<AccountProgress>,
    pub written: HashMap<i32, Date>,
}

fn date(s: String) -> Date {
    s.parse().expect("an ISO date from PostgreSQL")
}

pub async fn load(c: &Client) -> Result<Loaded, GlError> {
    let mut out = Loaded::default();
    for r in c.query("SELECT progress FROM gl.account", &[]).await? {
        let v: serde_json::Value = r.get(0);
        out.records.push(
            serde_json::from_value(v)
                .map_err(|e| GlError::Config(format!("a stored progress record: {e}")))?,
        );
    }
    for r in c
        .query(
            "SELECT transit_id, written_through::text FROM gl.transit",
            &[],
        )
        .await?
    {
        out.written.insert(r.get(0), date(r.get(1)));
    }
    Ok(out)
}

/// One change to the store.
#[derive(Debug, Clone, PartialEq)]
pub enum Write {
    Upsert(AccountProgress),
    /// The record and every line of the account.
    Remove(i64),
    AddLines(Vec<Line>),
    /// The account's lines booked on or after `from`.
    DeleteLines {
        account: i64,
        from: Date,
    },
}

/// The writes of a batch, executed in the order appended, in one transaction.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Writes(pub Vec<Write>);

impl Writes {
    pub fn push(&mut self, w: Write) {
        self.0.push(w);
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

async fn add_lines(c: &impl GenericClient, lines: &[Line]) -> Result<(), GlError> {
    if lines.is_empty() {
        return Ok(());
    }
    let col = |f: fn(&Line) -> i64| lines.iter().map(f).collect::<Vec<i64>>();
    let transit: Vec<i32> = lines.iter().map(|l| l.transit_id).collect();
    let booked: Vec<String> = lines.iter().map(|l| l.booking_date.to_string()).collect();
    let valued: Vec<String> = lines.iter().map(|l| l.value_date.to_string()).collect();
    let types: Vec<&str> = lines.iter().map(|l| l.posting_type.as_str()).collect();
    let amounts: Vec<rust_decimal::Decimal> = lines.iter().map(|l| l.amount).collect();
    let adjustments: Vec<bool> = lines.iter().map(|l| l.adjustment).collect();
    let parents: Vec<Option<i64>> = lines.iter().map(|l| l.parent_sequence).collect();
    let txns: Vec<Option<Uuid>> = lines.iter().map(|l| l.txn_id).collect();
    c.execute(
        "INSERT INTO gl.line (account_id, sequence, transit_id, booking_date, value_date,
                              posting_type, amount, adjustment, parent_sequence, txn_id)
         SELECT * FROM unnest($1::bigint[], $2::bigint[], $3::int[], $4::text[]::date[],
                              $5::text[]::date[], $6::text[], $7::numeric[], $8::bool[],
                              $9::bigint[], $10::uuid[])",
        &[
            &col(|l| l.account_id),
            &col(|l| l.sequence),
            &transit,
            &booked,
            &valued,
            &types,
            &amounts,
            &adjustments,
            &parents,
            &txns,
        ],
    )
    .await?;
    Ok(())
}

/// Execute `writes` in order in one transaction.
pub async fn commit(c: &mut Client, writes: &Writes) -> Result<(), GlError> {
    let tx = c.transaction().await?;
    for w in &writes.0 {
        match w {
            Write::Upsert(p) => {
                let v = serde_json::to_value(p).expect("a progress record serialises");
                tx.execute(
                    "INSERT INTO gl.account (account_id, transit_id, progress) VALUES ($1, $2, $3)
                     ON CONFLICT (account_id)
                     DO UPDATE SET transit_id = EXCLUDED.transit_id, progress = EXCLUDED.progress",
                    &[&p.account_id, &p.transit_id, &v],
                )
                .await?;
            }
            Write::Remove(id) => {
                tx.execute("DELETE FROM gl.line WHERE account_id = $1", &[id])
                    .await?;
                tx.execute("DELETE FROM gl.account WHERE account_id = $1", &[id])
                    .await?;
            }
            Write::AddLines(lines) => add_lines(&tx, lines).await?,
            Write::DeleteLines { account, from } => {
                tx.execute(
                    "DELETE FROM gl.line WHERE account_id = $1 AND booking_date >= $2::text::date",
                    &[account, &from.to_string()],
                )
                .await?;
            }
        }
    }
    tx.commit().await?;
    let lines: usize = writes
        .0
        .iter()
        .map(|w| match w {
            Write::AddLines(l) => l.len(),
            _ => 0,
        })
        .sum();
    metrics::counter!("hptp_gl_lines_total").increment(lines as u64);
    Ok(())
}

/// Transit `transit`'s lines booked on `day`, in account and sequence order.
pub async fn lines(c: &Client, transit: i32, day: Date) -> Result<Vec<Line>, GlError> {
    let rows = c
        .query(
            "SELECT account_id, sequence, parent_sequence, value_date::text, posting_type,
                    adjustment, amount, txn_id
             FROM gl.line WHERE transit_id = $1 AND booking_date = $2::text::date
             ORDER BY account_id, sequence",
            &[&transit, &day.to_string()],
        )
        .await?;
    Ok(rows
        .iter()
        .map(|r| Line {
            account_id: r.get(0),
            transit_id: transit,
            sequence: r.get(1),
            parent_sequence: r.get(2),
            booking_date: day,
            value_date: date(r.get(3)),
            posting_type: r.get(4),
            adjustment: r.get(5),
            amount: r.get(6),
            txn_id: r.get(7),
        })
        .collect())
}

/// Every line held, in account and sequence order (for tests and diagnostics).
pub async fn all_lines(c: &Client) -> Result<Vec<(i64, i64)>, GlError> {
    Ok(c.query(
        "SELECT account_id, sequence FROM gl.line ORDER BY account_id, sequence",
        &[],
    )
    .await?
    .iter()
    .map(|r| (r.get(0), r.get(1)))
    .collect())
}

/// Step 5 of writing a day: T's lines on `day` deleted and `written_through` set, in one
/// transaction.
pub async fn written(c: &mut Client, transit: i32, day: Date) -> Result<(), GlError> {
    let tx = c.transaction().await?;
    tx.execute(
        "DELETE FROM gl.line WHERE transit_id = $1 AND booking_date = $2::text::date",
        &[&transit, &day.to_string()],
    )
    .await?;
    tx.execute(
        "INSERT INTO gl.transit (transit_id, written_through) VALUES ($1, $2::text::date)
         ON CONFLICT (transit_id) DO UPDATE SET written_through = EXCLUDED.written_through",
        &[&transit, &day.to_string()],
    )
    .await?;
    tx.commit().await?;
    Ok(())
}
