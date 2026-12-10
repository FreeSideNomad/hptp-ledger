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

async fn add_lines(c: &impl GenericClient, lines: &[&Line]) -> Result<(), GlError> {
    if lines.is_empty() {
        return Ok(());
    }
    let col = |f: fn(&Line) -> i64| lines.iter().map(|l| f(l)).collect::<Vec<i64>>();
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

/// One statement of a commit: `writes` folded so that a batch costs a few round trips, not two
/// per event (gl-perf).
#[derive(Debug, PartialEq)]
pub enum Step<'a> {
    /// Each account's last record of a run of upserts, one statement.
    Upserts(Vec<&'a AccountProgress>),
    /// The lines of a run, one statement.
    AddLines(Vec<&'a Line>),
    Remove(i64),
    DeleteLines {
        account: i64,
        from: Date,
    },
}

/// `writes` as statements with the same effect when executed in order. Between two removals or
/// deletions, upserts and added lines touch different tables and never each other, so a run of
/// them becomes one upsert of each account's last record and one insert of every line; a
/// `Remove` or `DeleteLines` ends the run, so it still follows what came before it and precedes
/// what comes after.
pub fn steps(writes: &Writes) -> Vec<Step<'_>> {
    let mut out = Vec::new();
    let mut upserts: Vec<&AccountProgress> = Vec::new();
    let mut lines: Vec<&Line> = Vec::new();
    fn end_run<'a>(
        out: &mut Vec<Step<'a>>,
        upserts: &mut Vec<&'a AccountProgress>,
        lines: &mut Vec<&'a Line>,
    ) {
        if !upserts.is_empty() {
            // the last record of each account, in the order first seen
            let mut last: HashMap<i64, usize> = HashMap::new();
            let mut order = Vec::new();
            for (i, p) in upserts.iter().enumerate() {
                if last.insert(p.account_id, i).is_none() {
                    order.push(p.account_id);
                }
            }
            out.push(Step::Upserts(
                order.iter().map(|id| upserts[last[id]]).collect(),
            ));
            upserts.clear();
        }
        if !lines.is_empty() {
            out.push(Step::AddLines(std::mem::take(lines)));
        }
    }
    for w in &writes.0 {
        match w {
            Write::Upsert(p) => upserts.push(p),
            Write::AddLines(ls) => lines.extend(ls),
            Write::Remove(id) => {
                end_run(&mut out, &mut upserts, &mut lines);
                out.push(Step::Remove(*id));
            }
            Write::DeleteLines { account, from } => {
                end_run(&mut out, &mut upserts, &mut lines);
                out.push(Step::DeleteLines {
                    account: *account,
                    from: *from,
                });
            }
        }
    }
    end_run(&mut out, &mut upserts, &mut lines);
    out
}

/// Execute `writes` in order in one transaction. Its time is the GL's `store` stage.
pub async fn commit(c: &mut Client, writes: &Writes) -> Result<(), GlError> {
    let began = std::time::Instant::now();
    let tx = c.transaction().await?;
    for s in steps(writes) {
        match s {
            Step::Upserts(ps) => {
                let ids: Vec<i64> = ps.iter().map(|p| p.account_id).collect();
                let transits: Vec<Option<i32>> = ps.iter().map(|p| p.transit_id).collect();
                let values: Vec<serde_json::Value> = ps
                    .iter()
                    .map(|p| serde_json::to_value(p).expect("a progress record serialises"))
                    .collect();
                tx.execute(
                    "INSERT INTO gl.account (account_id, transit_id, progress)
                     SELECT * FROM unnest($1::bigint[], $2::int[], $3::jsonb[])
                     ON CONFLICT (account_id)
                     DO UPDATE SET transit_id = EXCLUDED.transit_id, progress = EXCLUDED.progress",
                    &[&ids, &transits, &values],
                )
                .await?;
            }
            Step::Remove(id) => {
                tx.execute("DELETE FROM gl.line WHERE account_id = $1", &[&id])
                    .await?;
                tx.execute("DELETE FROM gl.account WHERE account_id = $1", &[&id])
                    .await?;
            }
            Step::AddLines(lines) => add_lines(&tx, &lines).await?,
            Step::DeleteLines { account, from } => {
                tx.execute(
                    "DELETE FROM gl.line WHERE account_id = $1 AND booking_date >= $2::text::date",
                    &[&account, &from.to_string()],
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
    stages::record(stages::GL_STAGE, "store", began.elapsed());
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

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;

    fn line(account_id: i64, sequence: i64) -> Line {
        let d = Date::constant(2027, 1, 4);
        Line {
            account_id,
            transit_id: 1,
            sequence,
            parent_sequence: None,
            booking_date: d,
            value_date: d,
            posting_type: "deposit".into(),
            adjustment: false,
            amount: Decimal::ONE,
            txn_id: None,
        }
    }

    fn record(id: i64, last: i64) -> AccountProgress {
        AccountProgress {
            last,
            ..AccountProgress::new(id)
        }
    }

    /// A batch of 500 events over 100 accounts is two statements, not a thousand: each
    /// account's last record and every line.
    #[test]
    fn a_batch_of_events_is_two_statements() {
        let mut w = Writes::default();
        for v in 1..=5 {
            for id in 1..=100 {
                w.push(Write::Upsert(record(id, v)));
                w.push(Write::AddLines(vec![line(id, v)]));
            }
        }
        let s = steps(&w);
        assert_eq!(s.len(), 2);
        let Step::Upserts(ps) = &s[0] else {
            panic!("{s:?}")
        };
        assert_eq!(ps.len(), 100);
        assert!(ps.iter().all(|p| p.last == 5));
        let Step::AddLines(ls) = &s[1] else {
            panic!("{s:?}")
        };
        assert_eq!(ls.len(), 500);
    }

    /// A removal or a deletion ends a run: what came before it stays before it.
    #[test]
    fn a_removal_or_a_deletion_keeps_its_place() {
        let from = Date::constant(2027, 1, 4);
        let mut w = Writes::default();
        w.push(Write::Upsert(record(7, 1)));
        w.push(Write::AddLines(vec![line(7, 1)]));
        w.push(Write::DeleteLines { account: 7, from });
        w.push(Write::AddLines(vec![line(7, 1)]));
        w.push(Write::Upsert(record(7, 2)));
        w.push(Write::Remove(7));
        w.push(Write::Upsert(record(7, 3)));
        let (r1, r2, r3, l1) = (record(7, 1), record(7, 2), record(7, 3), line(7, 1));
        assert_eq!(
            steps(&w),
            [
                Step::Upserts(vec![&r1]),
                Step::AddLines(vec![&l1]),
                Step::DeleteLines { account: 7, from },
                Step::Upserts(vec![&r2]),
                Step::AddLines(vec![&l1]),
                Step::Remove(7),
                Step::Upserts(vec![&r3]),
            ]
        );
    }
}
