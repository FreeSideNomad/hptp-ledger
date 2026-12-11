//! The account views: a page of accounts, one account, its postings. Plain reads in the
//! caller's (read-only) transaction, without locks. Spec D5 and D6.
use crate::clock::{self, Clock};
use crate::commands;
use crate::prepared::Prepared;
use crate::store;
use crate::view::{self, Names, PostingView, StateView, ViewError};
use jiff::civil::Date;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tokio_postgres::GenericClient;
use transaction_rules::{AccountState, AccountTypeRuntime, Transaction};
use uuid::Uuid;

/// How many account ids one page scans at most, whatever its filters match.
pub const SCAN: i64 = 10_000;

/// An account's status: its day-end failed, or not.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Ok,
    DayEndFailed,
}

/// A page request. `after` continues a walk; without it the page starts at `from` (or 1).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Filter {
    pub after: Option<i64>,
    pub from: Option<i64>,
    pub version: Option<i32>,
    pub status: Option<Status>,
    pub limit: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AccountItem {
    pub id: i64,
    pub transit_id: i32,
    pub product: String,
    pub product_version: i32,
    pub opened_on: Date,
    pub open_day: Date,
    pub day_end_failed: Option<Date>,
    pub version: i64,
    /// The first position, named when the account matches the deployment.
    pub balance: Option<view::Position>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Page {
    pub accounts: Vec<AccountItem>,
    /// The `after` of the next page; absent at the end of the table.
    pub next: Option<i64>,
    /// The last id this page scanned: a short page searched this far.
    pub scanned_to: Option<i64>,
    /// `pg_class.reltuples` for `account`: none before the table is first analysed.
    pub estimate: Option<i64>,
}

fn date(s: String) -> Date {
    s.parse().expect("an ISO date from PostgreSQL")
}

/// One page of accounts: the next `scan` ids after the cursor, then the filters within them,
/// ordered by id. Each request reads at most `scan` primary-key entries.
pub async fn list(
    c: &impl GenericClient,
    rt: &AccountTypeRuntime,
    f: &Filter,
    scan: i64,
) -> Result<Page, ViewError> {
    if !(1..=100).contains(&f.limit) {
        return Err(ViewError::Invalid(format!(
            "limit {} must be 1 to 100",
            f.limit
        )));
    }
    let after = match (f.after, f.from) {
        (Some(a), _) => a,
        (None, Some(from)) => from.saturating_sub(1),
        (None, None) => 0,
    };
    let status = f.status.map(|s| match s {
        Status::Ok => "ok",
        Status::DayEndFailed => "day_end_failed",
    });
    let rows = c
        .query(
            "SELECT s.id, s.transit_id, s.product, s.product_version, s.opened_on::text,
                    s.open_day::text, s.day_end_failed::text, s.version,
                    s.engine_state->'positions'->>0
             FROM (SELECT * FROM account WHERE id > $1 ORDER BY id LIMIT $2) s
             WHERE ($3::int IS NULL OR s.product_version = $3)
               AND ($4::text IS NULL OR ($4::text = 'ok') = (s.day_end_failed IS NULL))
             ORDER BY s.id
             LIMIT $5",
            &[&after, &scan, &f.version, &status, &(f.limit + 1)],
        )
        .await?;
    let mut accounts: Vec<AccountItem> = rows
        .iter()
        .map(|r| {
            let product: String = r.get(2);
            let product_version: i32 = r.get(3);
            let names = Names::of(rt, view::matches(rt, &product, product_version));
            let balance = r
                .get::<_, Option<String>>(8)
                .and_then(|s| s.parse::<Decimal>().ok())
                .map(|amount| view::Position {
                    name: names.position(0),
                    amount: amount.normalize(),
                });
            AccountItem {
                id: r.get(0),
                transit_id: r.get(1),
                product,
                product_version,
                opened_on: date(r.get(4)),
                open_day: date(r.get(5)),
                day_end_failed: r.get::<_, Option<String>>(6).map(date),
                version: r.get(7),
                balance,
            }
        })
        .collect();
    let (next, scanned_to) = if accounts.len() as i64 > f.limit {
        accounts.truncate(f.limit as usize);
        let last = accounts.last().map(|a| a.id);
        (last, last)
    } else {
        // a short page: it scanned the whole window; the walk goes on after it, unless the
        // window reached the end of the table
        let edge = c
            .query_one(
                "SELECT max(id), count(*) FROM
                 (SELECT id FROM account WHERE id > $1 ORDER BY id LIMIT $2) s",
                &[&after, &scan],
            )
            .await?;
        let (last, n): (Option<i64>, i64) = (edge.get(0), edge.get(1));
        ((n == scan).then_some(last).flatten(), last)
    };
    let estimate: Option<f32> = c
        .query_opt(
            "SELECT reltuples FROM pg_class WHERE oid = 'account'::regclass",
            &[],
        )
        .await?
        .map(|r| r.get(0));
    Ok(Page {
        accounts,
        next,
        scanned_to,
        estimate: estimate.filter(|e| *e >= 0.0).map(|e| e as i64),
    })
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Detail {
    pub id: i64,
    pub transit_id: i32,
    pub time_zone: String,
    pub product: String,
    pub product_version: i32,
    /// Whether the account is the deployment's product version (or a compatible one): only
    /// then are its figures named, and may it be previewed or forecast.
    pub matches: bool,
    pub opened_on: Date,
    pub open_day: Date,
    pub day_end_failed: Option<Date>,
    pub version: i64,
    /// The clock's date in the transit, or the open day if later: a command's booking date.
    pub business_date: Date,
    /// The earliest value date a command may carry today.
    pub earliest_value_date: Date,
    /// The stored state: positions at the open day, the snapshots, tonight's pending.
    pub state: StateView,
}

/// One account, as stored, with the dates a posting form needs.
pub async fn detail(
    c: &impl GenericClient,
    rt: &AccountTypeRuntime,
    clock: Clock,
    id: i64,
) -> Result<Detail, ViewError> {
    let p = Prepared::off();
    let (row, version) = store::read_account(c, &p, id)
        .await?
        .ok_or_else(|| ViewError::NotFound(format!("account {id}")))?;
    let now = clock::now(c, &p, clock).await?;
    let business = clock::business_date(clock::date_in(now, &row.time_zone)?, row.open_day);
    let matches = view::matches(rt, &row.product, version);
    let names = Names::of(rt, matches);
    let state: AccountState = serde_json::from_value(row.engine_state.clone())?;
    let pending = if matches {
        view::stored_pending(rt, row.pending.as_ref())?
    } else {
        None
    };
    Ok(Detail {
        id,
        transit_id: row.transit_id,
        time_zone: row.time_zone.clone(),
        product: row.product.clone(),
        product_version: version,
        matches,
        opened_on: row.opened_on,
        open_day: row.open_day,
        day_end_failed: row.day_end_failed,
        version: row.version,
        business_date: business,
        earliest_value_date: commands::earliest_value_date(rt, row.opened_on, business),
        state: names.state(&state, pending.as_ref()),
    })
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Entry {
    #[serde(flatten)]
    pub posting: PostingView,
    pub booking_date: Date,
    pub txn_id: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PostingsPage {
    pub postings: Vec<Entry>,
    /// The `before` of the next page; absent once the first posting is on this one.
    pub next: Option<i64>,
}

/// An account's postings, newest first, `limit` (1–200) before sequence `before`.
pub async fn postings(
    c: &impl GenericClient,
    rt: &AccountTypeRuntime,
    id: i64,
    before: Option<i64>,
    limit: i64,
) -> Result<PostingsPage, ViewError> {
    if !(1..=200).contains(&limit) {
        return Err(ViewError::Invalid(format!(
            "limit {limit} must be 1 to 200"
        )));
    }
    let account = c
        .query_opt(
            "SELECT product, product_version FROM account WHERE id = $1",
            &[&id],
        )
        .await?
        .ok_or_else(|| ViewError::NotFound(format!("account {id}")))?;
    let names = Names::of(rt, view::matches(rt, account.get(0), account.get(1)));
    let rows = c
        .query(
            "SELECT sequence, booking_date::text, value_date::text, txn_type, amount,
                    system_generated, parent_sequence, adjustment, txn_id
             FROM ledger_entry WHERE account_id = $1 AND sequence < $2
             ORDER BY sequence DESC LIMIT $3",
            &[&id, &before.unwrap_or(i64::MAX), &(limit + 1)],
        )
        .await?;
    let mut postings: Vec<Entry> = rows
        .iter()
        .map(|r| Entry {
            posting: names.posting(&Transaction {
                sequence: r.get::<_, i64>(0) as u64,
                value_date: date(r.get(2)),
                transaction_type: r.get::<_, i16>(3) as u16,
                amount: r.get(4),
                system_generated: r.get(5),
                parent: r.get::<_, Option<i64>>(6).map(|p| p as u64),
                adjustment: r.get(7),
                positions_after: Vec::new(),
            }),
            booking_date: date(r.get(1)),
            txn_id: r.get(8),
        })
        .collect();
    let next = if postings.len() as i64 > limit {
        postings.truncate(limit as usize);
        postings.last().map(|e| e.posting.sequence as i64)
    } else {
        None
    };
    Ok(PostingsPage { postings, next })
}
