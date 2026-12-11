//! The read model in MongoDB (index, item 10): one document per account with its progress
//! embedded, and child documents for postings, rejections and position history. Child writes
//! are idempotent upserts of the ledger's own data; the account document is the commit point,
//! replaced only if its `rev` has not moved.
use completeness::{AccountProgress, Diverged};
use jiff::Timestamp;
use jiff::civil::Date;
use mongodb::bson::{self, Bson, Decimal128, Document, doc};
use mongodb::error::{ErrorKind, WriteFailure};
use mongodb::options::IndexOptions;
use mongodb::{Collection, Database, IndexModel};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::future::IntoFuture;
use std::time::{Duration, Instant};

/// Children expire 7 years (with two leap days) after their booking date.
pub const RETENTION: Duration = Duration::from_secs(2557 * 86_400);

#[derive(Debug)]
pub enum Error {
    /// Another writer moved the account since it was read.
    Conflict,
    Mongo(mongodb::error::Error),
    /// A value the store cannot convert.
    Data(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Conflict => f.write_str("the account was moved by another writer"),
            Error::Mongo(e) => write!(f, "MongoDB: {e}"),
            Error::Data(e) => write!(f, "data: {e}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<mongodb::error::Error> for Error {
    fn from(e: mongodb::error::Error) -> Self {
        Error::Mongo(e)
    }
}

impl From<bson::ser::Error> for Error {
    fn from(e: bson::ser::Error) -> Self {
        Error::Data(e.to_string())
    }
}

pub fn to_decimal128(d: Decimal) -> Result<Decimal128, Error> {
    d.to_string()
        .parse()
        .map_err(|e| Error::Data(format!("{d} as Decimal128: {e}")))
}

pub fn from_decimal128(x: Decimal128) -> Result<Decimal, Error> {
    let s = x.to_string();
    s.parse::<Decimal>()
        .or_else(|_| Decimal::from_scientific(&s))
        .map_err(|e| Error::Data(format!("{s} as a decimal: {e}")))
}

/// A booking date as a BSON date at midnight UTC, for retention.
pub fn booked(d: Date) -> Result<bson::DateTime, Error> {
    let t = d
        .to_zoned_datetime(jiff::tz::TimeZone::UTC)
        .map_err(|e| Error::Data(e.to_string()))?
        .timestamp();
    Ok(bson::DateTime::from_millis(t.as_millisecond()))
}

/// Positions by name, as `Decimal128`.
pub fn positions_doc<'a>(
    positions: impl IntoIterator<Item = (&'a str, Decimal)>,
) -> Result<Document, Error> {
    let mut d = Document::new();
    for (k, v) in positions {
        d.insert(k, to_decimal128(v)?);
    }
    Ok(d)
}

/// Where `positions` came from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PositionsAsOf {
    pub version: i64,
    /// The `day_closed`'s day; `None` when the positions came from a repair snapshot.
    pub day: Option<String>,
    /// The `day_closed`'s `late`; `None` from a repair snapshot, and in a document written
    /// before the field existed.
    #[serde(default)]
    pub late: Option<bool>,
}

/// The account document.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccountDoc {
    #[serde(rename = "_id")]
    pub id: i64,
    /// +1 on every write: the fence of the conditional replace.
    pub rev: i64,
    pub progress: AccountProgress,
    /// The opening's `txn_id`; `None` for an account first seen through a snapshot.
    pub opened_txn_id: Option<String>,
    /// The reportable positions, by name.
    pub positions: Document,
    pub positions_as_of: Option<PositionsAsOf>,
    /// The reportable positions of the last `day_closed` applied; `None` before one and after
    /// a repair.
    pub closed_positions: Option<Document>,
    /// The last applied event's `recorded_at`.
    pub updated_at: Option<String>,
}

impl AccountDoc {
    pub fn new(id: i64) -> Self {
        AccountDoc {
            id,
            rev: 0,
            progress: AccountProgress::new(id),
            opened_txn_id: None,
            positions: Document::new(),
            positions_as_of: None,
            closed_positions: None,
            updated_at: None,
        }
    }
}

/// A balance-affecting posting, from its event or from a repair snapshot (`version`,
/// `event_id` and `recorded_at` are `None` then).
#[derive(Debug, Clone, PartialEq)]
pub struct PostingRow {
    pub account_id: i64,
    pub transit_id: i32,
    pub event_type: String,
    pub item: Option<String>,
    pub month: Option<String>,
    pub posting_type: String,
    pub booking_date: Date,
    pub value_date: Date,
    pub amount: Decimal,
    pub adjustment: bool,
    pub sequence: i64,
    pub parent_sequence: Option<i64>,
    pub txn_id: Option<String>,
    pub version: Option<i64>,
    pub event_id: Option<String>,
    pub recorded_at: Option<Timestamp>,
}

impl PostingRow {
    fn document(&self) -> Result<Document, Error> {
        Ok(doc! {
            "_id": format!("{}:{}", self.account_id, self.sequence),
            "account_id": self.account_id,
            "transit_id": self.transit_id,
            "event_type": &self.event_type,
            "item": self.item.clone(),
            "month": self.month.clone(),
            "posting_type": &self.posting_type,
            "booking_date": self.booking_date.to_string(),
            "booked": booked(self.booking_date)?,
            "value_date": self.value_date.to_string(),
            "amount": to_decimal128(self.amount)?,
            "adjustment": self.adjustment,
            "sequence": self.sequence,
            "parent_sequence": self.parent_sequence,
            "txn_id": self.txn_id.clone(),
            "version": self.version,
            "event_id": self.event_id.clone(),
            "recorded_at": self.recorded_at.map(|t| t.to_string()),
        })
    }
}

/// The write one applied event causes.
#[derive(Debug, Clone, PartialEq)]
pub enum Child {
    Posting(PostingRow),
    /// Its `_id` is the event's `event_id`.
    Rejection(Document),
    /// Its `_id` is the `day_closed`'s `event_id`.
    History(Document),
}

/// Run one MongoDB round trip: one more in `hptp_readstore_mongo_calls_total`.
async fn call<T>(f: impl IntoFuture<Output = T>) -> T {
    metrics::counter!("hptp_readstore_mongo_calls_total").increment(1);
    f.into_future().await
}

/// Record `d` under stage `write`, with its `collection`: one MongoDB write command of the
/// batched path (the per-event path's writes are inside `repair`).
pub(crate) fn record_write(collection: &'static str, d: Duration) {
    metrics::histogram!(stages::READSTORE_STAGE, "stage" => "write", "collection" => collection)
        .record(d.as_secs_f64());
}

/// The most statements in one `update` command.
const STATEMENTS: usize = 1_000;

const CHILDREN: [&str; 3] = ["postings", "rejections", "position_history"];

#[derive(Clone)]
pub struct ReadStore {
    db: Database,
    accounts: Collection<AccountDoc>,
}

fn index(name: &str, keys: Document) -> IndexModel {
    IndexModel::builder()
        .keys(keys)
        .options(IndexOptions::builder().name(name.to_string()).build())
        .build()
}

/// Check the reply of an `update` command of `sent` statements on `collection`.
fn check_update(collection: &str, sent: usize, reply: &Document) -> Result<(), Error> {
    if let Ok(errors) = reply.get_array("writeErrors")
        && let Some(first) = errors.first()
    {
        let (index, code, msg) = match first {
            Bson::Document(e) => (
                e.get("index").cloned().unwrap_or(Bson::Null),
                e.get("code").cloned().unwrap_or(Bson::Null),
                e.get_str("errmsg").unwrap_or(""),
            ),
            _ => (Bson::Null, Bson::Null, ""),
        };
        return Err(Error::Data(format!(
            "{collection}: {} write errors in {sent} statements; the first, statement {index}: code {code}: {msg}",
            errors.len()
        )));
    }
    if let Some(e) = reply.get("writeConcernError") {
        return Err(Error::Data(format!(
            "{collection}: write concern error: {e}"
        )));
    }
    let n = match reply.get("n") {
        Some(Bson::Int32(n)) => i64::from(*n),
        Some(Bson::Int64(n)) => *n,
        Some(Bson::Double(n)) => *n as i64,
        other => {
            return Err(Error::Data(format!(
                "{collection}: no count in the reply: {other:?}"
            )));
        }
    };
    if n < sent as i64 {
        return Err(Error::Data(format!(
            "{collection}: {n} of {sent} statements matched or upserted"
        )));
    }
    Ok(())
}

fn is_duplicate_key(e: &mongodb::error::Error) -> bool {
    matches!(&*e.kind, ErrorKind::Write(WriteFailure::WriteError(w)) if w.code == 11000)
}

impl ReadStore {
    /// The store in `database`, its indexes created (creating an existing index is a no-op).
    pub async fn new(client: mongodb::Client, database: &str) -> Result<ReadStore, Error> {
        let db = client.database(database);
        for c in CHILDREN {
            let ttl = IndexModel::builder()
                .keys(doc! { "booked": 1 })
                .options(
                    IndexOptions::builder()
                        .name("retention".to_string())
                        .expire_after(RETENTION)
                        .build(),
                )
                .build();
            let mut models = vec![
                index("account_version", doc! { "account_id": 1, "version": 1 }),
                ttl,
            ];
            if c == "postings" {
                models.push(index(
                    "account_booked",
                    doc! { "account_id": 1, "booking_date": 1 },
                ));
                // reconciliation's read of a transit's day (contract 5)
                models.push(index(
                    "transit_booked",
                    doc! { "transit_id": 1, "booking_date": 1 },
                ));
            }
            db.collection::<Document>(c).create_indexes(models).await?;
        }
        let diverged = IndexModel::builder()
            .keys(doc! { "progress.diverged": 1 })
            .options(
                IndexOptions::builder()
                    .name("diverged".to_string())
                    .partial_filter_expression(doc! { "progress.diverged": { "$type": "object" } })
                    .build(),
            )
            .build();
        db.collection::<Document>("accounts")
            .create_indexes(vec![
                index("transit", doc! { "progress.transit_id": 1 }),
                // reconciliation's read of a transit's accounts in chunks (contract 5)
                index("transit_id", doc! { "progress.transit_id": 1, "_id": 1 }),
                diverged,
            ])
            .await?;
        Ok(ReadStore {
            accounts: db.collection("accounts"),
            db,
        })
    }

    fn child(&self, name: &str) -> Collection<Document> {
        self.db.collection(name)
    }

    pub async fn account(&self, id: i64) -> Result<Option<AccountDoc>, Error> {
        Ok(call(self.accounts.find_one(doc! { "_id": id })).await?)
    }

    /// The stored accounts among `ids`, in one `find`.
    pub async fn accounts(&self, ids: &[i64]) -> Result<Vec<AccountDoc>, Error> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        call(async {
            let mut cursor = self
                .accounts
                .find(doc! { "_id": { "$in": ids.to_vec() } })
                .await?;
            let mut out = Vec::new();
            while cursor.advance().await? {
                out.push(cursor.deserialize_current()?);
            }
            Ok(out)
        })
        .await
    }

    /// Write `doc` with `rev = rev_read + 1` if the stored account still has `rev_read` (0: not
    /// stored yet). `Conflict` if another writer moved it.
    pub async fn commit(&self, doc: &AccountDoc, rev_read: i64) -> Result<(), Error> {
        let mut new = doc.clone();
        new.rev = rev_read + 1;
        let r = call(
            self.accounts
                .replace_one(doc! { "_id": doc.id, "rev": rev_read }, &new)
                .upsert(rev_read == 0),
        )
        .await;
        match r {
            Ok(r) if r.matched_count == 1 || r.upserted_id.is_some() => {
                metrics::counter!("hptp_readstore_writes_total", "collection" => "accounts")
                    .increment(1);
                // the size of the document written, for the growth of the records
                if let Ok(bytes) = bson::to_vec(&new) {
                    metrics::histogram!(stages::READSTORE_DOCUMENT_BYTES)
                        .record(bytes.len() as f64);
                }
                Ok(())
            }
            Ok(_) => Err(Error::Conflict),
            Err(e) if is_duplicate_key(&e) => Err(Error::Conflict),
            Err(e) => Err(e.into()),
        }
    }

    /// The operator's repair mark (contract 5): set `progress.diverged` and
    /// `progress.closed_through` and add 1 to `rev`, if the stored account still has
    /// `rev_read`. `Conflict` if another writer moved it.
    pub async fn mark(
        &self,
        id: i64,
        rev_read: i64,
        diverged: Diverged,
        closed_through: Option<Date>,
    ) -> Result<(), Error> {
        let set = doc! {
            "progress.diverged": bson::to_bson(&diverged)?,
            "progress.closed_through": bson::to_bson(&closed_through)?,
        };
        let r = call(self.accounts.update_one(
            doc! { "_id": id, "rev": rev_read },
            doc! { "$set": set, "$inc": { "rev": 1 } },
        ))
        .await?;
        if r.matched_count == 1 {
            metrics::counter!("hptp_readstore_writes_total", "collection" => "accounts")
                .increment(1);
            Ok(())
        } else {
            Err(Error::Conflict)
        }
    }

    async fn upsert(&self, collection: &'static str, d: Document) -> Result<(), Error> {
        let id = d.get("_id").cloned().unwrap_or(Bson::Null);
        call(
            self.child(collection)
                .replace_one(doc! { "_id": id }, d)
                .upsert(true),
        )
        .await?;
        metrics::counter!("hptp_readstore_writes_total", "collection" => collection).increment(1);
        Ok(())
    }

    /// Write one child at once.
    pub async fn put_child(&self, c: &Child) -> Result<(), Error> {
        match c {
            Child::Posting(p) => self.upsert("postings", p.document()?).await,
            Child::Rejection(d) => self.upsert("rejections", d.clone()).await,
            Child::History(d) => self.upsert("position_history", d.clone()).await,
        }
    }

    /// Write `children` in one `update` command per collection (`postings`, `rejections`,
    /// `position_history`), each split at `STATEMENTS` statements. Every response is checked:
    /// the server answers `ok: 1` when statements fail. The first failing command stops the
    /// call, so the later collections are not sent.
    pub async fn put_children(&self, children: &[Child]) -> Result<(), Error> {
        let mut docs: [Vec<Document>; 3] = Default::default();
        for c in children {
            match c {
                Child::Posting(p) => docs[0].push(p.document()?),
                Child::Rejection(d) => docs[1].push(d.clone()),
                Child::History(d) => docs[2].push(d.clone()),
            }
        }
        for (name, docs) in CHILDREN.into_iter().zip(docs) {
            for chunk in docs.chunks(STATEMENTS) {
                let updates = chunk
                    .iter()
                    .map(|d| {
                        let id = d.get("_id").cloned().unwrap_or(Bson::Null);
                        Bson::Document(doc! { "q": { "_id": id }, "u": d.clone(), "upsert": true })
                    })
                    .collect::<Vec<_>>();
                let started = Instant::now();
                let reply = call(
                    self.db
                        .run_command(doc! { "update": name, "updates": updates, "ordered": true }),
                )
                .await;
                record_write(name, started.elapsed());
                check_update(name, chunk.len(), &reply?)?;
                metrics::counter!("hptp_readstore_writes_total", "collection" => name)
                    .increment(chunk.len() as u64);
            }
        }
        Ok(())
    }

    pub async fn put_posting(&self, p: &PostingRow) -> Result<(), Error> {
        self.upsert("postings", p.document()?).await
    }

    /// A rejection, its `_id` the event's `event_id`.
    pub async fn put_rejection(&self, d: Document) -> Result<(), Error> {
        self.upsert("rejections", d).await
    }

    /// A position history entry, its `_id` the `day_closed`'s `event_id`.
    pub async fn put_history(&self, d: Document) -> Result<(), Error> {
        self.upsert("position_history", d).await
    }

    /// Delete every child of the account.
    pub async fn delete_children(&self, id: i64) -> Result<(), Error> {
        for c in CHILDREN {
            call(self.child(c).delete_many(doc! { "account_id": id })).await?;
        }
        Ok(())
    }

    /// Delete the account's postings booked on or after `from`: a repair's snapshot replaces
    /// them (contract 4).
    pub async fn delete_postings_from(&self, id: i64, from: Date) -> Result<(), Error> {
        call(
            self.child("postings").delete_many(
                doc! { "account_id": id, "booking_date": { "$gte": from.to_string() } },
            ),
        )
        .await?;
        Ok(())
    }

    /// Delete the account and every child of it.
    pub async fn delete_account(&self, id: i64) -> Result<(), Error> {
        self.delete_children(id).await?;
        call(self.accounts.delete_one(doc! { "_id": id })).await?;
        Ok(())
    }

    async fn all(&self, c: &str, id: i64, by: &str) -> Result<Vec<Document>, Error> {
        call(async {
            let mut cursor = self
                .child(c)
                .find(doc! { "account_id": id })
                .sort(doc! { by: 1 })
                .await?;
            let mut out = Vec::new();
            while cursor.advance().await? {
                out.push(cursor.deserialize_current()?);
            }
            Ok(out)
        })
        .await
    }

    /// The account's postings, in sequence order.
    pub async fn postings(&self, id: i64) -> Result<Vec<Document>, Error> {
        self.all("postings", id, "sequence").await
    }

    /// The account's rejections, in version order.
    pub async fn rejections(&self, id: i64) -> Result<Vec<Document>, Error> {
        self.all("rejections", id, "version").await
    }

    /// The account's position history, in version order.
    pub async fn history(&self, id: i64) -> Result<Vec<Document>, Error> {
        self.all("position_history", id, "version").await
    }

    /// Every diverged account, by the `diverged` index.
    pub async fn diverged(&self) -> Result<Vec<AccountDoc>, Error> {
        call(async {
            let mut cursor = self
                .accounts
                .find(doc! { "progress.diverged": { "$type": "object" } })
                .sort(doc! { "_id": 1 })
                .await?;
            let mut out = Vec::new();
            while cursor.advance().await? {
                out.push(cursor.deserialize_current()?);
            }
            Ok(out)
        })
        .await
    }
}
