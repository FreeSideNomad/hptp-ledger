//! Recon by query's reads of the read store (plan 9b, "Reads"; spec "The queries, and what they
//! cost"): a transit's `accounts` in chunks by `_id` (index `transit_id`), documents by id, and
//! postings summed per (account, posting type, adjustment) in decimal128. On the primary with
//! `readConcern` majority, whatever the URI says.
use crate::error::ReconError;
use crate::shapes::{StoreAccount, StoreAsOf, StorePostings};
use futures::TryStreamExt;
use jiff::civil::Date;
use mongodb::bson::{Bson, Document, doc};
use mongodb::options::{ClientOptions, ReadConcern, ReadPreference, SelectionCriteria};
use mongodb::{Collection, Database};
use rust_decimal::Decimal;
use serde::Deserialize;
use std::collections::BTreeMap;

fn mongo_err(e: impl std::fmt::Display) -> ReconError {
    ReconError::Store(format!("read store: {e}"))
}

fn malformed(what: impl std::fmt::Display) -> ReconError {
    ReconError::Data(format!("read store: {what}"))
}

/// The fields of `progress` recon reads.
#[derive(Deserialize)]
struct Progress {
    #[serde(default)]
    opened_on: Option<Date>,
    #[serde(default)]
    closed_through: Option<Date>,
    /// An object while diverged; null or absent otherwise.
    #[serde(default)]
    diverged: Option<Bson>,
}

/// An `accounts` document, projected to what recon reads.
#[derive(Deserialize)]
struct Projected {
    #[serde(rename = "_id")]
    id: i64,
    rev: i64,
    progress: Progress,
    #[serde(default)]
    positions: Document,
    #[serde(default)]
    positions_as_of: Option<::readstore::store::PositionsAsOf>,
}

/// The projection of [`Projected`].
fn projection() -> Document {
    doc! {
        "rev": 1,
        "progress.opened_on": 1,
        "progress.closed_through": 1,
        "progress.diverged": 1,
        "positions": 1,
        "positions_as_of": 1,
    }
}

fn account(d: Projected) -> Result<StoreAccount, ReconError> {
    let mut positions = BTreeMap::new();
    for (name, v) in &d.positions {
        let Bson::Decimal128(x) = v else {
            return Err(malformed(format!(
                "account {}: position {name} is not decimal128",
                d.id
            )));
        };
        let x = ::readstore::store::from_decimal128(*x)
            .map_err(|e| malformed(format!("account {}: position {name}: {e}", d.id)))?;
        positions.insert(name.clone(), x);
    }
    let as_of = match d.positions_as_of {
        None => None,
        Some(a) => Some(StoreAsOf {
            version: a.version,
            day: match a.day {
                None => None,
                Some(s) => Some(s.parse().map_err(|e| {
                    malformed(format!("account {}: positions_as_of.day {s:?}: {e}", d.id))
                })?),
            },
            late: a.late,
        }),
    };
    Ok(StoreAccount {
        id: d.id,
        rev: d.rev,
        opened_on: d.progress.opened_on,
        closed_through: d.progress.closed_through,
        diverged: d.progress.diverged.is_some_and(|b| b != Bson::Null),
        positions,
        as_of,
    })
}

fn whole(v: Option<&Bson>) -> Option<u64> {
    match v? {
        Bson::Int32(n) => u64::try_from(*n).ok(),
        Bson::Int64(n) => u64::try_from(*n).ok(),
        _ => None,
    }
}

/// The read store's database (`MONGODB_URI`, `MONGODB_DATABASE`).
pub struct StoreReader {
    accounts: Collection<Projected>,
    postings: Collection<Document>,
}

impl StoreReader {
    /// Connect with `readPreference=primary` and `readConcern=majority`, whatever the URI says.
    pub async fn connect(uri: &str, database: &str) -> Result<StoreReader, ReconError> {
        let mut options = ClientOptions::parse(uri).await.map_err(mongo_err)?;
        options.selection_criteria =
            Some(SelectionCriteria::ReadPreference(ReadPreference::Primary));
        options.read_concern = Some(ReadConcern::majority());
        let client = mongodb::Client::with_options(options).map_err(mongo_err)?;
        Ok(StoreReader::new(&client.database(database)))
    }

    /// Only through [`StoreReader::connect`], which sets the read preference and concern.
    fn new(db: &Database) -> StoreReader {
        StoreReader {
            accounts: db.collection("accounts"),
            postings: db.collection("postings"),
        }
    }

    async fn find(
        &self,
        filter: Document,
        limit: Option<i64>,
    ) -> Result<Vec<StoreAccount>, ReconError> {
        let mut find = self
            .accounts
            .find(filter)
            .projection(projection())
            .sort(doc! { "_id": 1 });
        if let Some(n) = limit {
            find = find.limit(n);
        }
        let found: Vec<Projected> = find
            .await
            .map_err(mongo_err)?
            .try_collect()
            .await
            .map_err(mongo_err)?;
        found.into_iter().map(account).collect()
    }

    /// Up to `limit` documents of the transit with `_id` after `after`, in `_id` order.
    pub async fn accounts_chunk(
        &self,
        transit: i32,
        after: i64,
        limit: i64,
    ) -> Result<Vec<StoreAccount>, ReconError> {
        self.find(
            doc! { "progress.transit_id": transit, "_id": { "$gt": after } },
            Some(limit),
        )
        .await
    }

    /// The documents among `ids`, in `_id` order.
    pub async fn accounts(&self, ids: &[i64]) -> Result<Vec<StoreAccount>, ReconError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        self.find(doc! { "_id": { "$in": ids.to_vec() } }, None)
            .await
    }

    async fn summed(&self, filter: Document) -> Result<StorePostings, ReconError> {
        let pipeline = [
            doc! { "$match": filter },
            doc! { "$group": {
                "_id": { "a": "$account_id", "t": "$posting_type", "j": "$adjustment" },
                "n": { "$sum": 1 },
                "amount": { "$sum": "$amount" },
            } },
        ];
        let groups: Vec<Document> = self
            .postings
            .aggregate(pipeline)
            .await
            .map_err(mongo_err)?
            .try_collect()
            .await
            .map_err(mongo_err)?;
        let mut out = StorePostings::new();
        for g in groups {
            let bad = || malformed(format!("postings group {g}"));
            let key = g.get_document("_id").map_err(|_| bad())?;
            let account = match key.get("a") {
                Some(Bson::Int64(n)) => *n,
                Some(Bson::Int32(n)) => i64::from(*n),
                _ => return Err(bad()),
            };
            let posting_type = key.get_str("t").map_err(|_| bad())?;
            let adjustment = key.get_bool("j").map_err(|_| bad())?;
            let n = whole(g.get("n")).ok_or_else(bad)?;
            let amount: Decimal = match g.get("amount") {
                Some(Bson::Decimal128(x)) => {
                    ::readstore::store::from_decimal128(*x).map_err(|_| bad())?
                }
                _ => return Err(bad()),
            };
            out.insert((account, posting_type.to_string(), adjustment), (n, amount));
        }
        Ok(out)
    }

    /// The transit's postings booked on `day` (index `transit_booked`).
    pub async fn day_postings(&self, transit: i32, day: Date) -> Result<StorePostings, ReconError> {
        self.summed(doc! { "transit_id": transit, "booking_date": day.to_string() })
            .await
    }

    /// The account's postings of the transit booked on `day` (index `account_booked`). A
    /// posting stored under another transit is not the transit's, as in [`Self::day_postings`].
    pub async fn account_postings(
        &self,
        transit: i32,
        account: i64,
        day: Date,
    ) -> Result<StorePostings, ReconError> {
        self.summed(doc! {
            "account_id": account,
            "booking_date": day.to_string(),
            "transit_id": transit,
        })
        .await
    }
}
