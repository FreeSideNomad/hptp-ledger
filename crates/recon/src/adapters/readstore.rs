//! The read store's closed days (contract 5), read from MongoDB as a user that may only read
//! `accounts` and `postings`, on the primary with `readConcern` majority. Three reads: the
//! transit's `accounts`, the day's `postings`, then the counted accounts again. The day is
//! closed only if the counted accounts are done, not diverged and unchanged (`rev`) across the
//! two reads of `accounts`; otherwise it is "not closed yet" and asked again on the next pass.
use crate::check::{Source, SourceDay};
use crate::error::ReconError;
use ::readstore::body::KEPT_POSTING_TYPES;
use completeness::AccountProgress;
use futures::TryStreamExt;
use futures::future::BoxFuture;
use jiff::civil::Date;
use mongodb::bson::{Bson, Document, doc};
use mongodb::options::{ClientOptions, ReadConcern, ReadPreference, SelectionCriteria};
use mongodb::{Collection, Database};
use rust_decimal::Decimal;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

/// The fields of an `accounts` document reconciliation reads.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Stored {
    #[serde(rename = "_id")]
    pub id: i64,
    pub rev: i64,
    pub progress: AccountProgress,
}

fn mongo_err(e: impl std::fmt::Display) -> ReconError {
    ReconError::Store(format!("read store: {e}"))
}

/// Contract 5's rule. `first` are the transit's records (read 1); `again` the counted accounts
/// read after the postings (read 3); `totals` the postings of the day (read 2).
pub fn judge(
    transit: i32,
    day: Date,
    counted: &[i64],
    first: &[Stored],
    again: &[Stored],
    totals: BTreeMap<(String, bool), (u64, Decimal)>,
) -> Option<SourceDay> {
    let by_id =
        |s: &[Stored]| -> BTreeMap<i64, Stored> { s.iter().map(|a| (a.id, a.clone())).collect() };
    let (one, three) = (by_id(first), by_id(again));
    let settled = |a: &Stored| {
        a.progress.transit_id == Some(transit)
            && a.progress.is_done_for(day)
            && a.progress.diverged.is_none()
    };
    let counted_closed = counted.iter().all(|id| match (one.get(id), three.get(id)) {
        (Some(a), Some(b)) => settled(a) && settled(b) && a.rev == b.rev,
        _ => false,
    });
    let counting: Vec<&Stored> = first.iter().filter(|a| a.progress.counts_on(day)).collect();
    let others_closed = counting
        .iter()
        .all(|a| a.progress.is_done_for(day) && a.progress.diverged.is_none());
    if !(counted_closed && others_closed) {
        return None;
    }
    Some(SourceDay {
        accounts: counting.iter().map(|a| a.id).collect(),
        failed: counting
            .iter()
            .filter(|a| a.progress.announced_failed_for(day))
            .map(|a| a.id)
            .collect(),
        totals,
        posting_types: Some(KEPT_POSTING_TYPES.iter().map(|t| t.to_string()).collect()),
        damaged: Vec::new(),
    })
}

/// The read store's database (`MONGODB_URI`, `MONGODB_DATABASE`).
pub struct ReadStoreSource {
    accounts: Collection<Stored>,
    postings: Collection<Document>,
}

impl ReadStoreSource {
    /// Connect with `readPreference=primary` and `readConcern=majority`, whatever the URI says.
    pub async fn connect(uri: &str, database: &str) -> Result<ReadStoreSource, ReconError> {
        let mut options = ClientOptions::parse(uri).await.map_err(mongo_err)?;
        options.selection_criteria =
            Some(SelectionCriteria::ReadPreference(ReadPreference::Primary));
        options.read_concern = Some(ReadConcern::majority());
        let client = mongodb::Client::with_options(options).map_err(mongo_err)?;
        Ok(ReadStoreSource::new(&client.database(database)))
    }

    pub fn new(db: &Database) -> ReadStoreSource {
        ReadStoreSource {
            accounts: db.collection("accounts"),
            postings: db.collection("postings"),
        }
    }

    async fn accounts(&self, filter: Document) -> Result<Vec<Stored>, ReconError> {
        self.accounts
            .find(filter)
            .projection(doc! { "rev": 1, "progress": 1 })
            .await
            .map_err(mongo_err)?
            .try_collect()
            .await
            .map_err(mongo_err)
    }

    async fn totals(
        &self,
        transit: i32,
        day: Date,
    ) -> Result<BTreeMap<(String, bool), (u64, Decimal)>, ReconError> {
        let mut cursor = self
            .postings
            .find(doc! { "transit_id": transit, "booking_date": day.to_string() })
            .projection(doc! { "posting_type": 1, "adjustment": 1, "amount": 1 })
            .await
            .map_err(mongo_err)?;
        let mut totals: BTreeMap<(String, bool), (u64, Decimal)> = BTreeMap::new();
        while let Some(d) = cursor.try_next().await.map_err(mongo_err)? {
            let bad = |f: &str| ReconError::Malformed(format!("read-store posting {f}: {d}"));
            let posting_type = d.get_str("posting_type").map_err(|_| bad("posting_type"))?;
            let adjustment = d.get_bool("adjustment").map_err(|_| bad("adjustment"))?;
            let amount = match d.get("amount") {
                Some(Bson::Decimal128(x)) => {
                    ::readstore::store::from_decimal128(*x).map_err(|_| bad("amount"))?
                }
                _ => return Err(bad("amount")),
            };
            let e = totals
                .entry((posting_type.to_string(), adjustment))
                .or_default();
            e.0 += 1;
            e.1 += amount;
        }
        Ok(totals)
    }

    async fn read(
        &self,
        transit: i32,
        day: Date,
        counted: &[i64],
    ) -> Result<Option<SourceDay>, ReconError> {
        let first = self
            .accounts(doc! { "progress.transit_id": transit })
            .await?;
        let totals = self.totals(transit, day).await?;
        let ids: BTreeSet<i64> = counted.iter().copied().collect();
        let ids: Vec<i64> = ids.into_iter().collect();
        let again = self.accounts(doc! { "_id": { "$in": ids } }).await?;
        Ok(judge(transit, day, counted, &first, &again, totals))
    }
}

impl Source for ReadStoreSource {
    fn name(&self) -> &str {
        "readstore"
    }

    fn day<'a>(
        &'a self,
        transit: i32,
        day: Date,
        counted: &'a [i64],
    ) -> BoxFuture<'a, Result<Option<SourceDay>, ReconError>> {
        Box::pin(self.read(transit, day, counted))
    }
}
