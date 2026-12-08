//! Handling one message: decide with the completeness library, apply to the store, repair a
//! diverged account from the ledger.
use crate::body::{self, Body, BodyError, REPORTABLE_POSITIONS};
use crate::store::{self, AccountDoc, Error, PositionsAsOf, PostingRow, ReadStore};
use completeness::{Decision, Diverged, Event, Why};
use jiff::Timestamp;
use mongodb::bson::{Document, doc};
use rust_decimal::Decimal;
use std::collections::BTreeMap;
use tokio_postgres::Client;
use transaction_rules::AccountType;

/// A pass that conflicts this many times in a row stops the process.
const PASSES: u32 = 3;

/// What handling one message did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Applied,
    Duplicate,
    /// The account diverged and was replaced from the ledger after `reads` reads.
    Repaired {
        reads: u32,
    },
    /// The ledger has no such account: the store dropped it.
    Dropped,
    /// The account is diverged after `reads` reads (0: no repair was due).
    Failed {
        reads: u32,
    },
    /// A key that is not an account id.
    Skipped,
}

/// What the handler has done since it was made.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    pub applied: u64,
    pub duplicates: u64,
    pub repairs: u64,
}

pub struct Handler {
    store: ReadStore,
    repair_url: String,
    /// The ledger as the read-only repair role; `None` until connected, and after it closed.
    ledger: Option<Client>,
    product: AccountType,
    counts: Counts,
}

/// The reportable positions of a `day_closed`.
fn reportable(positions: &BTreeMap<String, Decimal>) -> BTreeMap<String, Decimal> {
    REPORTABLE_POSITIONS
        .iter()
        .filter_map(|p| positions.get(*p).map(|v| (p.to_string(), *v)))
        .collect()
}

fn decimals(d: &Document) -> Result<BTreeMap<String, Decimal>, Error> {
    d.iter()
        .map(|(k, v)| match v {
            mongodb::bson::Bson::Decimal128(x) => Ok((k.clone(), store::from_decimal128(*x)?)),
            other => Err(Error::Data(format!("position {k} is {other}"))),
        })
        .collect()
}

impl Handler {
    /// A handler writing to `store`, repairing from `repair_url` (the read-only role) for
    /// accounts of `product`. The ledger is connected at the first repair.
    pub async fn new(
        store: ReadStore,
        repair_url: &str,
        product: AccountType,
    ) -> Result<Handler, Error> {
        Ok(Handler {
            store,
            repair_url: repair_url.to_string(),
            ledger: None,
            product,
            counts: Counts::default(),
        })
    }

    pub fn counts(&self) -> Counts {
        self.counts
    }

    /// Handle one message: `key` the account id (contract 2), `value` the event's bytes, `seen`
    /// the message's Kafka timestamp, `now` the time a failed repair is marked with. A pass that
    /// conflicts with another writer starts again, at most three times.
    pub async fn handle(
        &mut self,
        key: &str,
        value: &[u8],
        seen: Timestamp,
        now: Timestamp,
    ) -> Result<Outcome, Error> {
        let Ok(account) = key.parse::<i64>() else {
            tracing::error!(key, "a message whose key is not an account id: skipped");
            return Ok(Outcome::Skipped);
        };
        let mut pass = 1;
        loop {
            match self.pass(account, value, seen, now).await {
                Err(Error::Conflict) if pass < PASSES => pass += 1,
                other => return other,
            }
        }
    }

    async fn pass(
        &mut self,
        account: i64,
        value: &[u8],
        seen: Timestamp,
        now: Timestamp,
    ) -> Result<Outcome, Error> {
        let mut doc = self
            .store
            .account(account)
            .await?
            .unwrap_or_else(|| AccountDoc::new(account));
        let rev = doc.rev;
        let e = match Event::parse(value) {
            Ok(e) if e.account_id == account => e,
            other => {
                tracing::error!(account, ?other, "an event the store cannot read: repairing");
                let wanted = doc
                    .progress
                    .diverged
                    .map_or(doc.progress.last, |d| d.wanted);
                doc.progress.diverged = Some(Diverged::due_now(wanted));
                return self.repair(doc, rev, None, seen, now).await;
            }
        };
        match doc.progress.decide(&e) {
            Decision::Diverged(Why::StillDiverged) => {
                doc.progress.saw(e.version);
                if doc.progress.diverged.is_some_and(|d| d.due(now)) {
                    return self.repair(doc, rev, Some(&e), seen, now).await;
                }
                self.store.commit(&doc, rev).await?;
                Ok(Outcome::Failed { reads: 0 })
            }
            Decision::Duplicate => {
                doc.progress.touch(e.version, seen);
                self.store.commit(&doc, rev).await?;
                self.counts.duplicates += 1;
                Ok(Outcome::Duplicate)
            }
            Decision::DuplicateLearnHash => {
                doc.progress.learn(&e, seen);
                self.store.commit(&doc, rev).await?;
                self.counts.duplicates += 1;
                Ok(Outcome::Duplicate)
            }
            Decision::Apply => match self.apply(&mut doc, &e, value, seen).await? {
                Ok(()) => {
                    self.store.commit(&doc, rev).await?;
                    self.counts.applied += 1;
                    Ok(Outcome::Applied)
                }
                Err(bad) => {
                    tracing::error!(account, version = e.version, %bad, "an event the store cannot read: repairing");
                    let wanted = doc
                        .progress
                        .diverged
                        .map_or(e.version, |d| d.wanted.max(e.version));
                    doc.progress.diverged = Some(Diverged::due_now(wanted));
                    self.repair(doc, rev, None, seen, now).await
                }
            },
            Decision::Diverged(why) => {
                tracing::warn!(account, version = e.version, ?why, "diverged: repairing");
                self.repair(doc, rev, Some(&e), seen, now).await
            }
        }
    }

    /// Write the event's child, if any, and apply it to `doc`. A body the store cannot read
    /// writes nothing.
    async fn apply(
        &mut self,
        doc: &mut AccountDoc,
        e: &Event,
        value: &[u8],
        seen: Timestamp,
    ) -> Result<Result<(), BodyError>, Error> {
        let b = match body::parse(&e.event_type, value) {
            Ok(b) => b,
            Err(bad) => return Ok(Err(bad)),
        };
        match b {
            Body::Opened(o) => doc.opened_txn_id = Some(o.txn_id.to_string()),
            Body::Posting(p) => {
                if body::balance_affecting(&e.event_type, p.item.as_deref()) {
                    self.store
                        .put_posting(&PostingRow {
                            account_id: e.account_id,
                            transit_id: e.transit_id,
                            event_type: e.event_type.clone(),
                            item: p.item,
                            month: p.month,
                            posting_type: p.posting_type,
                            booking_date: e.booking_date,
                            value_date: p.value_date,
                            amount: p.amount,
                            adjustment: p.adjustment,
                            sequence: p.sequence,
                            parent_sequence: p.parent_sequence,
                            txn_id: p.txn_id.map(|t| t.to_string()),
                            version: Some(e.version),
                            event_id: Some(p.event_id),
                            recorded_at: Some(e.recorded_at),
                        })
                        .await?;
                }
            }
            Body::Rejected(r) => {
                self.store
                    .put_rejection(doc! {
                        "_id": r.event_id,
                        "account_id": e.account_id,
                        "transit_id": e.transit_id,
                        "version": e.version,
                        "booking_date": e.booking_date.to_string(),
                        "booked": store::booked(e.booking_date)?,
                        "txn_id": r.txn_id.to_string(),
                        "posting_type": r.posting_type,
                        "amount": store::to_decimal128(r.amount)?,
                        "value_date": r.value_date.to_string(),
                        "reason": r.reason,
                        "rule": r.rule,
                        "recorded_at": e.recorded_at.to_string(),
                    })
                    .await?;
            }
            Body::DayClosed(c) => {
                let now = reportable(&c.positions);
                let positions = store::positions_doc(now.iter().map(|(k, v)| (k.as_str(), *v)))?;
                let before = doc.closed_positions.as_ref().map(decimals).transpose()?;
                if before.as_ref() != Some(&now) {
                    self.store
                        .put_history(doc! {
                            "_id": c.event_id,
                            "account_id": e.account_id,
                            "transit_id": e.transit_id,
                            "version": e.version,
                            "day": c.day.to_string(),
                            "booking_date": e.booking_date.to_string(),
                            "booked": store::booked(e.booking_date)?,
                            "late": c.late,
                            "positions": positions.clone(),
                            "recorded_at": e.recorded_at.to_string(),
                        })
                        .await?;
                }
                doc.positions = positions.clone();
                doc.closed_positions = Some(positions);
                doc.positions_as_of = Some(PositionsAsOf {
                    version: e.version,
                    day: Some(c.day.to_string()),
                });
            }
            Body::DayEndFailed(_) => {}
        }
        doc.progress.apply(e, seen);
        doc.updated_at = Some(e.recorded_at.to_string());
        Ok(Ok(()))
    }

    /// Repair the account from the ledger. Not built yet (Task 4): a failed repair.
    async fn repair(
        &mut self,
        mut doc: AccountDoc,
        rev: i64,
        trigger: Option<&Event>,
        _seen: Timestamp,
        now: Timestamp,
    ) -> Result<Outcome, Error> {
        let _ = (&self.repair_url, &self.ledger, &self.product);
        let wanted = trigger.map_or(doc.progress.last, |t| t.version);
        doc.progress.fail_repair(now, wanted);
        self.store.commit(&doc, rev).await?;
        Ok(Outcome::Failed { reads: 0 })
    }
}
