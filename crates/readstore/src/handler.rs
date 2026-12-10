//! Handling one message: decide with the completeness library, apply to the store, repair a
//! diverged account from the ledger.
use crate::body::{self, Body, BodyError, REPORTABLE_POSITIONS};
pub use crate::store::Child;
use crate::store::{self, AccountDoc, Error, PositionsAsOf, PostingRow, ReadStore};
use completeness::{Decision, Diverged, Event, REPAIR_PAUSE, REPAIR_READS, Resume, Why, resume};
use jiff::Timestamp;
use jiff::civil::Date;
use ledger::LedgerError;
use ledger::repair::AccountSnapshot;
use mongodb::bson::{Document, doc};
use rust_decimal::Decimal;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;
use tokio_postgres::Client;
use transaction_rules::AccountType;

/// The first day a whole-history read asks for: PostgreSQL rejects `Date::MIN`.
pub const EARLIEST: Date = jiff::civil::date(1, 1, 1);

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
    /// The ledger as the read-only repair role; `None` until connected, and after a database
    /// error, so that the next read connects again.
    ledger: Option<Client>,
    product: AccountType,
    counts: Counts,
    /// A test hook: after each ledger read of a repair, notify `reached` and wait for `resume`.
    #[doc(hidden)]
    pub pause_after_read: Option<Pause>,
    /// A test hook: after a repair stores the account diverged, before it changes a posting.
    #[doc(hidden)]
    pub pause_after_mark: Option<Pause>,
}

/// The hook of [`Handler::pause_after_read`].
#[doc(hidden)]
#[derive(Clone)]
pub struct Pause {
    pub reached: Arc<Notify>,
    pub resume: Arc<Notify>,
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
            pause_after_read: None,
            pause_after_mark: None,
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
                    return self.repair(doc, rev, Some((&e, value)), seen, now).await;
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
                Ok(child) => {
                    if let Some(c) = &child {
                        self.store.put_child(c).await?;
                    }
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
                self.repair(doc, rev, Some((&e, value)), seen, now).await
            }
        }
    }

    /// Apply the event to `doc` and return the child write it causes, if any; the caller
    /// writes it. A body the store cannot read causes none.
    async fn apply(
        &mut self,
        doc: &mut AccountDoc,
        e: &Event,
        value: &[u8],
        seen: Timestamp,
    ) -> Result<Result<Option<Child>, BodyError>, Error> {
        let b = match body::parse(&e.event_type, value) {
            Ok(b) => b,
            Err(bad) => return Ok(Err(bad)),
        };
        let mut child = None;
        match b {
            Body::Opened(o) => doc.opened_txn_id = Some(o.txn_id.to_string()),
            Body::Posting(p) => {
                if body::balance_affecting(&e.event_type, p.item.as_deref()) {
                    child = Some(Child::Posting(PostingRow {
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
                    }));
                }
            }
            Body::Rejected(r) => {
                child = Some(Child::Rejection(doc! {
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
                }));
            }
            Body::DayClosed(c) => {
                let now = reportable(&c.positions);
                let positions = store::positions_doc(now.iter().map(|(k, v)| (k.as_str(), *v)))?;
                let before = doc.closed_positions.as_ref().map(decimals).transpose()?;
                if before.as_ref() != Some(&now) {
                    child = Some(Child::History(doc! {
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
                    }));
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
        Ok(Ok(child))
    }

    /// Repair the account from the ledger (contract 3, through `completeness::resume`).
    /// `trigger` is the event that caused it, with its bytes; `None` on a retry. Before it
    /// deletes or replaces a child, the repair stores the account diverged, fenced by `rev`
    /// (contract 5); the commit of the repaired progress, after the children, clears it.
    async fn repair(
        &mut self,
        mut doc: AccountDoc,
        mut rev: i64,
        trigger: Option<(&Event, &[u8])>,
        seen: Timestamp,
        now: Timestamp,
    ) -> Result<Outcome, Error> {
        let id = doc.id;
        let held = doc.progress.clone();
        let t = trigger.map(|(e, _)| e);
        let mut from = if held.last == 0 {
            EARLIEST
        } else {
            held.closed_through.or(held.opened_on).unwrap_or(EARLIEST)
        };
        let mut marked = false;
        let mut another = false;
        let mut reads = 0;
        let (s, mut progress, decision) = loop {
            reads += 1;
            let snapshot = match self.read(id, from).await {
                Ok(s) => s,
                Err(e) => {
                    tracing::error!(account = id, error = %e, "the ledger read failed");
                    return self.fail(doc, rev, t, now, reads).await;
                }
            };
            match resume(snapshot.as_ref(), &held, t, seen) {
                Resume::Gone => {
                    tracing::error!(account = id, "the ledger has no such account: dropped");
                    self.mark(&mut doc, &mut rev, &mut marked, t, now).await?;
                    self.store.delete_account(id).await?;
                    return Ok(Outcome::Dropped);
                }
                Resume::Lagging if reads < REPAIR_READS => tokio::time::sleep(REPAIR_PAUSE).await,
                Resume::Lagging => {
                    tracing::error!(account = id, "the ledger never reached the version wanted");
                    return self.fail(doc, rev, t, now, reads).await;
                }
                Resume::Resumed {
                    progress,
                    decision,
                    identity_changed,
                } => {
                    if identity_changed && !another {
                        tracing::error!(account = id, "the id names another account now");
                        self.mark(&mut doc, &mut rev, &mut marked, t, now).await?;
                        self.store.delete_children(id).await?;
                        // nothing of the old account is left: hold no day done for it
                        let diverged = doc.progress.diverged;
                        doc = AccountDoc::new(id);
                        doc.progress.diverged = diverged;
                        another = true;
                        if from != EARLIEST {
                            from = EARLIEST;
                            continue;
                        }
                    }
                    let s = snapshot.expect("resumed from a snapshot");
                    break (s, progress, decision);
                }
            }
        };

        // the snapshot's data, before the record is stored (contract 4)
        let rows = match self.rows(&s) {
            Ok(rows) => rows,
            Err(bad) => {
                tracing::error!(account = id, %bad, "a snapshot posting the store cannot classify");
                return self.fail(doc, rev, t, now, reads).await;
            }
        };
        self.mark(&mut doc, &mut rev, &mut marked, t, now).await?;
        self.store.delete_postings_from(id, from).await?;
        for row in &rows {
            self.store.put_posting(row).await?;
        }
        let mut new = doc;
        new.positions = store::positions_doc(
            s.positions
                .iter()
                .filter(|(n, _)| REPORTABLE_POSITIONS.contains(&n.as_str()))
                .map(|(n, v)| (n.as_str(), *v)),
        )?;
        new.positions_as_of = Some(PositionsAsOf {
            version: s.version,
            day: None,
        });
        new.closed_positions = None;
        std::mem::swap(&mut new.progress, &mut progress);

        match (decision, trigger) {
            (Some(Decision::Apply), Some((e, value))) => {
                match self.apply(&mut new, e, value, seen).await? {
                    Ok(child) => {
                        if let Some(c) = &child {
                            self.store.put_child(c).await?;
                        }
                    }
                    Err(bad) => {
                        tracing::error!(account = id, version = e.version, %bad, "the trigger cannot be read");
                        new.progress.fail_repair(now, e.version);
                        self.store.commit(&new, rev).await?;
                        return Ok(Outcome::Failed { reads });
                    }
                }
                self.counts.applied += 1;
            }
            (Some(Decision::DuplicateLearnHash), Some((e, _))) => new.progress.learn(e, seen),
            (Some(Decision::Diverged(why)), Some((e, _))) => {
                tracing::error!(
                    account = id,
                    version = e.version,
                    ?why,
                    "still diverged after a repair"
                );
                new.progress.fail_repair(now, e.version);
                self.store.commit(&new, rev).await?;
                return Ok(Outcome::Failed { reads });
            }
            _ => {}
        }
        self.store.commit(&new, rev).await?;
        self.counts.repairs += 1;
        Ok(Outcome::Repaired { reads })
    }

    /// Store the account diverged, once per repair, before the repair changes a child. A
    /// conflict means another writer moved the account since it was read: nothing is changed.
    async fn mark(
        &mut self,
        doc: &mut AccountDoc,
        rev: &mut i64,
        marked: &mut bool,
        trigger: Option<&Event>,
        now: Timestamp,
    ) -> Result<(), Error> {
        if *marked {
            return Ok(());
        }
        let wanted = trigger.map_or(doc.progress.last, |e| e.version);
        doc.progress.fail_repair(now, wanted);
        self.store.commit(doc, *rev).await?;
        *rev += 1;
        *marked = true;
        if let Some(p) = &self.pause_after_mark {
            p.reached.notify_one();
            p.resume.notified().await;
        }
        Ok(())
    }

    /// The snapshot's balance-affecting postings. A posting type the ledger's mapping does not
    /// know is an error: the store would otherwise drop a posting.
    fn rows(&self, s: &AccountSnapshot) -> Result<Vec<PostingRow>, String> {
        let mut rows = Vec::new();
        for p in &s.postings {
            let (event_type, item) =
                ledger::events::posting_event_type(&p.posting_type, p.adjustment)
                    .map_err(|e| e.to_string())?;
            if !body::balance_affecting(event_type, item) {
                continue;
            }
            rows.push(PostingRow {
                account_id: s.account_id,
                transit_id: s.transit_id,
                event_type: event_type.to_string(),
                item: item.map(String::from),
                month: item.map(|_| p.value_date.strftime("%Y-%m").to_string()),
                posting_type: p.posting_type.clone(),
                booking_date: p.booking_date,
                value_date: p.value_date,
                amount: p.amount,
                adjustment: p.adjustment,
                sequence: p.sequence,
                parent_sequence: p.parent_sequence,
                txn_id: p.txn_id.map(|t| t.to_string()),
                version: None,
                event_id: None,
                recorded_at: None,
            });
        }
        Ok(rows)
    }

    /// A failed repair: the held record, diverged, wanting the trigger's version or the version
    /// already wanted.
    async fn fail(
        &mut self,
        mut doc: AccountDoc,
        rev: i64,
        trigger: Option<&Event>,
        now: Timestamp,
        reads: u32,
    ) -> Result<Outcome, Error> {
        let wanted = trigger.map_or(doc.progress.last, |e| e.version);
        doc.progress.fail_repair(now, wanted);
        self.store.commit(&doc, rev).await?;
        Ok(Outcome::Failed { reads })
    }

    /// One read of the account, connecting first if needed.
    async fn read(&mut self, id: i64, from: Date) -> Result<Option<AccountSnapshot>, LedgerError> {
        if self.ledger.is_none() {
            let mut config: tokio_postgres::Config = self.repair_url.parse()?;
            config
                .connect_timeout(Duration::from_secs(5))
                .keepalives(true)
                .keepalives_idle(Duration::from_secs(30))
                .options("-c statement_timeout=10000");
            self.ledger = Some(ledger::db::connect_with(&config).await?);
        }
        let client = self.ledger.as_mut().expect("connected");
        let r = ledger::repair::read_account(client, &self.product, id, from).await;
        if matches!(r, Err(LedgerError::Db(_))) {
            // closed, or a statement that timed out: connect again for the next read
            self.ledger = None;
        }
        if let Some(p) = &self.pause_after_read {
            p.reached.notify_one();
            p.resume.notified().await;
        }
        r
    }

    /// Repair, with no trigger, every diverged account whose repair is due at `now`. A repair
    /// that conflicts reloads the account and does nothing if it is no longer due.
    pub async fn retry_due(&mut self, now: Timestamp) -> Result<Vec<(i64, Outcome)>, Error> {
        let mut out = Vec::new();
        for first in self.store.diverged().await? {
            let id = first.id;
            let mut next = Some(first);
            let mut pass = 1;
            loop {
                let doc = match next.take() {
                    Some(d) => d,
                    None => match self.store.account(id).await? {
                        Some(d) => d,
                        None => break,
                    },
                };
                if !doc.progress.diverged.is_some_and(|d| d.due(now)) {
                    break;
                }
                let rev = doc.rev;
                match self.repair(doc, rev, None, now, now).await {
                    Ok(o) => {
                        out.push((id, o));
                        break;
                    }
                    Err(Error::Conflict) if pass < PASSES => pass += 1,
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(out)
    }
}
