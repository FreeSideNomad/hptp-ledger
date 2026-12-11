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
use stages::EventStamps;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tokio_postgres::Client;
use transaction_rules::AccountType;

/// The first day a whole-history read asks for: PostgreSQL rejects `Date::MIN`.
pub const EARLIEST: Date = jiff::civil::date(1, 1, 1);

/// The `application_name` of the read store's connection to the ledger (the profiling spec's
/// list).
pub const APPLICATION_NAME: &str = "readstore";

/// The settings of the repair connection to `url`: named [`APPLICATION_NAME`], with a
/// connect timeout, keepalives and a statement timeout.
pub fn connection(url: &str) -> Result<tokio_postgres::Config, tokio_postgres::Error> {
    let mut config: tokio_postgres::Config = url.parse()?;
    config
        .application_name(APPLICATION_NAME)
        .connect_timeout(Duration::from_secs(5))
        .keepalives(true)
        .keepalives_idle(Duration::from_secs(30))
        .options("-c statement_timeout=10000");
    Ok(config)
}

/// Record `d` under `stage` in `hptp_readstore_stage_seconds`.
pub(crate) fn stage(stage: &'static str, d: Duration) {
    stages::record(stages::READSTORE_STAGE, stage, d);
}

/// Whether an event handled with outcome `o` is durable in the store, so that its legs are
/// recorded: its effect written (applied, a duplicate's progress, or a repair).
fn legs_due(o: Outcome) -> bool {
    matches!(
        o,
        Outcome::Applied | Outcome::Duplicate | Outcome::Repaired { .. }
    )
}

/// What a batch handled, once its writes are durable at `durable_us`: every message of
/// `msgs[..outcomes.len()]` in `hptp_readstore_events_total` (a skipped one too), and the five
/// legs of each one whose outcome is durable.
fn record_handled(msgs: &[Msg], outcomes: &[Outcome], durable_us: i64) {
    for (m, o) in msgs.iter().zip(outcomes) {
        if legs_due(*o) {
            stages::record_durable(&m.stamps, m.received_us, durable_us);
        }
    }
    metrics::counter!("hptp_readstore_events_total").increment(outcomes.len() as u64);
}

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

/// One Kafka message, copied out of the consumer so that no borrowed message is held across a
/// batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Msg {
    pub key: String,
    pub value: Vec<u8>,
    /// The message's Kafka timestamp.
    pub seen: Timestamp,
    pub partition: i32,
    pub offset: i64,
    /// The event's stamps, kept until its batch is durable.
    pub stamps: EventStamps,
    /// When the consumer received the message, in microseconds since the epoch.
    pub received_us: i64,
}

/// What [`Handler::handle_batch`] did: it handled `msgs[..handled]`, and `outcomes[i]` is what
/// [`Handler::handle`] would have returned for `msgs[i]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Batch {
    pub handled: usize,
    pub outcomes: Vec<Outcome>,
}

/// The per-event repairs one batch makes before it stops: a worst-case repair takes about
/// 101 s, and a batch must stay under `max.poll.interval.ms` (300 s).
const BATCH_REPAIRS: u32 = 2;

/// One account in a batch: its document as applied in memory, the `rev` it was read at, and
/// what is pending since its last write.
struct Held {
    doc: AccountDoc,
    rev_read: i64,
    children: Vec<Child>,
    /// The messages applied to `doc` since its last write, by index in the batch.
    since: Vec<usize>,
    applied: u64,
    duplicates: u64,
}

impl Held {
    fn new(doc: AccountDoc) -> Held {
        Held {
            rev_read: doc.rev,
            doc,
            children: Vec::new(),
            since: Vec::new(),
            applied: 0,
            duplicates: 0,
        }
    }
}

/// Whether handling a message read the ledger: what the batch's repair limit counts.
pub(crate) fn is_repair(o: Outcome) -> bool {
    matches!(
        o,
        Outcome::Repaired { .. } | Outcome::Dropped | Outcome::Failed { reads: 1.. }
    )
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
    /// A test hook: in a batch, after the children are written and before the first account
    /// is committed.
    #[doc(hidden)]
    pub pause_before_accounts: Option<Pause>,
    /// A test hook: in a batch, at every exception that reaches the flush, after the
    /// account's children are written and before its document is committed.
    #[doc(hidden)]
    pub pause_before_flush: Option<Pause>,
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
            pause_before_accounts: None,
            pause_before_flush: None,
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
                    late: Some(c.late),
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
            late: None,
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
            let config = connection(&self.repair_url)?;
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

    /// Handle a prefix of `msgs` (see [`Batch`]) with the decisions of [`Handler::handle`],
    /// writing each account at most once: the accounts are loaded in one `find`, the messages
    /// applied in memory, the children written (checked) in one command per collection, then
    /// each changed account committed, fenced by `rev`, in ascending id.
    ///
    /// A repair, a malformed event, an unreadable body or a key that is not an account id goes
    /// through `handle`, after that account's pending children and document are written; the
    /// account then reloads at its next message. The call stops after the message that makes
    /// its second repair. An account whose commit conflicts is redone through `handle`, from
    /// its last write, and those outcomes replace the batch's.
    ///
    /// A conflict redo at the end of the batch does not count the repairs it makes, so it may add
    /// repairs beyond the two that stop the call. That happens only when another writer moved
    /// the account, as on a rebalance.
    ///
    /// Stages: `load` (the account reads, once per batch), `apply` (the in-memory steps, once
    /// per batch that made one), `write` (each write command, in `write` and
    /// `ReadStore::put_children`) and `repair` (each call of `handle`). Once the batch's writes
    /// are done, its handled messages are counted and the durable ones' legs recorded.
    pub async fn handle_batch(&mut self, msgs: &[Msg], now: Timestamp) -> Result<Batch, Error> {
        let loading = Instant::now();
        let mut held = self.load(msgs).await?;
        let mut load = loading.elapsed();
        let mut apply: Option<Duration> = None;
        let mut outcomes = Vec::with_capacity(msgs.len());
        let mut repairs = 0;
        let mut handled = msgs.len();
        for (i, m) in msgs.iter().enumerate() {
            let Ok(account) = m.key.parse::<i64>() else {
                // nothing of any account to flush
                outcomes.push(self.slow(m, now).await?);
                continue;
            };
            let h = match held.entry(account) {
                std::collections::btree_map::Entry::Occupied(o) => o.into_mut(),
                std::collections::btree_map::Entry::Vacant(v) => {
                    let loading = Instant::now();
                    let doc = self
                        .store
                        .account(account)
                        .await?
                        .unwrap_or_else(|| AccountDoc::new(account));
                    load += loading.elapsed();
                    v.insert(Held::new(doc))
                }
            };
            let stepping = Instant::now();
            let stepped = self.step(h, i, m, now).await?;
            *apply.get_or_insert_default() += stepping.elapsed();
            if let Some(o) = stepped {
                outcomes.push(o);
                continue;
            }
            // an exception: this account only is flushed, then handled per event and dropped
            let mut h = held.remove(&account).expect("held");
            self.store.put_children(&h.children).await?;
            if let Some(p) = &self.pause_before_flush {
                p.reached.notify_one();
                p.resume.notified().await;
            }
            repairs += self.write(&mut h, msgs, &mut outcomes, now).await?;
            if repairs >= BATCH_REPAIRS {
                handled = i;
                break;
            }
            let o = self.slow(m, now).await?;
            repairs += u32::from(is_repair(o));
            outcomes.push(o);
            if repairs >= BATCH_REPAIRS {
                handled = i + 1;
                break;
            }
        }
        let children: Vec<Child> = held
            .values_mut()
            .flat_map(|h| std::mem::take(&mut h.children))
            .collect();
        self.store.put_children(&children).await?;
        if let Some(p) = &self.pause_before_accounts {
            p.reached.notify_one();
            p.resume.notified().await;
        }
        for h in held.values_mut() {
            self.write(h, msgs, &mut outcomes, now).await?;
        }
        stage("load", load);
        if let Some(d) = apply {
            stage("apply", d);
        }
        record_handled(msgs, &outcomes, stages::now_us());
        Ok(Batch { handled, outcomes })
    }

    /// `m` through the per-event path, [`Handler::handle`], its time under stage `repair`.
    async fn slow(&mut self, m: &Msg, now: Timestamp) -> Result<Outcome, Error> {
        let started = Instant::now();
        let o = self.handle(&m.key, &m.value, m.seen, now).await;
        stage("repair", started.elapsed());
        o
    }

    /// The batch's accounts, in one `find`; an account not stored yet is new, at `rev` 0.
    async fn load(&self, msgs: &[Msg]) -> Result<BTreeMap<i64, Held>, Error> {
        let ids: BTreeSet<i64> = msgs.iter().filter_map(|m| m.key.parse().ok()).collect();
        let ids: Vec<i64> = ids.into_iter().collect();
        let mut held: BTreeMap<i64, Held> = self
            .store
            .accounts(&ids)
            .await?
            .into_iter()
            .map(|d| (d.id, Held::new(d)))
            .collect();
        for id in ids {
            held.entry(id)
                .or_insert_with(|| Held::new(AccountDoc::new(id)));
        }
        Ok(held)
    }

    /// Message `i` decided and applied in memory, as `pass` does; `None` for an exception,
    /// which changes nothing.
    async fn step(
        &mut self,
        h: &mut Held,
        i: usize,
        m: &Msg,
        now: Timestamp,
    ) -> Result<Option<Outcome>, Error> {
        let e = match Event::parse(&m.value) {
            Ok(e) if e.account_id == h.doc.id => e,
            _ => return Ok(None),
        };
        let o = match h.doc.progress.decide(&e) {
            Decision::Diverged(Why::StillDiverged) => {
                if h.doc.progress.diverged.is_some_and(|d| d.due(now)) {
                    return Ok(None);
                }
                h.doc.progress.saw(e.version);
                Outcome::Failed { reads: 0 }
            }
            Decision::Duplicate => {
                h.doc.progress.touch(e.version, m.seen);
                h.duplicates += 1;
                Outcome::Duplicate
            }
            Decision::DuplicateLearnHash => {
                h.doc.progress.learn(&e, m.seen);
                h.duplicates += 1;
                Outcome::Duplicate
            }
            // a body the store cannot read changes nothing before it is found
            Decision::Apply => match self.apply(&mut h.doc, &e, &m.value, m.seen).await? {
                Ok(child) => {
                    h.children.extend(child);
                    h.applied += 1;
                    Outcome::Applied
                }
                Err(_) => return Ok(None),
            },
            Decision::Diverged(_) => return Ok(None),
        };
        h.since.push(i);
        Ok(Some(o))
    }

    /// Commit the held account if it changed; its children are already written. On success
    /// its counts are added. On `Conflict` its messages since its last write are redone
    /// through `handle`, in order, their outcomes replacing the batch's. The repairs the redo
    /// made.
    async fn write(
        &mut self,
        h: &mut Held,
        msgs: &[Msg],
        outcomes: &mut [Outcome],
        now: Timestamp,
    ) -> Result<u32, Error> {
        if h.since.is_empty() {
            return Ok(0);
        }
        let started = Instant::now();
        let committed = self.store.commit(&h.doc, h.rev_read).await;
        store::record_write("accounts", started.elapsed());
        match committed {
            Ok(()) => {
                h.rev_read += 1;
                h.doc.rev = h.rev_read;
                h.since.clear();
                self.counts.applied += std::mem::take(&mut h.applied);
                self.counts.duplicates += std::mem::take(&mut h.duplicates);
                Ok(0)
            }
            Err(Error::Conflict) => {
                tracing::warn!(
                    account = h.doc.id,
                    "the account moved during the batch: its messages go through one at a time"
                );
                // the held document is stale: nothing pending of it is counted or written again
                h.applied = 0;
                h.duplicates = 0;
                h.children.clear();
                let mut repairs = 0;
                for j in std::mem::take(&mut h.since) {
                    let o = self.slow(&msgs[j], now).await?;
                    repairs += u32::from(is_repair(o));
                    outcomes[j] = o;
                }
                Ok(repairs)
            }
            Err(e) => Err(e),
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    fn msg(offset: i64, stamps: EventStamps) -> Msg {
        Msg {
            key: "1".into(),
            value: Vec::new(),
            seen: Timestamp::UNIX_EPOCH,
            partition: 0,
            offset,
            stamps,
            received_us: 1_000_000,
        }
    }

    fn count(text: &str, prefix: &str) -> f64 {
        text.lines()
            .filter(|l| l.starts_with(prefix))
            .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
            .sum()
    }

    #[test]
    fn only_a_durable_outcome_records_legs() {
        assert!(legs_due(Outcome::Applied));
        assert!(legs_due(Outcome::Duplicate));
        assert!(legs_due(Outcome::Repaired { reads: 1 }));
        assert!(!legs_due(Outcome::Dropped));
        assert!(!legs_due(Outcome::Failed { reads: 0 }));
        assert!(!legs_due(Outcome::Failed { reads: 2 }));
        assert!(!legs_due(Outcome::Skipped));
    }

    #[test]
    fn a_batch_counts_every_handled_message_and_the_legs_of_the_durable_ones() {
        let (recorder, metrics) = telemetry::recorder(&[]);
        let stamped = EventStamps {
            accepted_us: Some(997_000),
            handled_us: Some(998_000),
            log_append_us: Some(999_000),
        };
        // the fourth message was not handled (the batch stopped): no outcome, not counted
        let msgs = [
            msg(0, stamped),
            msg(1, stamped),
            msg(2, EventStamps::default()),
            msg(3, stamped),
        ];
        let outcomes = [Outcome::Applied, Outcome::Skipped, Outcome::Duplicate];
        ::metrics::with_local_recorder(&recorder, || record_handled(&msgs, &outcomes, 1_002_000));
        let text = metrics.render();
        assert_eq!(count(&text, "hptp_readstore_events_total "), 3.0, "{text}");
        let ev = "hptp_event_stage_seconds";
        // one durable message with stamps: the skipped one is not durable, the unstamped one
        // has no legs
        for leg in [
            "queue_wait",
            "ledger_to_kafka",
            "kafka_to_consumer",
            "receive_to_durable",
            "accept_to_applied",
        ] {
            let c = count(&text, &format!("{ev}_count{{stage=\"{leg}\"}}"));
            assert_eq!(c, 1.0, "{leg}: {text}");
        }
        assert_eq!(
            count(&text, &format!("{ev}_sum{{stage=\"receive_to_durable\"}}")),
            0.002
        );
        assert!(
            telemetry::unexpected_label_values(&text).is_empty(),
            "{text}"
        );
    }
}
