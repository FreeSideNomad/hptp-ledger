//! Handling messages and repairs (plan 8, "Handling a message", "A repair"). All completeness
//! logic is the library's: `decide`, `apply`, `resume`, `retry_due`; the GL adds its lines,
//! the order of its writes and the repair budget.
use crate::GlError;
use crate::held::Held;
use crate::line::Line;
use crate::rules::Rules;
use crate::store::{self, Write, Writes};
use crate::write;
use completeness::{
    AccountProgress, Decision, Diverged, Event, REPAIR_PAUSE, REPAIR_READS, Resume, Why, resume,
};
use jiff::Timestamp;
use jiff::civil::Date;
use ledger::LedgerError;
use ledger::repair::AccountSnapshot;
use object_store::ObjectStore;
use std::collections::BTreeSet;
use std::sync::Arc;
use tokio_postgres::Client;
use transaction_rules::AccountType;

/// Ledger reads per turn of the consumer loop, shared by the repairs of a batch and the
/// retries after it.
pub const REPAIR_BUDGET: u32 = 20;

/// `from` for an account the GL does not hold: no postings.
const NO_POSTINGS: Date = Date::constant(9999, 12, 31);

/// Contract 3's read, as the GL needs it.
pub trait LedgerRead {
    fn read(
        &mut self,
        account_id: i64,
        from: Date,
    ) -> impl Future<Output = Result<Option<AccountSnapshot>, LedgerError>>;
}

/// The ledger's primary as the read-only repair role, with the deployment's product.
pub struct LedgerClient {
    pub client: Client,
    pub product: AccountType,
}

impl LedgerRead for LedgerClient {
    async fn read(
        &mut self,
        account_id: i64,
        from: Date,
    ) -> Result<Option<AccountSnapshot>, LedgerError> {
        ledger::repair::read_account(&mut self.client, &self.product, account_id, from).await
    }
}

/// The GL's connections.
pub struct Io<L> {
    pub gl: Client,
    pub ledger: L,
    pub objects: Arc<dyn ObjectStore>,
}

/// What handling a message or a retry did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Applied,
    Duplicate,
    /// Applied, but its line is on a day already written: logged and counted, not stored.
    Late,
    /// Not an event, or a posting event with a field missing: the account is due a repair.
    Malformed,
    Repaired {
        reads: u32,
    },
    /// The ledger has no such account.
    Gone,
    Failed {
        reads: u32,
    },
    /// Still diverged and not due: the event raised `wanted`.
    Diverged,
    /// Left to a later turn: the repair budget is spent.
    Deferred,
}

pub struct State {
    pub held: Held,
    pub rules: Rules,
    writes: Writes,
    /// Every partition was read to its watermark at start (plan 8, "The catch-up barrier").
    barrier_passed: bool,
    /// The latest Kafka timestamp read: `seen` for a retry.
    pub last_seen: Timestamp,
    budget: u32,
    touched: BTreeSet<i32>,
    pub late: u64,
}

impl State {
    pub fn new(held: Held, rules: Rules) -> State {
        State {
            held,
            rules,
            writes: Writes::default(),
            barrier_passed: false,
            last_seen: Timestamp::UNIX_EPOCH,
            budget: REPAIR_BUDGET,
            touched: BTreeSet::new(),
            late: 0,
        }
    }

    /// A new turn of the consumer loop: the repair budget is full again.
    pub fn new_turn(&mut self) {
        self.budget = REPAIR_BUDGET;
    }

    pub fn budget(&self) -> u32 {
        self.budget
    }

    pub fn barrier_passed(&self) -> bool {
        self.barrier_passed
    }

    /// The backlog is read: every transit is considered for writing from now on.
    pub fn pass_barrier(&mut self) {
        if !self.barrier_passed {
            self.barrier_passed = true;
            self.touched.extend(self.held.transits.keys().copied());
        }
    }

    pub fn writes(&self) -> &Writes {
        &self.writes
    }

    fn upsert(&mut self, p: AccountProgress) {
        if let Some(t) = p.transit_id {
            self.touched.insert(t);
        }
        self.writes.push(Write::Upsert(p.clone()));
        self.held.upsert(p);
    }

    /// Store `line` unless its day is written (then it is late).
    fn add_line(&mut self, line: Line) -> bool {
        if self
            .held
            .written_through(line.transit_id)
            .is_some_and(|w| line.booking_date <= w)
        {
            tracing::error!(
                account = line.account_id,
                sequence = line.sequence,
                booking_date = %line.booking_date,
                "a line on a day already written: in no file"
            );
            self.late += 1;
            return false;
        }
        self.touched.insert(line.transit_id);
        self.writes.push(Write::AddLines(vec![line]));
        true
    }

    /// Handle one message: `key` the account id, `value` the event's bytes, `seen` its Kafka
    /// timestamp.
    pub async fn handle<L: LedgerRead>(
        &mut self,
        ledger: &mut L,
        key: &str,
        value: &[u8],
        seen: Timestamp,
        now: Timestamp,
    ) -> Result<Outcome, GlError> {
        self.last_seen = self.last_seen.max(seen);
        let Ok(id) = key.parse::<i64>() else {
            tracing::error!(key, "a message whose key is not an account id: skipped");
            return Ok(Outcome::Malformed);
        };
        let e = match Event::parse(value) {
            Ok(e) => e,
            Err(m) => {
                tracing::error!(account = id, "{m}");
                return Ok(self.malformed(id, None));
            }
        };
        let line = match Line::from_event(&e, value) {
            Ok(l) => l,
            Err(GlError::Payload { field, detail }) => {
                tracing::error!(account = id, version = e.version, field, "{detail}");
                return Ok(self.malformed(id, Some(e.version)));
            }
            Err(other) => return Err(other),
        };
        let mut p = self
            .held
            .get(id)
            .cloned()
            .unwrap_or_else(|| AccountProgress::new(id));
        Ok(match p.decide(&e) {
            Decision::Apply => {
                p.apply(&e, seen);
                self.upsert(p);
                match line {
                    Some(l) => {
                        if self.add_line(l) {
                            Outcome::Applied
                        } else {
                            Outcome::Late
                        }
                    }
                    None => Outcome::Applied,
                }
            }
            Decision::Duplicate => {
                p.touch(e.version, seen);
                self.upsert(p);
                Outcome::Duplicate
            }
            Decision::DuplicateLearnHash => {
                p.learn(&e, seen);
                self.upsert(p);
                Outcome::Duplicate
            }
            Decision::Diverged(Why::StillDiverged) => {
                p.saw(e.version);
                let due = p.diverged.is_some_and(|d| d.due(now));
                self.upsert(p);
                if due {
                    self.repair(ledger, id, Some((&e, line)), seen, now).await
                } else {
                    Outcome::Diverged
                }
            }
            Decision::Diverged(why) => {
                tracing::warn!(account = id, version = e.version, ?why, "diverged");
                self.repair(ledger, id, Some((&e, line)), seen, now).await
            }
        })
    }

    /// Mark `id` diverged and due now (contract 4, `Diverged::due_now`).
    fn malformed(&mut self, id: i64, version: Option<i64>) -> Outcome {
        let mut p = self
            .held
            .get(id)
            .cloned()
            .unwrap_or_else(|| AccountProgress::new(id));
        let wanted = p
            .diverged
            .map_or(p.last, |d| d.wanted)
            .max(version.unwrap_or(0));
        p.diverged = Some(Diverged::due_now(wanted));
        self.upsert(p);
        Outcome::Malformed
    }

    /// Mark `id` diverged and due now without a read: the budget is spent.
    fn defer(&mut self, id: i64, wanted: Option<i64>) -> Outcome {
        self.malformed(id, wanted);
        Outcome::Deferred
    }

    /// A failed repair tried at `now`.
    fn fail(&mut self, mut p: AccountProgress, now: Timestamp, wanted: i64, reads: u32) -> Outcome {
        p.fail_repair(now, wanted);
        self.upsert(p);
        Outcome::Failed { reads }
    }

    /// Repair `id` from the ledger: `trigger` is the event that caused it (with its line),
    /// `None` on a retry.
    async fn repair<L: LedgerRead>(
        &mut self,
        ledger: &mut L,
        id: i64,
        trigger: Option<(&Event, Option<Line>)>,
        seen: Timestamp,
        now: Timestamp,
    ) -> Outcome {
        let held = self
            .held
            .get(id)
            .cloned()
            .unwrap_or_else(|| AccountProgress::new(id));
        let event = trigger.as_ref().map(|(e, _)| *e);
        let wanted = event
            .map(|e| e.version)
            .or(held.diverged.map(|d| d.wanted))
            .unwrap_or(held.last);
        let mut from = match held.transit_id {
            Some(t) if held.last > 0 => self.held.first_unwritten(t),
            _ => NO_POSTINGS,
        };
        let mut reads = 0;
        while reads < REPAIR_READS {
            if self.budget == 0 {
                return self.defer(id, Some(wanted));
            }
            if reads > 0 {
                tokio::time::sleep(REPAIR_PAUSE).await;
            }
            self.budget -= 1;
            reads += 1;
            let s = match ledger.read(id, from).await {
                Ok(s) => s,
                Err(e) => {
                    tracing::error!(account = id, "the repair read failed: {e}");
                    return self.fail(held, now, wanted, reads);
                }
            };
            // the lines start at the first unwritten day of the transit the account is in now
            if let Some(s) = &s {
                let needed = self.held.first_unwritten(s.transit_id);
                if needed < from {
                    from = needed;
                    continue;
                }
            }
            match resume(s.as_ref(), &held, event, seen) {
                Resume::Gone => {
                    tracing::warn!(account = id, "the ledger has no such account: removed");
                    self.writes.push(Write::Remove(id));
                    self.held.remove(id);
                    return Outcome::Gone;
                }
                Resume::Lagging => continue,
                Resume::Resumed {
                    progress,
                    decision,
                    identity_changed,
                } => {
                    let s = s.expect("a snapshot resumed");
                    if identity_changed {
                        tracing::warn!(account = id, transit = s.transit_id, "identity changed");
                    }
                    self.writes.push(Write::DeleteLines { account: id, from });
                    self.upsert(progress.clone());
                    for p in &s.postings {
                        self.add_line(Line::from_snapshot(id, s.transit_id, p));
                    }
                    let mut progress = progress;
                    match (decision, trigger) {
                        (Some(Decision::Apply), Some((e, line))) => {
                            progress.apply(e, seen);
                            self.upsert(progress);
                            if let Some(l) = line {
                                self.add_line(l);
                            }
                        }
                        (Some(Decision::DuplicateLearnHash), Some((e, _))) => {
                            progress.learn(e, seen);
                            self.upsert(progress);
                        }
                        (Some(Decision::Diverged(why)), Some((e, _))) => {
                            tracing::error!(account = id, ?why, "still diverged after a repair");
                            return self.fail(progress, now, e.version, reads);
                        }
                        _ => {}
                    }
                    return Outcome::Repaired { reads };
                }
            }
        }
        tracing::error!(
            account = id,
            wanted,
            "the ledger never reached the version wanted"
        );
        self.fail(held, now, wanted, reads)
    }

    /// Repair the accounts due at `now`, the longest-waiting first, within the budget.
    pub async fn repair_due<L: LedgerRead>(
        &mut self,
        ledger: &mut L,
        now: Timestamp,
    ) -> Vec<(i64, Outcome)> {
        let mut due: Vec<(Timestamp, i64)> = self
            .held
            .tracker
            .retry_due(now)
            .into_iter()
            .filter_map(|id| {
                self.held
                    .get(id)
                    .and_then(|p| p.diverged)
                    .map(|d| (d.tried, id))
            })
            .collect();
        due.sort();
        let mut out = Vec::new();
        for (_, id) in due {
            if self.budget == 0 {
                break;
            }
            let seen = self.last_seen;
            out.push((id, self.repair(ledger, id, None, seen, now).await));
        }
        out
    }

    /// Store the batch's writes in one transaction.
    pub async fn commit(&mut self, gl: &mut Client) -> Result<(), GlError> {
        if !self.writes.is_empty() {
            store::commit(gl, &self.writes).await?;
            self.writes = Writes::default();
        }
        Ok(())
    }

    /// Write every day now complete in the transits touched, once the barrier is passed.
    pub async fn write_days(
        &mut self,
        gl: &mut Client,
        objects: &dyn ObjectStore,
    ) -> Result<Vec<(i32, Date)>, GlError> {
        let mut out = Vec::new();
        if !self.barrier_passed {
            return Ok(out);
        }
        for t in std::mem::take(&mut self.touched) {
            for d in self.held.days_to_write(t) {
                write::day(gl, objects, &self.rules, &mut self.held, t, d).await?;
                out.push((t, d));
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Loaded;
    use jiff::SignedDuration;
    use rust_decimal_macros::dec;
    use serde_json::{Value, json};
    use std::collections::{HashMap, VecDeque};

    fn day(n: i8) -> Date {
        Date::new(2027, 1, n).unwrap()
    }

    fn t0() -> Timestamp {
        "2027-01-04T10:00:00Z".parse().unwrap()
    }

    fn secs(n: i64) -> SignedDuration {
        SignedDuration::from_secs(n)
    }

    /// A ledger that answers each account's reads from a queue, and records them.
    #[derive(Default)]
    struct Stub {
        answers: HashMap<i64, VecDeque<Result<Option<AccountSnapshot>, LedgerError>>>,
        calls: Vec<(i64, Date)>,
    }

    impl Stub {
        fn answer(&mut self, id: i64, a: Result<Option<AccountSnapshot>, LedgerError>) {
            self.answers.entry(id).or_default().push_back(a);
        }
    }

    impl LedgerRead for Stub {
        async fn read(
            &mut self,
            account_id: i64,
            from: Date,
        ) -> Result<Option<AccountSnapshot>, LedgerError> {
            self.calls.push((account_id, from));
            self.answers
                .get_mut(&account_id)
                .and_then(|q| q.pop_front())
                .unwrap_or_else(|| Err(LedgerError::Engine("no answer".into())))
        }
    }

    fn bytes(
        id: i64,
        transit: i32,
        version: i64,
        event_type: &str,
        booked: Date,
        f: Value,
    ) -> Vec<u8> {
        let mut m = json!({
            "event_id": format!("{id}:{version}"), "event_type": event_type, "account_id": id,
            "transit_id": transit, "version": version, "booking_date": booked.to_string(),
            "recorded_at": "2027-01-04T10:00:00Z", "prev_hash": null,
        });
        m.as_object_mut()
            .unwrap()
            .extend(f.as_object().unwrap().clone());
        m.to_string().into_bytes()
    }

    fn opened(id: i64, transit: i32) -> Vec<u8> {
        bytes(
            id,
            transit,
            1,
            "account_opened",
            day(1),
            json!({ "product": "savings",
              "product_version": 2, "opened_on": "2027-01-01", "txn_id": null }),
        )
    }

    fn deposit(id: i64, version: i64, booked: Date) -> Vec<u8> {
        bytes(
            id,
            1,
            version,
            "deposited",
            booked,
            json!({ "value_date": booked.to_string(),
              "posting_type": "deposit", "amount": "10", "adjustment": false,
              "sequence": version, "parent_sequence": null, "txn_id": null }),
        )
    }

    fn snapshot(id: i64, transit: i32, version: i64) -> AccountSnapshot {
        AccountSnapshot {
            account_id: id,
            transit_id: transit,
            product: "savings".into(),
            product_version: 2,
            opened_on: day(1),
            open_day: day(4),
            failed_day: None,
            failed_through: None,
            version,
            last_hash: None,
            positions: Vec::new(),
            postings: vec![ledger::repair::SnapshotPosting {
                sequence: version,
                booking_date: day(4),
                value_date: day(4),
                posting_type: "deposit".into(),
                amount: dec!(10),
                adjustment: false,
                parent_sequence: None,
                txn_id: None,
            }],
        }
    }

    fn state(written: &[(i32, Date)]) -> State {
        let loaded = Loaded {
            records: Vec::new(),
            written: written.iter().copied().collect(),
        };
        let dir = std::env::temp_dir().join(format!("gl-state-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("r.json"), r#"{"rules":[]}"#).unwrap();
        State::new(
            Held::new(loaded, None),
            Rules::load(&dir.join("r.json")).unwrap(),
        )
    }

    async fn handle(s: &mut State, l: &mut Stub, id: i64, b: &[u8], now: Timestamp) -> Outcome {
        s.handle(l, &id.to_string(), b, now, now).await.unwrap()
    }

    /// `ids`, each opened in transit 1.
    async fn opened_all(s: &mut State, l: &mut Stub, ids: impl Iterator<Item = i64>) {
        for id in ids {
            assert_eq!(
                handle(s, l, id, &opened(id, 1), t0()).await,
                Outcome::Applied
            );
        }
    }

    fn lines_added(s: &State) -> Vec<(i64, i64)> {
        s.writes()
            .0
            .iter()
            .filter_map(|w| match w {
                Write::AddLines(ls) => Some(ls.iter().map(|l| (l.account_id, l.sequence))),
                _ => None,
            })
            .flatten()
            .collect()
    }

    #[tokio::test]
    async fn an_event_applies_and_adds_its_line() {
        let (mut s, mut l) = (state(&[]), Stub::default());
        opened_all(&mut s, &mut l, [7].into_iter()).await;
        assert_eq!(
            handle(&mut s, &mut l, 7, &deposit(7, 2, day(4)), t0()).await,
            Outcome::Applied
        );
        assert_eq!(
            handle(&mut s, &mut l, 7, &deposit(7, 2, day(4)), t0()).await,
            Outcome::Duplicate
        );
        assert_eq!(lines_added(&s), [(7, 2)]);
        assert!(l.calls.is_empty());
    }

    #[tokio::test]
    async fn a_line_on_a_written_day_is_late_and_not_stored() {
        let (mut s, mut l) = (state(&[(1, day(4))]), Stub::default());
        opened_all(&mut s, &mut l, [7].into_iter()).await;
        assert_eq!(
            handle(&mut s, &mut l, 7, &deposit(7, 2, day(4)), t0()).await,
            Outcome::Late
        );
        assert_eq!(
            handle(&mut s, &mut l, 7, &deposit(7, 3, day(5)), t0()).await,
            Outcome::Applied
        );
        assert_eq!(lines_added(&s), [(7, 3)]);
        assert_eq!(s.late, 1);
    }

    #[tokio::test]
    async fn an_unknown_event_type_stops_the_process() {
        let (mut s, mut l) = (state(&[]), Stub::default());
        let b = bytes(7, 1, 1, "interest_invented", day(1), json!({}));
        assert!(matches!(
            s.handle(&mut l, "7", &b, t0(), t0()).await,
            Err(GlError::UnknownEventType(_))
        ));
    }

    /// Addition 1: a posting event with a field missing is malformed, never a default.
    #[tokio::test]
    async fn a_posting_with_a_field_missing_marks_its_account_due_now() {
        let (mut s, mut l) = (state(&[]), Stub::default());
        opened_all(&mut s, &mut l, [7].into_iter()).await;
        let mut v: Value = serde_json::from_slice(&deposit(7, 2, day(4))).unwrap();
        v.as_object_mut().unwrap().remove("amount");
        let b = v.to_string().into_bytes();
        assert_eq!(
            handle(&mut s, &mut l, 7, &b, t0()).await,
            Outcome::Malformed
        );
        let d = s.held.get(7).unwrap().diverged.unwrap();
        assert!(d.due(t0()));
        assert_eq!(d.wanted, 2);
        assert!(lines_added(&s).is_empty());
        // the retry repairs it from the ledger, with the posting the event lacked
        l.answer(7, Ok(Some(snapshot(7, 1, 2))));
        assert_eq!(
            s.repair_due(&mut l, t0()).await,
            [(7, Outcome::Repaired { reads: 1 })]
        );
        assert_eq!(lines_added(&s), [(7, 2)]);
        assert_eq!(l.calls, [(7, crate::held::EARLIEST)]);
    }

    #[tokio::test]
    async fn a_malformed_message_for_an_account_not_held_is_retried() {
        let (mut s, mut l) = (state(&[]), Stub::default());
        assert_eq!(
            handle(&mut s, &mut l, 9, b"not json", t0()).await,
            Outcome::Malformed
        );
        assert_eq!(s.held.tracker.retry_due(t0()), [9]);
        l.answer(9, Ok(Some(snapshot(9, 1, 3))));
        l.answer(9, Ok(Some(snapshot(9, 1, 3))));
        assert_eq!(
            s.repair_due(&mut l, t0()).await,
            [(9, Outcome::Repaired { reads: 2 })]
        );
        assert_eq!(l.calls, [(9, NO_POSTINGS), (9, crate::held::EARLIEST)]);
        assert_eq!(s.held.get(9).unwrap().last, 3);
        assert_eq!(lines_added(&s), [(9, 3)]);
    }

    #[tokio::test]
    async fn a_gap_is_repaired_with_the_event_as_trigger() {
        let (mut s, mut l) = (state(&[(1, day(2))]), Stub::default());
        opened_all(&mut s, &mut l, [7].into_iter()).await;
        l.answer(7, Ok(Some(snapshot(7, 1, 4))));
        let out = handle(&mut s, &mut l, 7, &deposit(7, 5, day(4)), t0()).await;
        assert_eq!(out, Outcome::Repaired { reads: 1 });
        assert_eq!(l.calls, [(7, day(3))]);
        assert_eq!(s.held.get(7).unwrap().last, 5);
        assert_eq!(lines_added(&s), [(7, 4), (7, 5)]);
        assert!(s.writes().0.contains(&Write::DeleteLines {
            account: 7,
            from: day(3)
        }));
    }

    #[tokio::test]
    async fn a_refused_read_fails_the_repair_and_others_flow() {
        let (mut s, mut l) = (state(&[]), Stub::default());
        opened_all(&mut s, &mut l, [7, 8].into_iter()).await;
        l.answer(7, Err(LedgerError::Engine("another product".into())));
        let out = handle(&mut s, &mut l, 7, &deposit(7, 5, day(4)), t0()).await;
        assert_eq!(out, Outcome::Failed { reads: 1 });
        let d = s.held.get(7).unwrap().diverged.unwrap();
        assert_eq!((d.tried, d.wanted), (t0(), 5));
        assert_eq!(
            handle(&mut s, &mut l, 8, &deposit(8, 2, day(4)), t0()).await,
            Outcome::Applied
        );
    }

    #[tokio::test]
    async fn a_diverged_account_is_repaired_at_its_next_event_once_due() {
        let (mut s, mut l) = (state(&[]), Stub::default());
        opened_all(&mut s, &mut l, [7].into_iter()).await;
        l.answer(7, Err(LedgerError::Engine("x".into())));
        handle(&mut s, &mut l, 7, &deposit(7, 5, day(4)), t0()).await;
        let soon = t0() + secs(30);
        assert_eq!(
            handle(&mut s, &mut l, 7, &deposit(7, 6, day(4)), soon).await,
            Outcome::Diverged
        );
        assert_eq!(s.held.get(7).unwrap().diverged.unwrap().wanted, 6);
        assert_eq!(l.calls.len(), 1);
        l.answer(7, Ok(Some(snapshot(7, 1, 6))));
        let later = t0() + secs(61);
        let out = handle(&mut s, &mut l, 7, &deposit(7, 7, day(4)), later).await;
        assert_eq!(out, Outcome::Repaired { reads: 1 });
        assert_eq!(s.held.get(7).unwrap().last, 7);
        assert!(s.held.get(7).unwrap().diverged.is_none());
    }

    #[tokio::test]
    async fn the_budget_defers_repairs_to_a_later_turn_longest_waiting_first() {
        let (mut s, mut l) = (state(&[]), Stub::default());
        let ids = 1..=25;
        opened_all(&mut s, &mut l, ids.clone()).await;
        for id in ids.clone() {
            s.malformed(id, None);
        }
        // account 25 has waited longest
        let mut p = s.held.get(25).unwrap().clone();
        p.diverged = Some(Diverged {
            tried: Timestamp::MIN,
            wanted: 1,
        });
        s.upsert(p);
        for id in 1..=24 {
            let mut p = s.held.get(id).unwrap().clone();
            p.diverged = Some(Diverged {
                tried: t0() - secs(120 - id),
                wanted: 1,
            });
            s.upsert(p);
        }
        for id in ids.clone() {
            l.answer(id, Ok(Some(snapshot(id, 1, 1))));
        }
        let first = s.repair_due(&mut l, t0()).await;
        assert_eq!(first.len(), 20);
        assert_eq!(first[0].0, 25);
        assert_eq!(first[1].0, 1);
        assert_eq!(s.budget(), 0);
        // a gap after the budget is spent is deferred, without a read
        l.answer(30, Ok(Some(snapshot(30, 1, 1))));
        let calls = l.calls.len();
        let out = handle(&mut s, &mut l, 30, &deposit(30, 5, day(4)), t0()).await;
        assert_eq!(out, Outcome::Deferred);
        assert_eq!(l.calls.len(), calls);
        assert!(s.held.get(30).unwrap().diverged.unwrap().due(t0()));
        s.new_turn();
        let rest: Vec<i64> = s
            .repair_due(&mut l, t0())
            .await
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        assert_eq!(rest, [30, 20, 21, 22, 23, 24]);
    }

    #[tokio::test]
    async fn an_identity_change_reads_again_from_the_new_transits_first_unwritten_day() {
        let (mut s, mut l) = (state(&[(1, day(4))]), Stub::default());
        opened_all(&mut s, &mut l, [7].into_iter()).await;
        l.answer(7, Ok(Some(snapshot(7, 2, 3))));
        l.answer(7, Ok(Some(snapshot(7, 2, 3))));
        let b = bytes(
            7,
            2,
            4,
            "deposited",
            day(4),
            json!({ "value_date": "2027-01-04",
              "posting_type": "deposit", "amount": "1", "adjustment": false, "sequence": 4,
              "parent_sequence": null, "txn_id": null }),
        );
        let out = handle(&mut s, &mut l, 7, &b, t0()).await;
        assert_eq!(out, Outcome::Repaired { reads: 2 });
        assert_eq!(l.calls, [(7, day(5)), (7, crate::held::EARLIEST)]);
        assert_eq!(s.held.get(7).unwrap().transit_id, Some(2));
        assert_eq!(s.held.accounts(1).count(), 0);
        assert_eq!(s.held.accounts(2).count(), 1);
    }
}
