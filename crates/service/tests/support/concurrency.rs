//! What the concurrency tests observe: when each handler run starts and returns ([`Recorder`]),
//! a run held before the ledger ([`Pause`]), the per-group check ([`check_groups`]), the locks
//! a backend waits on, and the end state every test asserts ([`settled`], [`chain`]).
use intake::command::Command;
use intake::handler::{LedgerHandler, classify};
use ledger::LedgerError;
use ledger::commands::Outcome;
use ledger::store::Stamps;
use reliable_command::worker::{Failure, Handler};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tokio_postgres::{Client, Transaction};
use uuid::Uuid;

/// One handler run, as the [`Recorder`] saw it.
#[derive(Debug, Clone)]
pub struct Run {
    /// The command's FIFO group, from its body.
    pub group: String,
    /// The command's `txn_id`: the message, since each test sends a `txn_id` once.
    pub txn_id: Uuid,
    pub start: Instant,
    /// When the run returned, if it has.
    pub end: Option<Instant>,
    /// Whether it returned `Ok`, if it has.
    pub ok: Option<bool>,
}

/// A [`Handler`] that runs [`LedgerHandler`] and records each run.
pub struct Recorder {
    pub inner: LedgerHandler,
    runs: Mutex<Vec<Run>>,
}

impl Recorder {
    pub fn new(inner: LedgerHandler) -> Recorder {
        Recorder {
            inner,
            runs: Mutex::new(Vec::new()),
        }
    }

    /// Every run so far, in the order they started.
    pub fn runs(&self) -> Vec<Run> {
        self.runs.lock().unwrap().clone()
    }

    /// The runs of `txn_id`, in the order they started.
    pub fn runs_of(&self, txn_id: Uuid) -> Vec<Run> {
        self.runs()
            .into_iter()
            .filter(|r| r.txn_id == txn_id)
            .collect()
    }
}

/// The group and `txn_id` of a message body.
fn identify(body: &Value) -> (String, Uuid) {
    let cmd: Command = serde_json::from_value(body.clone()).expect("a command");
    (cmd.fifo_group(), cmd.txn_id())
}

/// Runs without a statement cache (`handle`), as before `PREPARED_STATEMENTS`.
impl service::workers::HandleOn for Recorder {}

impl Handler for Recorder {
    async fn handle(&self, c: &mut Client, body: &Value) -> Result<(), Failure> {
        let (group, txn_id) = identify(body);
        let i = {
            let mut runs = self.runs.lock().unwrap();
            runs.push(Run {
                group,
                txn_id,
                start: Instant::now(),
                end: None,
                ok: None,
            });
            runs.len() - 1
        };
        let result = self.inner.handle(c, body).await;
        let mut runs = self.runs.lock().unwrap();
        runs[i].end = Some(Instant::now());
        runs[i].ok = Some(result.is_ok());
        result
    }

    async fn cancelled(&self, tx: &Transaction<'_>, body: &Value) -> Result<(), String> {
        self.inner.cancelled(tx, body).await
    }
}

/// Fails when a handler of message m of group g started before a run of every earlier message
/// of g (in `sent` order, which is `msg_id` order for sends on one connection) had returned
/// `Ok`, or when a message sent has no run that returned `Ok`. A message is deleted only after
/// a run of it returned `Ok`, and the next of its group is handed out only after that delete,
/// so this is a necessary condition of one-at-a-time per group (G2) that needs no observation
/// of the delete. Two runs of the same message are allowed (an expired lease).
pub fn check_groups(rec: &Recorder, sent: &[Uuid]) -> Result<(), String> {
    let runs = rec.runs();
    let mut first_ok: HashMap<Uuid, Instant> = HashMap::new();
    let mut group_of: HashMap<Uuid, String> = HashMap::new();
    for r in &runs {
        group_of.insert(r.txn_id, r.group.clone());
        if r.ok == Some(true) {
            let end = r.end.expect("a returned run has an end");
            let e = first_ok.entry(r.txn_id).or_insert(end);
            *e = (*e).min(end);
        }
    }
    let mut earlier: HashMap<&str, Vec<Uuid>> = HashMap::new();
    let mut before: HashMap<Uuid, Vec<Uuid>> = HashMap::new();
    for t in sent {
        let g = group_of
            .get(t)
            .ok_or_else(|| format!("{t} never ran"))?
            .as_str();
        if !first_ok.contains_key(t) {
            return Err(format!("{t} has no run that returned Ok"));
        }
        let list = earlier.entry(g).or_default();
        before.insert(*t, list.clone());
        list.push(*t);
    }
    for r in &runs {
        let Some(prior) = before.get(&r.txn_id) else {
            continue;
        };
        for p in prior {
            if first_ok[p] > r.start {
                return Err(format!(
                    "group {}: {} started before a run of the earlier {p} returned Ok",
                    r.group, r.txn_id
                ));
            }
        }
    }
    Ok(())
}

/// A [`Handler`] that runs [`LedgerHandler`], except that its first call for `txn_id` waits
/// for [`Pause::release`] before calling the ledger (so it holds no lock meanwhile), and
/// records what the ledger answered that call.
pub struct Pause {
    pub inner: LedgerHandler,
    pub txn_id: Uuid,
    taken: AtomicBool,
    paused: AtomicBool,
    release: Notify,
    answer: Mutex<Option<Result<Option<Outcome>, String>>>,
}

impl Pause {
    pub fn new(inner: LedgerHandler, txn_id: Uuid) -> Pause {
        Pause {
            inner,
            txn_id,
            taken: AtomicBool::new(false),
            paused: AtomicBool::new(false),
            release: Notify::new(),
            answer: Mutex::new(None),
        }
    }

    /// Whether the paused call is waiting.
    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::SeqCst)
    }

    /// Let the paused call go on (or the next one not pause, if none waits yet).
    pub fn release(&self) {
        self.release.notify_one();
    }

    /// What the ledger answered the paused call, once it has.
    pub fn answer(&self) -> Option<Result<Option<Outcome>, String>> {
        self.answer.lock().unwrap().clone()
    }
}

/// Runs without a statement cache (`handle`), as before `PREPARED_STATEMENTS`.
impl service::workers::HandleOn for Pause {}

impl Handler for Pause {
    async fn handle(&self, c: &mut Client, body: &Value) -> Result<(), Failure> {
        let cmd: Command = serde_json::from_value(body.clone())
            .map_err(|e| Failure::Permanent(format!("malformed command: {e}")))?;
        let held = cmd.txn_id() == self.txn_id && !self.taken.swap(true, Ordering::SeqCst);
        if held {
            self.paused.store(true, Ordering::SeqCst);
            self.release.notified().await;
            self.paused.store(false, Ordering::SeqCst);
        }
        let result: Result<Option<Outcome>, LedgerError> =
            self.inner.execute(c, &cmd, Stamps::NONE).await;
        if held {
            *self.answer.lock().unwrap() = Some(match &result {
                Ok(o) => Ok(o.clone()),
                Err(e) => Err(e.to_string()),
            });
        }
        classify(&result)
    }

    async fn cancelled(&self, tx: &Transaction<'_>, body: &Value) -> Result<(), String> {
        self.inner.cancelled(tx, body).await
    }
}

/// Poll `f` every 50 ms until it returns `Some`, or fail naming `what` after `within`.
pub async fn within<T, F, Fut>(within: Duration, what: &str, mut f: F) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let deadline = Instant::now() + within;
    loop {
        if let Some(v) = f().await {
            return v;
        }
        assert!(Instant::now() < deadline, "{what}: not within {within:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The backend's pid of `c`.
pub async fn backend_pid(c: &Client) -> i32 {
    c.query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0)
}

/// The key `store::lock_command` locks for `txn_id`.
const COMMAND_KEY: &str = "hashtextextended($1::text, 0)";

/// Take `txn_id`'s command lock (the key of `ledger::store::lock_command`) for the session.
pub async fn lock_command(c: &Client, txn_id: Uuid) {
    c.execute(
        &format!("SELECT pg_advisory_lock({COMMAND_KEY})"),
        &[&txn_id.to_string()],
    )
    .await
    .unwrap();
}

/// Release what [`lock_command`] took.
pub async fn unlock_command(c: &Client, txn_id: Uuid) {
    let released: bool = c
        .query_one(
            &format!("SELECT pg_advisory_unlock({COMMAND_KEY})"),
            &[&txn_id.to_string()],
        )
        .await
        .unwrap()
        .get(0);
    assert!(released, "the test held {txn_id}'s command lock");
}

/// The pid of the backend whose name matches `application` (a `LIKE` pattern) that waits on an advisory lock `holder` holds
/// (`pg_locks`: `locktype = 'advisory'`, not granted), within 30 s.
pub async fn waits_on_advisory(c: &Client, application: &str, holder: i32) -> i32 {
    within(
        Duration::from_secs(30),
        &format!("a {application} backend waiting on the advisory lock of {holder}"),
        || async move {
            c.query_opt(
                "SELECT l.pid FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
                 WHERE l.locktype = 'advisory' AND NOT l.granted
                   AND a.application_name LIKE $1 AND $2 = ANY(pg_blocking_pids(l.pid))
                 LIMIT 1",
                &[&application, &holder],
            )
            .await
            .unwrap()
            .map(|r| r.get(0))
        },
    )
    .await
}

/// Whether backend `pid` is blocked by backend `holder` (a row lock shows as a wait on the
/// holder's transaction id, not on the relation, so this asks `pg_blocking_pids`).
pub async fn is_blocked_by(c: &Client, pid: i32, holder: i32) -> bool {
    c.query_one("SELECT $2 = ANY(pg_blocking_pids($1))", &[&pid, &holder])
        .await
        .unwrap()
        .get(0)
}

/// Wait up to 30 s until backend `pid` is blocked by backend `holder`.
pub async fn blocked_by(c: &Client, pid: i32, holder: i32) {
    within(
        Duration::from_secs(30),
        &format!("backend {pid} blocked by {holder}"),
        || async move { is_blocked_by(c, pid, holder).await.then_some(()) },
    )
    .await
}

/// Whether backend `pid` is inside a transaction.
pub async fn in_transaction(c: &Client, pid: i32) -> bool {
    c.query_opt(
        "SELECT xact_start IS NOT NULL FROM pg_stat_activity WHERE pid = $1",
        &[&pid],
    )
    .await
    .unwrap()
    .is_some_and(|r| r.get(0))
}

/// Open TSQ entries.
pub async fn tsq_open(c: &Client) -> i64 {
    c.query_one(
        "SELECT count(*) FROM reliable.tsq WHERE resolution IS NULL",
        &[],
    )
    .await
    .unwrap()
    .get(0)
}

/// How many `command_outcome` rows `txn_id` has.
pub async fn outcomes(c: &Client, txn_id: Uuid) -> i64 {
    c.query_one(
        "SELECT count(*) FROM command_outcome WHERE txn_id = $1",
        &[&txn_id],
    )
    .await
    .unwrap()
    .get(0)
}

/// How many `ledger_entry` rows `txn_id` has.
pub async fn entries(c: &Client, txn_id: Uuid) -> i64 {
    c.query_one(
        "SELECT count(*) FROM ledger_entry WHERE txn_id = $1",
        &[&txn_id],
    )
    .await
    .unwrap()
    .get(0)
}

/// The `txn_id`s of account `id`'s ledger entries, by `sequence`.
pub async fn entry_order(c: &Client, id: i64) -> Vec<Uuid> {
    c.query(
        "SELECT txn_id FROM ledger_entry WHERE account_id = $1 AND txn_id IS NOT NULL
         ORDER BY sequence",
        &[&id],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| r.get(0))
    .collect()
}

/// Wait up to `wait` for every message to leave the queue. A message parked meanwhile fails
/// the test at once, with its reason.
pub async fn drained(c: &Client, wait: Duration) {
    within(wait, "an empty queue", || async move {
        let parked: Vec<String> = c
            .query(
                "SELECT reason FROM reliable.tsq WHERE resolution IS NULL",
                &[],
            )
            .await
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect();
        assert!(parked.is_empty(), "parked: {parked:?}");
        (super::queued(c).await == 0).then_some(())
    })
    .await
}

/// The end state every test asserts: each of `txn_ids` has exactly one `command_outcome`, each
/// of `deposits` exactly one ledger entry, no TSQ entry is open, and the queue is empty.
pub async fn settled(c: &Client, txn_ids: &[Uuid], deposits: &[Uuid]) {
    for t in txn_ids {
        assert_eq!(outcomes(c, *t).await, 1, "outcomes of {t}");
    }
    for t in deposits {
        assert_eq!(entries(c, *t).await, 1, "ledger entries of {t}");
    }
    assert_eq!(tsq_open(c).await, 0, "open TSQ entries");
    assert_eq!(super::queued(c).await, 0, "queued messages");
}

/// Account `id`'s version and last hash.
pub async fn head(c: &Client, id: i64) -> (i64, Option<String>) {
    let r = c
        .query_one(
            "SELECT version, last_hash FROM account WHERE id = $1",
            &[&id],
        )
        .await
        .unwrap();
    (r.get(0), r.get(1))
}

/// Account `id`'s events after `version`, as published (the payload text), in version order.
/// Fails unless they continue the chain from `(version, last_hash)`: versions one apart, each
/// `prev_hash` the hash of the previous event's bytes, and the account's `version` and
/// `last_hash` those of the last.
pub async fn chain(c: &Client, id: i64, from: (i64, Option<String>)) -> Vec<Value> {
    let rows = c
        .query(
            "SELECT payload FROM test.outbox WHERE account_id = $1
               AND (payload::jsonb->>'version')::bigint > $2
             ORDER BY (payload::jsonb->>'version')::bigint",
            &[&id, &from.0],
        )
        .await
        .unwrap();
    let (mut version, mut hash) = from;
    let mut events = Vec::new();
    for r in rows {
        let bytes: String = r.get(0);
        let e: Value = serde_json::from_str(&bytes).unwrap();
        assert_eq!(e["version"], version + 1, "account {id}: {e}");
        assert_eq!(e["prev_hash"], serde_json::json!(hash), "account {id}: {e}");
        version += 1;
        hash = Some(ledger::events::hash(bytes.as_bytes()));
        events.push(e);
    }
    assert_eq!(head(c, id).await, (version, hash), "account {id}'s head");
    events
}
