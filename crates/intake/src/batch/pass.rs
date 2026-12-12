//! One pass of a batch worker (spec, "The batch worker", steps 1–6): read a partition's
//! message, take the partition's lease, park the partition if too many passes in a row ended
//! abnormally, decide its pending lines in groups, and finish it. A pass always ends cleanly
//! here (`ROLLBACK`, then `pg_advisory_unlock_all()`) unless it panics; the worker loop
//! (`super::worker`) handles the rest: panics, counting failed passes, the back-off,
//! reconnecting.
use crate::batch::pace::Pacer;
use crate::batch::{Class, FailReason, LineResult, class, metrics as m, park};
use crate::db;
use crate::handler::LedgerHandler;
use jiff::Timestamp;
use ledger::clock;
use ledger::commands::{self, Posting};
use ledger::prepared::Prepared;
use ledger::store::Stamps;
use ledger::{LedgerError, faults};
use reliable_command::queue::{Message, Queue, ReadStatement};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio_postgres::{Client, Transaction};
use uuid::Uuid;

/// The lease: a session lock per partition.
pub const LEASE_SQL: &str = "SELECT pg_try_advisory_lock(hashtext('batch_partition'), $1::int4)";

const FETCH_SQL: &str = "SELECT line, account_id, txn_id, body FROM batch_line
     WHERE batch_id = $1 AND partition = $2 AND status IS NULL AND line > $3
     ORDER BY line LIMIT $4";
const WRITE_SQL: &str = "UPDATE batch_line SET status = $3, result = $4
     WHERE batch_id = $1 AND line = $2 AND status IS NULL";
const FAIL_ACCOUNT_SQL: &str =
    "INSERT INTO batch_failed_accounts (batch_id, account_id, line, reason)
     VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING";
/// A pass that decides a line: the partition's run of failed passes is over.
const RESET_SQL: &str = "UPDATE batch_partition SET failed_passes = 0
     WHERE batch_id = $1 AND partition = $2 AND failed_passes <> 0";

/// A pass's settings (`BATCH_GROUP`, `BATCH_LOCK_RETRIES`, `BATCH_MAX_FAILED_PASSES`, the
/// read's visibility timeout, the hide, the lock timeouts).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PassSettings {
    pub group: usize,
    pub lock_retries: u32,
    pub max_failed_passes: i32,
    pub visibility_secs: i32,
    pub hide_secs: i32,
    pub lock_timeout: Duration,
    pub lone_lock_timeout: Duration,
}

impl Default for PassSettings {
    fn default() -> Self {
        PassSettings {
            group: 10,
            lock_retries: 5,
            max_failed_passes: 5,
            visibility_secs: 60,
            hide_secs: 30,
            lock_timeout: Duration::from_millis(20),
            lone_lock_timeout: Duration::from_secs(2),
        }
    }
}

/// What every pass shares: the product and the clock (the process's one `LedgerHandler`,
/// shared with the API) and the settings.
pub struct Decider {
    pub handler: Arc<LedgerHandler>,
    pub settings: PassSettings,
}

/// A worker's connection, with its statement cache and its prepared read.
pub struct Conn {
    pub client: Client,
    pub prepared: Prepared,
    read: ReadStatement,
}

impl Conn {
    pub async fn new(
        client: Client,
        prepared_statements: bool,
    ) -> Result<Conn, tokio_postgres::Error> {
        let read = db::batch_queue().prepare_read(&client).await?;
        Ok(Conn {
            client,
            prepared: Prepared::new(prepared_statements),
            read,
        })
    }
}

/// The partition whose lease the pass took: set once, when the lease is taken, so the worker
/// knows which partition to count a failed pass against, even after a panic.
#[derive(Debug, Default)]
pub struct Leased(Mutex<Option<Job>>);

impl Leased {
    fn set(&self, job: Job) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = Some(job);
    }
    pub fn get(&self) -> Option<Job> {
        *self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Counts a worker keeps besides the metrics (for its tests and its logs).
#[derive(Debug, Default)]
pub struct Stats {
    pub decided: AtomicU64,
    pub lock_retries: AtomicU64,
    pub global_restarts: AtomicU64,
    pub panic_restarts: AtomicU64,
}

/// How a pass ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PassEnd {
    /// No message.
    Empty,
    /// Step 1's read failed because the connection is gone (`is_closed()`): reconnect and
    /// read again, no back-off. A read that fails on a live connection (an outage: `53*`,
    /// `57P*`, a timeout) is `Global`, backed off and counted.
    ReadFailed(String),
    /// Another session holds the partition: its message is hidden for 30 s.
    Hidden,
    /// Step 3: the partition reached `max_failed_passes` and is parked in the TSQ.
    Parked,
    /// The partition is done (or was already).
    Done { decided: u64 },
    /// A global error: an abnormal end; count a failed pass, back off.
    Global { decided: u64, error: String },
    /// A result write found its line decided: a defect; an abnormal end, as `Global`.
    Guard { decided: u64, line: i64 },
}

pub struct Ended {
    pub end: PassEnd,
    /// The pass's `ROLLBACK` and `pg_advisory_unlock_all()` both succeeded.
    pub connection_ok: bool,
}

/// A partition's message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Job {
    pub batch_id: Uuid,
    pub partition: i16,
}

enum Stop {
    Global(String),
    Guard(i64),
}

impl From<tokio_postgres::Error> for Stop {
    fn from(e: tokio_postgres::Error) -> Self {
        Stop::Global(e.to_string())
    }
}

impl From<LedgerError> for Stop {
    fn from(e: LedgerError) -> Self {
        Stop::Global(e.to_string())
    }
}

#[derive(Debug, Clone)]
struct Pending {
    line: i64,
    account_id: i64,
    body: Value,
}

struct Aside {
    pending: Pending,
    tries: u32,
}

/// What a pass remembers between groups.
struct PassState {
    failed: HashSet<i64>,
    /// Accounts whose line lost its lock: that line is retried, the account's later lines wait.
    aside: BTreeMap<i64, Aside>,
    /// Lines up to here were fetched; set-aside accounts' later lines sit behind it.
    cursor: i64,
    decided: u64,
    /// `failed_passes` was reset in a committed group of this pass.
    reset: bool,
}

/// One pass with no rate cap: [`run_paced`] with [`Pacer::off`].
pub async fn run_once(conn: &mut Conn, d: &Decider, leased: &Leased, stats: &Stats) -> Ended {
    run_paced(conn, d, leased, stats, &Pacer::off()).await
}

/// One pass on `conn`, from the read (step 1) to its clean end, sleeping after each committed
/// group as `pacer` says (the rate cap).
pub async fn run_paced(
    conn: &mut Conn,
    d: &Decider,
    leased: &Leased,
    stats: &Stats,
    pacer: &Pacer,
) -> Ended {
    let q = db::batch_queue();
    let msg = match q
        .read_prepared(&conn.client, &conn.read, d.settings.visibility_secs)
        .await
    {
        Ok(None) => {
            return Ended {
                end: PassEnd::Empty,
                connection_ok: true,
            };
        }
        Ok(Some(msg)) => msg,
        Err(e) if e.is_closed() => {
            return Ended {
                end: PassEnd::ReadFailed(e.to_string()),
                connection_ok: false,
            };
        }
        Err(e) => {
            // the read is one statement outside a transaction and took no lock: nothing to end
            tracing::warn!("batch pass: the read: {e}");
            return Ended {
                end: PassEnd::Global {
                    decided: 0,
                    error: format!("the read: {e}"),
                },
                connection_ok: true,
            };
        }
    };
    let mut st = PassState {
        failed: HashSet::new(),
        aside: BTreeMap::new(),
        cursor: 0,
        decided: 0,
        reset: false,
    };
    let end = match work(conn, d, leased, stats, pacer, &q, &msg, &mut st).await {
        Ok(end) => end,
        Err(Stop::Global(error)) => {
            tracing::warn!("batch pass, message {}: {error}", msg.msg_id);
            PassEnd::Global {
                decided: st.decided,
                error,
            }
        }
        Err(Stop::Guard(line)) => {
            tracing::error!(
                "batch pass, message {}: line {line} was already decided under the lease; \
                 the group is rolled back",
                msg.msg_id
            );
            PassEnd::Guard {
                decided: st.decided,
                line,
            }
        }
    };
    let connection_ok = conn.client.batch_execute("ROLLBACK").await.is_ok()
        && conn
            .client
            .batch_execute("SELECT pg_advisory_unlock_all()")
            .await
            .is_ok();
    Ended { end, connection_ok }
}

#[allow(clippy::too_many_arguments)]
async fn work(
    conn: &mut Conn,
    d: &Decider,
    leased: &Leased,
    stats: &Stats,
    pacer: &Pacer,
    q: &Queue,
    msg: &Message,
    st: &mut PassState,
) -> Result<PassEnd, Stop> {
    let job: Job = match serde_json::from_value(msg.body.clone()) {
        Ok(j) => j,
        Err(e) => {
            tracing::error!("batch message {} is malformed ({e}): deleted", msg.msg_id);
            q.delete(&conn.client, msg).await?;
            return Ok(PassEnd::Done { decided: 0 });
        }
    };
    // step 2: the lease
    let got: bool = conn
        .client
        .query_one(LEASE_SQL, &[&i32::from(job.partition)])
        .await?
        .get(0);
    if !got {
        q.hide(&conn.client, msg, d.settings.hide_secs).await?;
        return Ok(PassEnd::Hidden);
    }
    leased.set(job);
    // step 3: parked? Too many passes in a row ended abnormally: the whole partition waits in
    // the TSQ for an operator, and no line is failed
    let row = conn
        .client
        .query_one(
            "SELECT state, failed_passes FROM batch_partition WHERE batch_id = $1 AND partition = $2",
            &[&job.batch_id, &job.partition],
        )
        .await?;
    let (state, failed): (String, i32) = (row.get(0), row.get(1));
    if state == "parked" || (state == "open" && failed >= d.settings.max_failed_passes) {
        park::park(&mut conn.client, q, msg, &job, failed).await?;
        return Ok(PassEnd::Parked);
    }
    let micros: i64 = conn
        .client
        .query_one(
            "SELECT (extract(epoch FROM uploaded_at) * 1000000)::bigint FROM batches WHERE batch_id = $1",
            &[&job.batch_id],
        )
        .await?
        .get(0);
    let uploaded_at =
        Timestamp::from_microsecond(micros).map_err(|e| Stop::Global(e.to_string()))?;
    for r in conn
        .client
        .query(
            "SELECT account_id FROM batch_failed_accounts WHERE batch_id = $1",
            &[&job.batch_id],
        )
        .await?
    {
        st.failed.insert(r.get(0));
    }
    // steps 4 and 5; after each committed group, the rate cap's sleep, outside any transaction
    loop {
        let started = Instant::now();
        let Some((group, lone)) = next_group(&conn.client, d, &job, st).await? else {
            break;
        };
        let before = st.decided;
        run_group(conn, d, stats, &job, uploaded_at, st, group, lone).await?;
        pacer.pace(started, st.decided - before).await;
    }
    // step 6
    faults::hit(job.batch_id, "finish.begin").await;
    finish(&mut conn.client, d, q, msg, &job).await?;
    Ok(PassEnd::Done {
        decided: st.decided,
    })
}

/// The next group, and whether it is a lone last try; `None` when nothing is pending.
async fn next_group(
    c: &Client,
    d: &Decider,
    job: &Job,
    st: &mut PassState,
) -> Result<Option<(Vec<Pending>, bool)>, Stop> {
    let size = d.settings.group;
    if let Some(account) = st
        .aside
        .iter()
        .find(|(_, a)| a.tries >= d.settings.lock_retries)
        .map(|(k, _)| *k)
    {
        let a = st.aside.get(&account).expect("found");
        return Ok(Some((vec![a.pending.clone()], true)));
    }
    let mut group: Vec<Pending> = st
        .aside
        .values()
        .map(|a| a.pending.clone())
        .take(size)
        .collect();
    loop {
        if group.len() >= size {
            break;
        }
        let want = (size - group.len()) as i64;
        let rows = c
            .query(
                FETCH_SQL,
                &[&job.batch_id, &job.partition, &st.cursor, &want],
            )
            .await?;
        if rows.is_empty() {
            if group.is_empty() && st.aside.is_empty() && st.cursor > 0 {
                st.cursor = 0;
                continue;
            }
            break;
        }
        for r in rows {
            let p = Pending {
                line: r.get(0),
                account_id: r.get(1),
                body: r.get(3),
            };
            st.cursor = p.line;
            if !st.aside.contains_key(&p.account_id) {
                group.push(p);
            }
        }
    }
    faults::hit(job.batch_id, "group.after_read").await;
    Ok((!group.is_empty()).then_some((group, false)))
}

async fn write(tx: &Transaction<'_>, job: &Job, line: i64, r: &LineResult) -> Result<(), Stop> {
    let n = tx
        .execute(
            WRITE_SQL,
            &[&job.batch_id, &line, &r.status(), &r.result_json()],
        )
        .await?;
    if n == 1 {
        Ok(())
    } else {
        Err(Stop::Guard(line))
    }
}

async fn fail_account(
    tx: &Transaction<'_>,
    job: &Job,
    p: &Pending,
    reason: FailReason,
    st: &mut PassState,
) -> Result<(), Stop> {
    tx.execute(
        FAIL_ACCOUNT_SQL,
        &[&job.batch_id, &p.account_id, &p.line, &reason.as_str()],
    )
    .await?;
    st.failed.insert(p.account_id);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_group(
    conn: &mut Conn,
    d: &Decider,
    stats: &Stats,
    job: &Job,
    uploaded_at: Timestamp,
    st: &mut PassState,
    group: Vec<Pending>,
    lone: bool,
) -> Result<(), Stop> {
    let t0 = Instant::now();
    let timeout = if lone {
        d.settings.lone_lock_timeout
    } else {
        d.settings.lock_timeout
    };
    let tx = conn.client.transaction().await?;
    tx.batch_execute(&format!(
        "SET LOCAL lock_timeout = '{}ms'",
        timeout.as_millis()
    ))
    .await?;
    let mut blocked: HashSet<i64> = HashSet::new();
    let mut written: Vec<LineResult> = Vec::new();
    let mut resolved = false;
    for p in &group {
        if st.failed.contains(&p.account_id) {
            let r = LineResult::Failed(FailReason::EarlierLineFailed);
            write(&tx, job, p.line, &r).await?;
            resolved |= st.aside.remove(&p.account_id).is_some();
            written.push(r);
            continue;
        }
        if blocked.contains(&p.account_id) {
            continue;
        }
        let posting: Posting = serde_json::from_value(p.body.clone())
            .map_err(|e| Stop::Global(format!("line {}: its stored body: {e}", p.line)))?;
        let stamps = Stamps {
            accepted_at: Some(uploaded_at),
            handled_at: Some(Timestamp::now()),
        };
        tx.batch_execute("SAVEPOINT s").await?;
        let decided = commands::post_in(
            &tx,
            &conn.prepared,
            &d.handler.rt,
            d.handler.clock,
            &posting,
            Some(uploaded_at),
            stamps,
        )
        .await;
        let result = match decided {
            Ok(o) => LineResult::from_outcome(o),
            Err(LedgerError::Conflict(_)) => LineResult::TxnIdConflict,
            Err(LedgerError::NotFound(_)) => LineResult::NotFound,
            Err(e) => match class(&e) {
                Class::Global => return Err(Stop::Global(e.to_string())),
                Class::Lock => {
                    tx.batch_execute("ROLLBACK TO s; RELEASE s").await?;
                    stats.lock_retries.fetch_add(1, Ordering::SeqCst);
                    metrics::counter!(m::LOCK_RETRIES).increment(1);
                    if lone {
                        let r = LineResult::Failed(FailReason::LockContention);
                        write(&tx, job, p.line, &r).await?;
                        fail_account(&tx, job, p, FailReason::LockContention, st).await?;
                        st.aside.remove(&p.account_id);
                        resolved = true;
                        written.push(r);
                    } else {
                        st.aside
                            .entry(p.account_id)
                            .or_insert(Aside {
                                pending: p.clone(),
                                tries: 0,
                            })
                            .tries += 1;
                        blocked.insert(p.account_id);
                    }
                    continue;
                }
                Class::Line(reason) => {
                    tx.batch_execute("ROLLBACK TO s; RELEASE s").await?;
                    let r = LineResult::Failed(reason);
                    write(&tx, job, p.line, &r).await?;
                    fail_account(&tx, job, p, reason, st).await?;
                    resolved |= st.aside.remove(&p.account_id).is_some();
                    written.push(r);
                    continue;
                }
            },
        };
        // the result in the savepoint, with its posting
        write(&tx, job, p.line, &result).await?;
        tx.batch_execute("RELEASE s").await?;
        if result == LineResult::Failed(FailReason::AccountUnderRepair) {
            fail_account(&tx, job, p, FailReason::AccountUnderRepair, st).await?;
        }
        resolved |= st.aside.remove(&p.account_id).is_some();
        written.push(result);
        faults::hit(job.batch_id, "group.after_line").await;
    }
    if !st.reset && !written.is_empty() {
        tx.execute(RESET_SQL, &[&job.batch_id, &job.partition])
            .await?;
    }
    faults::hit(job.batch_id, "group.before_commit").await;
    tx.commit().await?;
    st.reset |= !written.is_empty();
    if resolved {
        st.cursor = 0;
    }
    let n = written.len() as u64;
    st.decided += n;
    stats.decided.fetch_add(n, Ordering::SeqCst);
    metrics::histogram!(m::GROUP_COMMANDS).record(n as f64);
    metrics::histogram!(m::GROUP_SECONDS).record(t0.elapsed().as_secs_f64());
    for r in &written {
        let reason = match r {
            LineResult::Failed(f) => Some(f.as_str()),
            _ => None,
        };
        m::line(r.status(), reason);
    }
    Ok(())
}

async fn finish(
    c: &mut Client,
    d: &Decider,
    q: &Queue,
    msg: &Message,
    job: &Job,
) -> Result<(), Stop> {
    let tx = c.transaction().await?;
    let changed = tx
        .execute(
            "UPDATE batch_partition SET state = 'done'
              WHERE batch_id = $1 AND partition = $2 AND state = 'open'",
            &[&job.batch_id, &job.partition],
        )
        .await?;
    if changed == 1 {
        let row = tx
            .query_one(
                "UPDATE batches SET open_partitions = open_partitions - 1 WHERE batch_id = $1
                 RETURNING open_partitions, (extract(epoch FROM uploaded_at) * 1000000)::bigint",
                &[&job.batch_id],
            )
            .await?;
        let (open, uploaded): (i32, i64) = (row.get(0), row.get(1));
        let now = clock::now(&tx, &Prepared::off(), d.handler.clock).await?;
        if open == 0 {
            // one batch at a time: the commit lock orders this release with every load
            tx.execute(
                "SELECT pg_advisory_xact_lock(hashtext('batch_commit'))",
                &[],
            )
            .await?;
            tx.execute(
                "UPDATE batches SET state = 'finished', finished_at = $2::text::timestamptz
                  WHERE batch_id = $1",
                &[&job.batch_id, &now.to_string()],
            )
            .await?;
            if let Some(next) = crate::batch::load::release_next(&tx).await? {
                tracing::info!("batch {} finished: batch {next} released", job.batch_id);
            }
        }
        let secs = (now.as_microsecond() - uploaded) as f64 / 1e6;
        metrics::histogram!(m::PARTITION_SECONDS).record(secs.max(0.0));
    }
    if !q.delete(&tx, msg).await? {
        tracing::info!(
            "batch message {} was read again meanwhile: left for its reader",
            msg.msg_id
        );
    }
    tx.commit().await?;
    Ok(())
}
