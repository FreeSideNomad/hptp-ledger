//! Mechanism A (sync-posting spec, "A. Decide in the request"): the api runs each command's
//! ledger transaction itself, inside the request, and answers what it decided.
//!
//! - [`Pool`]: `S` exclusive connections, each with its own statement cache. A request takes one
//!   ([`Pool::get`], waiting within the request's deadline) as a [`Lease`].
//! - [`Lease`]: gives the connection back once its transaction has ended. A request dropped
//!   mid-transaction (the deadline, a client gone, shutdown) leaves the lease unclean: its drop
//!   rolls the transaction back in the background, and only then frees the slot and the
//!   account's admission. A connection that fails is closed and replaced in the background.
//! - [`Admissions`]: one request per account at a time in this process, waiting in memory, so a
//!   burst for one account does not tie up the pool.
//! - [`DirectPath`]: admission, then a lease, then [`LedgerHandler::decide`], then
//!   [`crate::answer::answer`].
use crate::answer::{Answer, answer};
use crate::command::Command;
use crate::handler::LedgerHandler;
use crate::http::CommandPath;
use jiff::Timestamp;
use ledger::prepared::Prepared;
use ledger::store::Stamps;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};
use tokio::sync::{OwnedMutexGuard, Semaphore};
use tokio_postgres::Client;

/// How often every free slot's connection is checked: a connection the server ended while idle
/// is replaced without waiting for a request to find it.
pub const CHECK_EVERY: Duration = Duration::from_millis(250);

/// A connection being opened, for [`Connect`].
pub type Connecting = Pin<Box<dyn Future<Output = Result<Client, String>> + Send>>;
/// Opens the pool's connection `i` (1 for the first), with the transaction settings; the
/// service names it `api-<host>-<i>`.
pub type Connect = Arc<dyn Fn(usize) -> Connecting + Send + Sync>;

/// One slot's connection and its statement cache.
struct Conn {
    client: Client,
    prepared: Prepared,
}

struct Inner {
    size: usize,
    /// The free slots, each with its connection. A slot leased or being replaced is not here.
    free: Mutex<Vec<(usize, Conn)>>,
    /// One permit per free slot (never more permits than `free` has entries).
    permits: Semaphore,
    /// Slots that hold a connection, free or leased (not those being replaced).
    open: AtomicUsize,
    connect: Connect,
    prepared_statements: bool,
    restart_after: Duration,
}

/// `S` exclusive connections for ledger transactions.
#[derive(Clone)]
pub struct Pool {
    inner: Arc<Inner>,
}

impl Pool {
    /// Open `size` connections (`connect(1)` .. `connect(size)`), each with a statement cache
    /// that is on when `prepared_statements` is, and start checking them every
    /// [`CHECK_EVERY`]. A connection that closes is reopened in the background, at once and
    /// then every `restart_after` until it opens.
    pub async fn open(
        size: usize,
        prepared_statements: bool,
        restart_after: Duration,
        connect: Connect,
    ) -> Result<Pool, String> {
        assert!(size > 0, "the pool needs a connection");
        let mut free = Vec::with_capacity(size);
        for slot in 0..size {
            let client = connect(slot + 1).await?;
            free.push((
                slot,
                Conn {
                    client,
                    prepared: Prepared::new(prepared_statements),
                },
            ));
        }
        // the first slot is handed out first
        free.reverse();
        let inner = Arc::new(Inner {
            size,
            free: Mutex::new(free),
            permits: Semaphore::new(size),
            open: AtomicUsize::new(size),
            connect,
            prepared_statements,
            restart_after,
        });
        let weak = Arc::downgrade(&inner);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(CHECK_EVERY).await;
                match weak.upgrade() {
                    Some(inner) => check(&inner),
                    None => return,
                }
            }
        });
        Ok(Pool { inner })
    }

    /// Its slots: `API_DB_CONNECTIONS`.
    pub fn size(&self) -> usize {
        self.inner.size
    }

    /// Free slots now: neither leased nor being replaced.
    pub fn free(&self) -> usize {
        self.inner.permits.available_permits()
    }

    /// Slots that hold a connection now, free or leased: not those being replaced.
    pub fn open_connections(&self) -> usize {
        self.inner.open.load(Ordering::SeqCst)
    }

    /// A free slot's connection, waiting for one (the caller bounds the wait). `admission`, the
    /// account's, is held by the lease and released with it. A connection found closed is sent
    /// for replacement, and the next free one taken.
    pub async fn get(&self, admission: Option<Admitted>) -> Lease {
        loop {
            self.inner
                .permits
                .acquire()
                .await
                .expect("the pool's semaphore is never closed")
                .forget();
            let (slot, conn) = lock(&self.inner.free)
                .pop()
                .expect("a permit stands for a free slot");
            if conn.client.is_closed() {
                drop(conn);
                lost(&self.inner, slot);
                continue;
            }
            return Lease {
                pool: self.inner.clone(),
                conn: Some((slot, conn)),
                admission,
                ended: false,
            };
        }
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Send every closed free connection for replacement. A closed one that every permit is
/// already promised to stays: the request that takes it finds it closed ([`Pool::get`]).
fn check(inner: &Arc<Inner>) {
    let mut closed = Vec::new();
    {
        let mut free = lock(&inner.free);
        let mut i = 0;
        while i < free.len() {
            if !free[i].1.client.is_closed() {
                i += 1;
                continue;
            }
            match inner.permits.try_acquire() {
                Ok(p) => {
                    p.forget();
                    closed.push(free.swap_remove(i));
                }
                Err(_) => break,
            }
        }
    }
    for (slot, conn) in closed {
        drop(conn);
        lost(inner, slot);
    }
}

/// Free `slot` with `conn`, or replace it if `conn` is closed.
fn put_back(inner: &Arc<Inner>, slot: usize, conn: Conn) {
    if conn.client.is_closed() {
        drop(conn);
        lost(inner, slot);
        return;
    }
    lock(&inner.free).push((slot, conn));
    inner.permits.add_permits(1);
}

/// `slot`'s connection is gone: reopen it in the background. The slot is not free meanwhile.
fn lost(inner: &Arc<Inner>, slot: usize) {
    inner.open.fetch_sub(1, Ordering::SeqCst);
    tracing::warn!(
        slot = slot + 1,
        "the api's pool connection closed; replacing it"
    );
    let weak = Arc::downgrade(inner);
    let (connect, restart_after) = (inner.connect.clone(), inner.restart_after);
    match tokio::runtime::Handle::try_current() {
        Ok(h) => {
            h.spawn(replace(weak, connect, slot, restart_after));
        }
        Err(_) => tracing::error!(slot = slot + 1, "no runtime to replace the connection"),
    }
}

async fn replace(weak: Weak<Inner>, connect: Connect, slot: usize, restart_after: Duration) {
    loop {
        let connected = connect(slot + 1).await;
        let Some(inner) = weak.upgrade() else {
            return;
        };
        match connected {
            Ok(client) => {
                inner.open.fetch_add(1, Ordering::SeqCst);
                let prepared = Prepared::new(inner.prepared_statements);
                put_back(&inner, slot, Conn { client, prepared });
                tracing::info!(slot = slot + 1, "the api's pool connection replaced");
                return;
            }
            Err(e) => tracing::warn!(slot = slot + 1, "the api's pool connection: {e}"),
        }
        drop(inner);
        tokio::time::sleep(restart_after).await;
    }
}

/// A slot's connection, held by one request. Mark it [`Lease::ended`] once its transaction has
/// ended (a `COMMIT` answered, or an awaited `ROLLBACK`); then its drop frees the slot and the
/// admission at once. Dropped unended, it rolls back in the background first (see the module).
pub struct Lease {
    pool: Arc<Inner>,
    conn: Option<(usize, Conn)>,
    admission: Option<Admitted>,
    ended: bool,
}

impl Lease {
    fn conn(&self) -> &Conn {
        &self.conn.as_ref().expect("a lease holds its connection").1
    }

    /// The connection and its statement cache.
    pub fn parts(&mut self) -> (&mut Client, &Prepared) {
        let c = &mut self.conn.as_mut().expect("a lease holds its connection").1;
        (&mut c.client, &c.prepared)
    }

    pub fn client(&self) -> &Client {
        &self.conn().client
    }

    pub fn prepared(&self) -> &Prepared {
        &self.conn().prepared
    }

    /// The slot (0 for the first).
    pub fn slot(&self) -> usize {
        self.conn.as_ref().expect("a lease holds its connection").0
    }

    /// No transaction is open on the connection.
    pub fn ended(&mut self) {
        self.ended = true;
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let Some((slot, conn)) = self.conn.take() else {
            return;
        };
        let admission = self.admission.take();
        if self.ended {
            put_back(&self.pool, slot, conn);
            drop(admission);
            return;
        }
        let pool = self.pool.clone();
        match tokio::runtime::Handle::try_current() {
            Ok(h) => {
                h.spawn(async move {
                    // after whatever the dropped request left in flight, and after the
                    // `ROLLBACK` tokio-postgres queued when its transaction was dropped
                    match conn.client.batch_execute("ROLLBACK").await {
                        Ok(()) => put_back(&pool, slot, conn),
                        Err(e) => {
                            tracing::warn!(
                                slot = slot + 1,
                                "rollback after a dropped request: {e}"
                            );
                            drop(conn);
                            lost(&pool, slot);
                        }
                    }
                    drop(admission);
                });
            }
            Err(_) => {
                drop(conn);
                lost(&pool, slot);
                drop(admission);
            }
        }
    }
}

/// One account's requests in this process: those waiting and the one admitted.
struct Entry {
    lock: Arc<tokio::sync::Mutex<()>>,
    holders: usize,
    inside: usize,
}

#[derive(Default)]
struct Accounts {
    by: HashMap<i64, Entry>,
    /// The most requests ever admitted at once for one account.
    peak: usize,
}

/// The per-account admission: a request waits in memory until no other request in this
/// process is running for its account. An account's entry is removed when its last holder
/// (admitted or waiting) leaves.
#[derive(Clone, Default)]
pub struct Admissions {
    inner: Arc<Mutex<Accounts>>,
}

impl Admissions {
    pub fn new() -> Admissions {
        Admissions::default()
    }

    /// Wait until `account` has no other request admitted, then admit this one.
    pub async fn enter(&self, account: i64) -> Admitted {
        let (m, ticket) = {
            let mut a = lock(&self.inner);
            let e = a.by.entry(account).or_insert_with(|| Entry {
                lock: Arc::default(),
                holders: 0,
                inside: 0,
            });
            e.holders += 1;
            let ticket = Ticket {
                admissions: self.inner.clone(),
                account,
            };
            (e.lock.clone(), ticket)
        };
        let guard = m.lock_owned().await;
        {
            let mut a = lock(&self.inner);
            let e = a.by.get_mut(&account).expect("held by the ticket");
            e.inside += 1;
            let inside = e.inside;
            a.peak = a.peak.max(inside);
        }
        Admitted {
            guard: Some(guard),
            ticket,
        }
    }

    /// Requests for `account` admitted or waiting.
    pub fn holders(&self, account: i64) -> usize {
        lock(&self.inner).by.get(&account).map_or(0, |e| e.holders)
    }

    /// Requests for `account` admitted: at most 1.
    pub fn inside(&self, account: i64) -> usize {
        lock(&self.inner).by.get(&account).map_or(0, |e| e.inside)
    }

    /// The most requests ever admitted at once for one account: 1 once any was.
    pub fn peak(&self) -> usize {
        lock(&self.inner).peak
    }

    /// Accounts with a request admitted or waiting.
    pub fn accounts(&self) -> usize {
        lock(&self.inner).by.len()
    }
}

/// A place among an account's holders, from the start of the wait; removes the account's entry
/// when it is the last to leave (a wait cut short by the deadline leaves too).
struct Ticket {
    admissions: Arc<Mutex<Accounts>>,
    account: i64,
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let mut a = lock(&self.admissions);
        if let Some(e) = a.by.get_mut(&self.account) {
            e.holders -= 1;
            if e.holders == 0 {
                a.by.remove(&self.account);
            }
        }
    }
}

/// An account's admission: the account's one running request in this process.
pub struct Admitted {
    guard: Option<OwnedMutexGuard<()>>,
    ticket: Ticket,
}

impl Drop for Admitted {
    fn drop(&mut self) {
        // counted out before the next one can be admitted
        if let Some(e) = lock(&self.ticket.admissions)
            .by
            .get_mut(&self.ticket.account)
        {
            e.inside -= 1;
        }
        self.guard.take();
    }
}

/// A's path: decide the command in the request.
pub struct DirectPath {
    pool: Pool,
    admissions: Admissions,
    handler: Arc<LedgerHandler>,
}

impl DirectPath {
    pub fn new(pool: Pool, handler: Arc<LedgerHandler>) -> DirectPath {
        DirectPath {
            pool,
            admissions: Admissions::new(),
            handler,
        }
    }

    pub fn pool(&self) -> &Pool {
        &self.pool
    }

    pub fn admissions(&self) -> &Admissions {
        &self.admissions
    }
}

/// The wait for a lease, recorded as api stage `pool_wait` when it ends: with the lease, or
/// cut short when the deadline drops the request.
struct PoolWait(Instant);

impl Drop for PoolWait {
    fn drop(&mut self) {
        stages::record(stages::API_STAGE, "pool_wait", self.0.elapsed());
    }
}

impl CommandPath for DirectPath {
    /// A posting takes its account's admission, then a lease; an opening only a lease. The wait
    /// for the lease is recorded as api stage `pool_wait`. The events are stamped with the
    /// request's start (`accepted_at`) and the transaction's (`handled_at`).
    async fn run(&self, cmd: Command) -> Answer {
        let accepted_at = Timestamp::now();
        let admission = match &cmd {
            Command::Post(p) => Some(self.admissions.enter(p.account_id).await),
            Command::Open(_) => None,
        };
        let waiting = PoolWait(Instant::now());
        let mut lease = self.pool.get(admission).await;
        drop(waiting);
        let stamps = Stamps {
            accepted_at: Some(accepted_at),
            handled_at: Some(Timestamp::now()),
        };
        let (c, p) = lease.parts();
        let result = self.handler.decide(c, p, &cmd, stamps).await;
        // `Ok`: committed, or a stored outcome, whose transaction the ledger rolled back.
        // Otherwise the transaction was dropped on an early return: end it before the answer.
        let ended = result.is_ok() || c.batch_execute("ROLLBACK").await.is_ok();
        if ended {
            lease.ended();
        }
        drop(lease);
        answer(&cmd, result)
    }
}
