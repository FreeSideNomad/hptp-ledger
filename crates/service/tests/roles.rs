//! The roles as processes: `migrate`, `api`, `worker` and `sweep` against one database; the
//! schema wait, health, the `listening` lines and SIGTERM.
mod support;

use intake::command::Command;
use intake::handler::LedgerHandler;
use ledger::commands::{self, CANCELLED_BY_OPERATOR, Kind, Outcome, Posting};
use ledger::store::Stamps;
use reliable_command::worker;
use rust_decimal::Decimal;
use serde_json::json;
use service::config::Lease;
use service::sweep::{self, PAGE};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::{Duration, Instant};
use support::concurrency::{
    Pause, Recorder, backend_pid, blocked_by, chain, check_groups, drained, entries, entry_order,
    in_transaction, is_blocked_by, lock_command, outcomes, settled, tsq_open, unlock_command,
    waits_on_advisory, within,
};
use support::process::OPERATOR_TOKEN;
use support::{Db, Proc, SIM, at, broken_v2, d, event, eventually, running, v2};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_postgres::Client;
use transaction_rules::AccountTypeRuntime;
use uuid::Uuid;

/// Cargo runs one file's tests at once; these share the Docker host and time windows, so they
/// run one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn url(db: &Db) -> (&'static str, String) {
    ("DATABASE_URL", db.url.clone())
}

/// Run `migrate` as a process: it exits 0 within 30 s.
async fn migrate(db: &Db) {
    let mut m = Proc::start("migrate", &[url(db)]);
    let status = m.wait(Duration::from_secs(30)).await.expect("migrate ends");
    assert!(status.success(), "migrate: {status}; {}", m.stderr());
}

/// Wait up to `within` for `p` to answer `/health` with `status`.
async fn health_within(p: &Proc, status: u16, within: Duration) {
    let deadline = Instant::now() + within;
    loop {
        let h = p.health().await;
        if h == Some(status) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "health {h:?}, not {status} within {within:?}; stderr:\n{}",
            p.stderr()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// `p` exits within `within`; its status.
async fn exits(p: &mut Proc, within: Duration) -> std::process::ExitStatus {
    match p.wait(within).await {
        Some(s) => s,
        None => panic!("still running after {within:?}; stderr:\n{}", p.stderr()),
    }
}

async fn is_null(db: &Db, sql: &str) -> bool {
    db.client
        .query_one(&format!("SELECT ({sql}) IS NULL"), &[])
        .await
        .unwrap()
        .get(0)
}

/// Spec test 6: `api` and `worker` wait for the schema, then serve once `migrate` has run.
#[tokio::test]
async fn api_and_worker_wait_for_migrate() {
    let _serial = SERIAL.lock().await;
    let db = support::start_empty().await;
    let wait = ("SCHEMA_WAIT_SECS", "60".to_string());
    let mut api = Proc::start("api", &[url(&db), wait.clone()]);
    let mut worker = Proc::start("worker", &[url(&db), wait]);
    let base = format!("http://{}", api.addr("command").await);
    worker.addr("health").await;

    let waiting = Instant::now() + Duration::from_secs(3);
    while Instant::now() < waiting {
        assert_ne!(api.health().await, Some(200), "api before migrate");
        assert_ne!(worker.health().await, Some(200), "worker before migrate");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(is_null(&db, "to_regclass('public.schema_migration')").await);
    assert!(is_null(&db, "to_regnamespace('reliable')").await);

    migrate(&db).await;
    support::prepare_after_migrate(&db).await;
    health_within(&api, 200, Duration::from_secs(10)).await;
    health_within(&worker, 200, Duration::from_secs(10)).await;

    at(&db.client, "2027-01-01T09:00").await;
    let http = reqwest::Client::new();
    let txn = Uuid::now_v7();
    let r = http
        .post(format!("{base}/accounts"))
        .json(&json!({ "txn_id": txn, "transit_id": 1 }))
        .send()
        .await
        .unwrap();
    // decided in the request (mechanism A): the answer carries the account
    assert_eq!(r.status(), 201);
    let id = r.json::<serde_json::Value>().await.unwrap()["account_id"]
        .as_i64()
        .unwrap();
    let opened = eventually(|| {
        event(&db.client, "account_opened", |e| {
            e["txn_id"] == txn.to_string()
        })
    })
    .await;
    assert_eq!(opened["account_id"], id);
    let r = http
        .post(format!("{base}/accounts/{id}/deposits"))
        .json(&json!({ "txn_id": Uuid::now_v7(), "amount": "10.00", "value_date": "2027-01-01" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    eventually(|| {
        event(&db.client, "deposited", |e| {
            e["account_id"] == id && e["amount"] == "10.00"
        })
    })
    .await;
}

/// Spec test 7: on a database never migrated, `api` gives up after its wait, naming the
/// ledger's first migration.
#[tokio::test]
async fn api_gives_up_naming_what_is_missing() {
    let _serial = SERIAL.lock().await;
    let db = support::start_empty().await;
    let mut api = Proc::start("api", &[url(&db), ("SCHEMA_WAIT_SECS", "2".into())]);
    let status = exits(&mut api, Duration::from_secs(10)).await;
    assert!(!status.success());
    assert!(api.stderr().contains("0001_ledger"), "{}", api.stderr());
}

/// Spec test 8: two `migrate` at once both succeed, and each migration is applied once.
#[tokio::test]
async fn two_migrates_at_once() {
    let _serial = SERIAL.lock().await;
    let db = support::start_empty().await;
    let mut a = Proc::start("migrate", &[url(&db)]);
    let mut b = Proc::start("migrate", &[url(&db)]);
    for m in [&mut a, &mut b] {
        let status = exits(m, Duration::from_secs(30)).await;
        assert!(status.success(), "{status}: {}", m.stderr());
    }
    let state = ledger::db::check(&db.client).await.unwrap();
    assert!(
        state.missing.is_empty() && state.unknown.is_empty(),
        "{state:?}"
    );
    let one_each = |sql: &'static str| {
        let c = &db.client;
        async move {
            let r = c.query_one(sql, &[]).await.unwrap();
            let (rows, distinct): (i64, i64) = (r.get(0), r.get(1));
            assert!(
                rows > 0 && rows == distinct,
                "{sql}: {rows} rows, {distinct} distinct"
            );
        }
    };
    one_each("SELECT count(*), count(DISTINCT name) FROM schema_migration").await;
    one_each("SELECT count(*), count(DISTINCT version) FROM reliable.schema_history").await;
    let queues: i64 = db
        .client
        .query_one(
            "SELECT count(*) FROM pgmq.meta WHERE queue_name = 'ledger_commands'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(queues, 1);
}

/// Spec test 8b: a ledger migration the binary does not know stops `worker` at once, however
/// long its wait, and `migrate` too.
#[tokio::test]
async fn an_older_binary_refuses_a_newer_schema() {
    let _serial = SERIAL.lock().await;
    let db = support::start_empty().await;
    migrate(&db).await;
    db.client
        .execute(
            "INSERT INTO schema_migration (name) VALUES ('9999_future')",
            &[],
        )
        .await
        .unwrap();
    let mut worker = Proc::start("worker", &[url(&db), ("SCHEMA_WAIT_SECS", "60".into())]);
    let status = exits(&mut worker, Duration::from_secs(10)).await;
    assert!(!status.success());
    assert!(
        worker.stderr().contains("9999_future"),
        "{}",
        worker.stderr()
    );
    let mut m = Proc::start("migrate", &[url(&db)]);
    let status = exits(&mut m, Duration::from_secs(30)).await;
    assert!(!status.success());
    assert!(m.stderr().contains("9999_future"), "{}", m.stderr());
}

/// `worker`'s health is 200 only while each of its workers holds a connection.
/// Mechanism A: the worker role starts no intake worker, whatever `WORKERS` says, and is
/// healthy with none.
#[tokio::test]
async fn the_worker_role_is_healthy_with_no_workers() {
    let _serial = SERIAL.lock().await;
    let db = support::start().await;
    let worker = Proc::start("worker", &[url(&db), ("WORKERS", "3".into())]);
    health_within(&worker, 200, Duration::from_secs(10)).await;
    for _ in 0..3 {
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(worker.health().await, Some(200));
        let workers: i64 = db
            .client
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE application_name LIKE 'worker-%'",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(workers, 0, "no worker connection");
    }
}

/// Each long-running role exits 0 on SIGTERM: while it waits for the schema, and idle and
/// healthy.
#[tokio::test]
async fn sigterm_stops_each_role_cleanly() {
    let _serial = SERIAL.lock().await;
    let db = support::start_empty().await;
    let listener = |role| match role {
        "api" => "command",
        _ => "health",
    };
    for role in ["api", "worker", "sweep"] {
        let mut p = Proc::start(role, &[url(&db), ("SCHEMA_WAIT_SECS", "60".into())]);
        p.addr(listener(role)).await;
        assert_ne!(p.health().await, Some(200), "{role} before migrate");
        p.term();
        let status = exits(&mut p, Duration::from_secs(10)).await;
        assert!(status.success(), "{role} waiting: {status}; {}", p.stderr());
    }

    migrate(&db).await;
    support::prepare_after_migrate(&db).await;
    for role in ["api", "worker", "sweep"] {
        let mut p = Proc::start(role, &[url(&db)]);
        p.addr(listener(role)).await;
        health_within(&p, 200, Duration::from_secs(10)).await;
        p.term();
        let status = exits(&mut p, Duration::from_secs(10)).await;
        assert!(status.success(), "{role} healthy: {status}; {}", p.stderr());
    }
}

/// Each listener a role prints is its real port, and it answers there.
#[tokio::test]
async fn the_listening_lines_name_real_ports() {
    let _serial = SERIAL.lock().await;
    let db = support::start().await;
    let mut api = Proc::start("api", &[url(&db)]);
    let mut worker = Proc::start("worker", &[url(&db)]);
    let mut sweep = Proc::start("sweep", &[url(&db)]);
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(1))
        .build()
        .unwrap();
    let wanted: [(&mut Proc, &[&str]); 3] = [
        (&mut api, &["command", "operator"]),
        (&mut worker, &["health"]),
        (&mut sweep, &["health"]),
    ];
    for (p, names) in wanted {
        for name in names {
            let addr = p.addr(name).await;
            assert_ne!(addr.port(), 0, "{name}");
            let path = if *name == "operator" { "tsq" } else { "health" };
            // the operator listener answers, refusing a request without its token; a worker
            // answers 503 until its workers are connected
            let expected = if *name == "operator" { 401 } else { 200 };
            eventually(|| async {
                let r = http
                    .get(format!("http://{addr}/{path}"))
                    .send()
                    .await
                    .ok()?;
                (r.status().as_u16() == expected).then_some(())
            })
            .await;
        }
        let printed = p.addrs();
        assert_eq!(printed.len(), names.len(), "{printed:?}");
        assert!(printed.values().all(|a| a.port() != 0), "{printed:?}");
    }
}

/// With `QUERY_ADDR`, the api serves the query API on a listener of its own, and the command
/// listener still knows none of its routes (account UI spec, D1).
#[tokio::test]
async fn the_api_serves_the_query_api_on_its_own_listener_when_asked() {
    let _serial = SERIAL.lock().await;
    let db = support::start().await;
    let mut api = Proc::start("api", &[url(&db), ("QUERY_ADDR", "127.0.0.1:0".into())]);
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let query = api.addr("query").await;
    let command = api.addr("command").await;
    assert_ne!(query.port(), 0);
    let product = eventually(|| async {
        let r = http
            .get(format!("http://{query}/product"))
            .send()
            .await
            .ok()?;
        (r.status() == 200).then_some(())?;
        r.json::<serde_json::Value>().await.ok()
    })
    .await;
    assert_eq!(product["product"]["name"], "everyday_savings");
    let r = http
        .get(format!("http://{command}/product"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);
    assert_eq!(api.addrs().len(), 3);
}

// The concurrency guarantees (spec, "Per-account order and one at a time"): per-account order
// (G1), one at a time per account (G2) and once only (G3), with several workers and processes.

/// The lease of the lease-expiry tests: a 6 s visibility, a 4 s statement timeout.
const LEASE: Lease = Lease {
    visibility_secs: 6,
    statement_timeout_secs: 4,
};

/// [`LEASE`] for a process.
fn lease_env() -> [(&'static str, String); 2] {
    [
        ("COMMAND_VISIBILITY_SECS", LEASE.visibility_secs.to_string()),
        (
            "COMMAND_STATEMENT_TIMEOUT_SECS",
            LEASE.statement_timeout_secs.to_string(),
        ),
    ]
}

/// A `worker` process with `workers` workers and [`LEASE`].
fn worker_process(db: &Db, workers: usize) -> Proc {
    let [v, s] = lease_env();
    Proc::start("worker", &[url(db), ("WORKERS", workers.to_string()), v, s])
}

/// The day of every test below.
const DAY: &str = "2027-01-01";

async fn open(c: &mut Client, rt: &AccountTypeRuntime) -> i64 {
    let cmd = ledger::open::OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: support::TRANSIT,
    };
    ledger::open::open_account(c, rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id
}

/// Queue a deposit through the intake (its FIFO group is the account's): its `txn_id` and
/// `msg_id`.
async fn deposit(c: &Client, account_id: i64, amount: Decimal, value_date: &str) -> (Uuid, i64) {
    let txn_id = Uuid::now_v7();
    let cmd = Command::Post(Posting {
        txn_id,
        account_id,
        kind: Kind::Deposit,
        amount,
        value_date: value_date.parse().unwrap(),
        accepted_on: None,
    });
    let msg_id = intake::submit::submit(c, &cmd)
        .await
        .unwrap()
        .expect("queued");
    (txn_id, msg_id)
}

/// Tests 1 and 2's load: 50 accounts opened, then 20 deposits each (1.01, 1.02, ...) queued on
/// one connection, account after account. Each account with its deposits in the order sent,
/// and every deposit in the order sent.
async fn load(db: &mut Db) -> (Vec<(i64, Vec<Uuid>)>, Vec<Uuid>) {
    at(&db.client, &format!("{DAY}T09:00")).await;
    let rt = v2();
    let mut accounts = Vec::new();
    for _ in 0..50 {
        accounts.push((open(&mut db.client, &rt).await, Vec::new()));
    }
    let mut sent = Vec::new();
    for (id, txns) in &mut accounts {
        for k in 1..=20 {
            let (t, _) = deposit(&db.client, *id, Decimal::new(100 + k, 2), DAY).await;
            txns.push(t);
            sent.push(t);
        }
    }
    (accounts, sent)
}

/// G1: each account's entries carry its deposits in the order sent.
async fn in_order(c: &Client, accounts: &[(i64, Vec<Uuid>)]) {
    for (id, txns) in accounts {
        assert_eq!(&entry_order(c, *id).await, txns, "account {id}");
    }
}

/// `n` in-process workers running `handler` with `cfg`, each on its own connection.
fn spawn_workers<H: service::workers::HandleOn + 'static>(
    db: &Db,
    n: usize,
    handler: Arc<H>,
    cfg: reliable_command::worker::Config,
) -> (watch::Sender<bool>, JoinSet<()>) {
    let (stop, stopped) = watch::channel(false);
    let live = Arc::new(AtomicUsize::new(0));
    let mut tasks = JoinSet::new();
    for i in 1..=n {
        tasks.spawn(service::workers::supervise(
            db.url.clone(),
            handler.clone(),
            i,
            service::workers::Cell::default(),
            cfg.clone(),
            false,
            stopped.clone(),
            live.clone(),
        ));
    }
    (stop, tasks)
}

/// Stop the workers, each after the command in hand (its delete included).
async fn stop_workers(stop: watch::Sender<bool>, mut tasks: JoinSet<()>) {
    stop.send(true).unwrap();
    while let Some(r) = tasks.join_next().await {
        r.unwrap();
    }
}

/// Account `x` with D1 and D2 queued, D1's `txn_id` lock held on `advisory` and `x`'s row on
/// `row`'s transaction: what tests 3, 3b and 4 start from.
struct Held {
    x: i64,
    d1: (Uuid, i64),
    d2: (Uuid, i64),
    advisory: Client,
    advisory_pid: i32,
    row_pid: i32,
}

async fn hold(db: &mut Db, row: &mut Client) -> Held {
    at(&db.client, &format!("{DAY}T09:00")).await;
    let x = open(&mut db.client, &v2()).await;
    let advisory = ledger::db::connect(&db.url).await.unwrap();
    let advisory_pid = backend_pid(&advisory).await;
    let row_pid = backend_pid(row).await;
    let d1 = deposit(&db.client, x, Decimal::new(101, 2), DAY).await;
    let d2 = deposit(&db.client, x, Decimal::new(102, 2), DAY).await;
    lock_command(&advisory, d1.0).await;
    Held {
        x,
        d1,
        d2,
        advisory,
        advisory_pid,
        row_pid,
    }
}

/// Take `x`'s row lock in a transaction on `c`.
async fn lock_row(tx: &tokio_postgres::Transaction<'_>, x: i64) {
    tx.query("SELECT 1 FROM account WHERE id = $1 FOR UPDATE", &[&x])
        .await
        .unwrap();
}

/// How long the test holds D1's `txn_id` lock after worker A waits on it.
const ADVISORY_HOLD: Duration = Duration::from_millis(3000);

/// What [`expire_lease_inside`] saw.
struct Expired<T> {
    /// What `second_read` returned: D1 was read again.
    seen: T,
    /// A was in its transaction, blocked on the row, just before the commit.
    a_open: bool,
    /// When the test committed the row (before sending the commit).
    committed: Instant,
}

/// Tests 3 and 3b's two locks, met by worker A one after the other inside `post`. When A
/// waits on D1's `txn_id` lock the test holds it [`ADVISORY_HOLD`] more, then releases it, so
/// A holds it and waits on the row. Then it polls `second_read` until D1 is read again (A's
/// lease expired), samples whether A is still in its transaction and blocked on the row, and
/// commits the row at once. Fails unless A's row wait stayed under the statement timeout.
async fn expire_lease_inside<T, F, Fut>(
    c: &Client,
    h: &Held,
    tx: tokio_postgres::Transaction<'_>,
    mut second_read: F,
) -> Expired<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let a = waits_on_advisory(c, "worker-%", h.advisory_pid).await;
    tokio::time::sleep(ADVISORY_HOLD).await;
    let releasing = Instant::now();
    unlock_command(&h.advisory, h.d1.0).await;
    // A now holds D1's txn_id lock and waits on the row
    blocked_by(c, a, h.row_pid).await;
    let timeout = Duration::from_secs(LEASE.statement_timeout_secs as u64);
    let seen = within(
        timeout.saturating_sub(releasing.elapsed()),
        "D1 read again before A's row wait times out",
        &mut second_read,
    )
    .await;
    let a_open = in_transaction(c, a).await && is_blocked_by(c, a, h.row_pid).await;
    let committed = Instant::now();
    tx.commit().await.unwrap();
    // an upper bound on A's row wait: from before the release to after the commit returned
    let row_wait = releasing.elapsed();
    assert!(
        row_wait < timeout,
        "A's row wait reached the statement timeout: {row_wait:?}"
    );
    Expired {
        seen,
        a_open,
        committed,
    }
}

/// Spec test 1: three worker processes, two workers each, keep each account's order, and run
/// each command once.
#[tokio::test]
#[ignore = "mechanism A: the worker role starts no intake worker; the queue's worker processes are not used"]
async fn three_worker_processes_keep_order() {
    let _serial = SERIAL.lock().await;
    let mut db = support::start().await;
    let (accounts, sent) = load(&mut db).await;
    let _workers: Vec<Proc> = (0..3).map(|_| worker_process(&db, 2)).collect();
    drained(&db.client, Duration::from_secs(120)).await;
    in_order(&db.client, &accounts).await;
    settled(&db.client, &sent, &sent).await;
}

/// Spec test 2: six workers, each on its own connection: no account's message starts before
/// a run of every earlier one of its account returned `Ok`.
#[tokio::test]
async fn no_group_runs_two_messages_at_once() {
    let _serial = SERIAL.lock().await;
    let mut db = support::start().await;
    let (accounts, sent) = load(&mut db).await;
    let rec = Arc::new(Recorder::new(LedgerHandler {
        rt: v2(),
        clock: SIM,
    }));
    let (stop, tasks) = spawn_workers(&db, 6, rec.clone(), Lease::default().worker_config());
    drained(&db.client, Duration::from_secs(120)).await;
    stop_workers(stop, tasks).await;
    check_groups(&rec, &sent).unwrap();
    in_order(&db.client, &accounts).await;
    settled(&db.client, &sent, &sent).await;
}

/// Spec test 3: worker A's lease on D1 expires while A is inside `post`: two lock waits, each
/// below the 4 s statement timeout, together beyond the 6 s visibility (the `txn_id` lock held
/// 3 s, then the row until D1 is read again; see [`expire_lease_inside`]). Worker B reads D1
/// again while A's transaction is open, waits for A, finds the outcome, and deletes D1; D2
/// starts only after that.
#[tokio::test]
async fn a_lease_expiring_inside_the_ledger() {
    let _serial = SERIAL.lock().await;
    let mut db = support::start().await;
    let mut row = ledger::db::connect(&db.url).await.unwrap();
    let h = hold(&mut db, &mut row).await;
    let tx = row.transaction().await.unwrap();
    lock_row(&tx, h.x).await;
    let (d1, d2) = (h.d1.0, h.d2.0);
    let c = &db.client;

    let rec = Arc::new(Recorder::new(LedgerHandler {
        rt: v2(),
        clock: SIM,
    }));
    let (stop, tasks) = spawn_workers(&db, 2, rec.clone(), LEASE.worker_config());
    let e = expire_lease_inside(c, &h, tx, || async {
        (rec.runs_of(d1).len() >= 2).then_some(())
    })
    .await;
    let (a_open, committed) = (e.a_open, e.committed);

    drained(c, Duration::from_secs(60)).await;
    stop_workers(stop, tasks).await;
    assert!(
        a_open,
        "A was in its transaction, waiting on the row, until the commit"
    );
    let runs = rec.runs_of(d1);
    assert!(
        runs.len() >= 2,
        "D1 ran once: the lease did not expire: {runs:?}"
    );
    let (first, second) = (&runs[0], &runs[1]);
    // the lease expired: B started while A still waited inside its transaction, and before a
    // 10 s backoff after A's run could have let anyone read D1 again
    assert!(second.start < committed, "{runs:?}");
    assert!(
        second.start < first.start + Duration::from_secs(17),
        "{runs:?}"
    );
    // B waited for A, then found the outcome
    assert_eq!(second.ok, Some(true), "{runs:?}");
    assert!(second.end.unwrap() > committed, "{runs:?}");
    // B read D1 (read_ct 2) before A returned, so A's delete (read_ct 1) found its lease gone
    assert_eq!(first.ok, Some(true), "{runs:?}");
    assert!(second.start < first.end.unwrap(), "{runs:?}");
    check_groups(&rec, &[d1, d2]).unwrap();
    assert_eq!(entry_order(c, h.x).await, [d1, d2]);
    settled(c, &[d1, d2], &[d1, d2]).await;
}

/// Spec test 3b: test 3 with two worker processes, one worker each, checked from the database:
/// D1 was read a second time while A's transaction was open.
#[tokio::test]
#[ignore = "mechanism A: the worker role starts no intake worker; the queue's worker processes are not used"]
async fn a_lease_expiring_across_processes() {
    let _serial = SERIAL.lock().await;
    let mut db = support::start().await;
    let mut row = ledger::db::connect(&db.url).await.unwrap();
    let h = hold(&mut db, &mut row).await;
    let tx = row.transaction().await.unwrap();
    lock_row(&tx, h.x).await;
    let ((d1, d1_msg), (d2, d2_msg)) = (h.d1, h.d2);
    let c = &db.client;

    let _workers = [worker_process(&db, 1), worker_process(&db, 1)];
    let read_ct = |msg_id: i64| async move {
        c.query_one(
            "SELECT read_ct FROM pgmq.q_ledger_commands WHERE msg_id = $1",
            &[&msg_id],
        )
        .await
        .unwrap()
        .get::<_, i32>(0)
    };
    // both read counts, once D1's is 2, before the commit
    let e = expire_lease_inside(c, &h, tx, || async {
        let d1_reads = read_ct(d1_msg).await;
        (d1_reads >= 2).then_some((d1_reads, read_ct(d2_msg).await))
    })
    .await;

    assert!(e.a_open, "A was in its transaction, waiting on the row");
    let (d1_reads, d2_reads) = e.seen;
    assert_eq!(d1_reads, 2, "D1 read again while A's transaction was open");
    assert_eq!(d2_reads, 0, "D2 read while D1 was still queued");
    drained(c, Duration::from_secs(60)).await;
    assert_eq!(entry_order(c, h.x).await, [d1, d2]);
    settled(c, &[d1, d2], &[d1, d2]).await;
}

/// Spec test 4: a worker process killed inside D1's transaction (holding its `txn_id` lock,
/// waiting on the row). Its backend rolls back and leaves; D1 applies once, by a second
/// process's read after the lease, not after a backoff; D2 after it.
#[tokio::test]
#[ignore = "mechanism A: the worker role starts no intake worker; the queue's worker processes are not used"]
async fn a_worker_process_killed_mid_command() {
    let _serial = SERIAL.lock().await;
    let mut db = support::start().await;
    let mut row = ledger::db::connect(&db.url).await.unwrap();
    let h = hold(&mut db, &mut row).await;
    let tx = row.transaction().await.unwrap();
    lock_row(&tx, h.x).await;
    let ((d1, d1_msg), (d2, _)) = (h.d1, h.d2);
    let c = &db.client;

    let mut first = worker_process(&db, 1);
    let k = waits_on_advisory(c, "worker-%", h.advisory_pid).await;
    // when the lease ends, in the database's clock (seconds since the epoch)
    let lease_end: f64 = c
        .query_one(
            "SELECT extract(epoch FROM vt)::float8 FROM pgmq.q_ledger_commands WHERE msg_id = $1",
            &[&d1_msg],
        )
        .await
        .unwrap()
        .get(0);
    unlock_command(&h.advisory, d1).await;
    blocked_by(c, k, h.row_pid).await;
    first.kill();
    let _second = worker_process(&db, 1);
    tx.commit().await.unwrap();
    // the kill, the second process and the commit all came before D1's lease ended
    let now: f64 = c
        .query_one("SELECT extract(epoch FROM clock_timestamp())::float8", &[])
        .await
        .unwrap()
        .get(0);
    assert!(
        now < lease_end,
        "committed {:.2} s after the lease ended",
        now - lease_end
    );

    within(
        Duration::from_secs(30),
        "the killed backend leaves",
        || async move {
            let r = c
                .query_opt("SELECT 1 FROM pg_stat_activity WHERE pid = $1", &[&k])
                .await
                .unwrap();
            r.is_none().then_some(())
        },
    )
    .await;
    drained(c, Duration::from_secs(60)).await;
    let decided: f64 = c
        .query_one(
            "SELECT extract(epoch FROM decided_at)::float8 FROM command_outcome WHERE txn_id = $1",
            &[&d1],
        )
        .await
        .unwrap()
        .get(0);
    assert!(
        decided >= lease_end && decided < lease_end + 10.0,
        "D1 decided {:.2} s after its lease ended",
        decided - lease_end
    );
    assert_eq!(entry_order(c, h.x).await, [d1, d2]);
    settled(c, &[d1, d2], &[d1, d2]).await;
}

/// Flag account `x` (opened on [`DAY`] with `broken`): 950,000.00 makes its day-end fail, and
/// a sweep the next night announces it. The clock is then 01:00 the next day.
async fn flag(c: &mut Client, broken: &AccountTypeRuntime, x: i64) {
    let big = Posting {
        txn_id: Uuid::now_v7(),
        account_id: x,
        kind: Kind::Deposit,
        amount: Decimal::new(95_000_000, 2),
        value_date: d(2027, 1, 1),
        accepted_on: None,
    };
    commands::post(c, broken, SIM, &big, Stamps::NONE)
        .await
        .unwrap();
    at(c, "2027-01-02T01:00").await;
    let p = sweep::pass(c, broken, SIM, PAGE, &running()).await.unwrap();
    assert_eq!(p.announced, 1, "{p:?}");
}

/// The open TSQ entries an `api` process lists.
async fn tsq_list(http: &reqwest::Client, ops: &str) -> Vec<serde_json::Value> {
    let r = http
        .get(format!("{ops}/tsq"))
        .bearer_auth(OPERATOR_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    r.json().await.unwrap()
}

/// The TSQ entry an `api` process lists for `txn_id`, within 30 s.
async fn listed(http: &reqwest::Client, ops: &str, txn_id: Uuid) -> i64 {
    within(
        Duration::from_secs(30),
        &format!("{txn_id} in the TSQ"),
        || async move {
            tsq_list(http, ops)
                .await
                .iter()
                .find(|i| i["message"]["txn_id"] == txn_id.to_string())
                .map(|i| i["id"].as_i64().unwrap())
        },
    )
    .await
}

async fn cancel(http: reqwest::Client, ops: String, id: i64) -> u16 {
    http.post(format!("{ops}/tsq/{id}/cancel"))
        .bearer_auth(OPERATOR_TOKEN)
        .json(&json!({ "note": "the test cancels it" }))
        .send()
        .await
        .unwrap()
        .status()
        .as_u16()
}

/// The events carrying `txn_id`, by type.
async fn events_of(c: &Client, txn_id: Uuid) -> Vec<String> {
    c.query(
        "SELECT payload::jsonb->>'event_type' FROM test.outbox
         WHERE payload::jsonb->>'txn_id' = $1 ORDER BY id",
        &[&txn_id.to_string()],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| r.get(0))
    .collect()
}

/// Spec test 5b: worker A reads P for an account under repair and pauses before the ledger;
/// after the lease worker B reads P, the ledger answers under repair, and B parks it; an
/// operator cancels it; then A runs P and finds the cancel's outcome.
#[tokio::test]
async fn a_cancel_races_a_stale_worker() {
    let _serial = SERIAL.lock().await;
    let mut db = support::start().await;
    let broken = broken_v2();
    at(&db.client, &format!("{DAY}T09:00")).await;
    let x = open(&mut db.client, &broken).await;
    flag(&mut db.client, &broken, x).await;
    let c = &db.client;
    let mut api = Proc::start("api", &[url(&db)]);
    let ops = format!("http://{}", api.addr("operator").await);
    let http = reqwest::Client::new();

    let (p, _) = deposit(c, x, Decimal::new(1000, 2), "2027-01-02").await;
    let pause = Arc::new(Pause::new(
        LedgerHandler {
            rt: broken,
            clock: SIM,
        },
        p,
    ));
    let (stop, tasks) = spawn_workers(&db, 2, pause.clone(), LEASE.worker_config());
    within(Duration::from_secs(20), "A pauses on P", || async {
        pause.is_paused().then_some(())
    })
    .await;
    let id = listed(&http, &ops, p).await;
    assert!(pause.is_paused(), "A still holds P");
    assert_eq!(cancel(http.clone(), ops.clone(), id).await, 204);
    assert_eq!(support::queued(c).await, 0, "the cancel deleted P");
    let before = support::concurrency::head(c, x).await;

    pause.release();
    let answer = within(Duration::from_secs(20), "A's answer", || async {
        pause.answer()
    })
    .await;
    stop_workers(stop, tasks).await;
    match answer {
        Ok(Some(Outcome::Rejected { reason, .. })) => assert_eq!(reason, CANCELLED_BY_OPERATOR),
        other => panic!("A's post answered {other:?}"),
    }
    assert_eq!(
        support::concurrency::head(c, x).await,
        before,
        "A changed X"
    );
    assert_eq!(outcomes(c, p).await, 1);
    assert_eq!(events_of(c, p).await, ["transaction_rejected"]);
    assert_eq!(entries(c, p).await, 0);
    assert_eq!(tsq_open(c).await, 0);
    assert_eq!(support::queued(c).await, 0);
}

/// Spec test 10: two `api` processes on one database (mechanism A: each decides its commands
/// in the request, no worker): a duplicate across replicas, two cancels of one entry at once,
/// and concurrent sends for one account.
#[tokio::test]
async fn two_api_replicas() {
    let _serial = SERIAL.lock().await;
    let mut db = support::start().await;
    let broken = broken_v2();
    at(&db.client, &format!("{DAY}T09:00")).await;
    let y = open(&mut db.client, &broken).await;
    flag(&mut db.client, &broken, y).await;
    let m = open(&mut db.client, &v2()).await;
    let z = open(&mut db.client, &v2()).await;
    let c = &db.client;
    let today = "2027-01-02";

    // parked before the processes start: Y's deposit, run by a worker with the broken product
    let (q, _) = deposit(c, y, Decimal::new(1000, 2), today).await;
    let mut w = service::db::worker(&db.url, 1).await.unwrap();
    let ran = worker::run_once(
        &mut w,
        &intake::db::queue(),
        &LedgerHandler {
            rt: broken,
            clock: SIM,
        },
        &LEASE.worker_config(),
    )
    .await
    .unwrap();
    assert!(ran);
    assert_eq!(tsq_open(c).await, 1);

    let [v, s] = lease_env();
    let mut a = Proc::start("api", &[url(&db), v.clone(), s.clone()]);
    let mut b = Proc::start("api", &[url(&db), v, s]);
    let (ca, oa) = (
        format!("http://{}", a.addr("command").await),
        format!("http://{}", a.addr("operator").await),
    );
    let (cb, ob) = (
        format!("http://{}", b.addr("command").await),
        format!("http://{}", b.addr("operator").await),
    );
    let http = reqwest::Client::new();
    let client = http.clone();
    let send_answer = move |base: String, account: i64, body: serde_json::Value| {
        let http = client.clone();
        async move {
            let r = http
                .post(format!("{base}/accounts/{account}/deposits"))
                .json(&body)
                .send()
                .await
                .unwrap();
            (r.status().as_u16(), r.bytes().await.unwrap())
        }
    };
    let sender = send_answer.clone();
    let send = move |base: String, account: i64, body: serde_json::Value| {
        let send_answer = sender.clone();
        async move { send_answer(base, account, body).await.0 }
    };

    // a duplicate across replicas: the same answer from each
    let t = Uuid::now_v7();
    let body = json!({ "txn_id": t, "amount": "5.00", "value_date": today });
    let first = send_answer(ca.clone(), m, body.clone()).await;
    let again = send_answer(cb.clone(), m, body).await;
    assert_eq!(first.0, 200);
    assert_eq!(first, again);
    assert!(
        event(c, "deposited", |e| e["txn_id"] == t.to_string())
            .await
            .is_some()
    );
    assert_eq!(entries(c, t).await, 1);
    let other = json!({ "txn_id": t, "amount": "6.00", "value_date": today });
    assert_eq!(send(cb.clone(), m, other).await, 409);

    // two cancels of one entry at once: A's waits inside its transaction on Q's txn_id lock
    // (after locking the entry) while B's is sent and blocks behind A's
    let id = listed(&http, &oa, q).await;
    assert_eq!(listed(&http, &ob, q).await, id);
    let advisory = ledger::db::connect(&db.url).await.unwrap();
    let advisory_pid = backend_pid(&advisory).await;
    lock_command(&advisory, q).await;
    let first = tokio::spawn(cancel(http.clone(), oa.clone(), id));
    let pa = waits_on_advisory(c, "operator", advisory_pid).await;
    let second = tokio::spawn(cancel(http.clone(), ob.clone(), id));
    within(
        Duration::from_secs(30),
        "B's cancel blocked behind A's",
        || async move {
            c.query_opt(
                "SELECT pid FROM pg_stat_activity
                 WHERE application_name = 'operator' AND $1 = ANY(pg_blocking_pids(pid))",
                &[&pa],
            )
            .await
            .unwrap()
            .map(|_| ())
        },
    )
    .await;
    unlock_command(&advisory, q).await;
    assert_eq!(first.await.unwrap(), 204, "A's cancel");
    assert_eq!(second.await.unwrap(), 404, "B's cancel, behind A's");
    assert_eq!(events_of(c, q).await, ["transaction_rejected"]);
    assert_eq!(outcomes(c, q).await, 1);

    // concurrent sends for one account, alternately through A and B
    let mut sends = JoinSet::new();
    let mut sent = Vec::new();
    for i in 0..20i64 {
        let txn = Uuid::now_v7();
        sent.push(txn);
        let base = if i % 2 == 0 { ca.clone() } else { cb.clone() };
        let amount = Decimal::new(101 + i, 2).to_string();
        let body = json!({ "txn_id": txn, "amount": amount, "value_date": today });
        sends.spawn(send(base, z, body));
    }
    while let Some(status) = sends.join_next().await {
        assert_eq!(status.unwrap(), 200);
    }
    drained(c, Duration::from_secs(60)).await;
    let mut deposits = sent.clone();
    deposits.push(t);
    let mut all = deposits.clone();
    all.push(q);
    settled(c, &all, &deposits).await;
    assert_eq!(entries(c, q).await, 0);
    let mut applied = entry_order(c, z).await;
    applied.sort();
    sent.sort();
    assert_eq!(applied, sent);
    for account in [y, m, z] {
        chain(c, account, (0, None)).await;
    }
}
