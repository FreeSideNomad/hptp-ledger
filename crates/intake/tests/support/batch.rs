//! Batch helpers shared by the batch suites.
#![allow(dead_code)]
use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use http_body_util::BodyExt;
use intake::batch::Limits;
use intake::batch::http::{BatchApi, router};
use intake::batch::spool::Spooler;
use intake::direct::{Connect, Pool};
use ledger::clock::Clock;
use serde_json::Value;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio_postgres::Client;
use tower::ServiceExt;
use uuid::Uuid;

/// Transit 2, in Tokyo.
pub const TOKYO: i32 = 2;

pub async fn tokyo(c: &Client) {
    c.execute(
        "INSERT INTO transit (id, time_zone) VALUES (2, 'Asia/Tokyo') ON CONFLICT DO NOTHING",
        &[],
    )
    .await
    .unwrap();
}

/// Connections named `{prefix}-{i}`.
pub fn named(url: &str, prefix: &'static str) -> Connect {
    let url = url.to_string();
    Arc::new(move |i| {
        let url = url.clone();
        Box::pin(async move {
            let mut cfg: tokio_postgres::Config = url
                .parse()
                .map_err(|e: tokio_postgres::Error| e.to_string())?;
            cfg.application_name(format!("{prefix}-{i}"));
            ledger::db::connect_with(&cfg)
                .await
                .map_err(|e| e.to_string())
        })
    })
}

/// A fresh spool directory under the system's temp directory.
pub fn spooler() -> Arc<Spooler> {
    let dir = std::env::temp_dir().join(format!("hptp-batch-test-{}", Uuid::now_v7()));
    Arc::new(Spooler::open(dir).unwrap())
}

pub async fn api_with(
    url: &str,
    limits: Limits,
    max_uploads: usize,
    deadline: Duration,
) -> BatchApi {
    let pool = Pool::open(
        2,
        false,
        Duration::from_millis(200),
        named(url, "batch-upload-test"),
    )
    .await
    .unwrap();
    let reads = Pool::open(
        2,
        false,
        Duration::from_millis(200),
        named(url, "batch-read-test"),
    )
    .await
    .unwrap();
    BatchApi::new(
        pool,
        reads,
        spooler(),
        limits,
        max_uploads,
        deadline,
        Clock::Simulated,
    )
}

pub async fn app(url: &str) -> (Router, BatchApi) {
    let api = api_with(url, Limits::default(), 2, Duration::from_secs(1800)).await;
    (router(api.clone()), api)
}

/// One NDJSON line.
pub fn line(txn_id: Uuid, account_id: i64, kind: &str, amount: &str, value_date: &str) -> String {
    format!(
        r#"{{"txn_id":"{txn_id}","account_id":{account_id},"kind":"{kind}","amount":"{amount}","value_date":"{value_date}"}}"#
    )
}

/// Lines joined, with a newline after each.
pub fn file(lines: &[String]) -> String {
    lines.iter().map(|l| format!("{l}\n")).collect()
}

pub async fn put(app: &Router, id: Uuid, body: impl Into<Body>) -> (StatusCode, HeaderMap, Value) {
    let req = Request::builder()
        .method("PUT")
        .uri(format!("/batches/{id}"))
        .header("content-type", "application/x-ndjson")
        .body(body.into())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let (status, headers) = (res.status(), res.headers().clone());
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, headers, json)
}

pub async fn get(app: &Router, uri: &str) -> (StatusCode, HeaderMap, String) {
    let req = Request::builder().uri(uri).body(Body::empty()).unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let (status, headers) = (res.status(), res.headers().clone());
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (status, headers, String::from_utf8(bytes.to_vec()).unwrap())
}

/// Rows in the batch tables, all batches.
pub async fn rows(c: &Client) -> [i64; 4] {
    let mut out = [0; 4];
    for (i, t) in [
        "batches",
        "batch_line",
        "batch_partition",
        "batch_failed_accounts",
    ]
    .iter()
    .enumerate()
    {
        out[i] = c
            .query_one(&format!("SELECT count(*) FROM {t}"), &[])
            .await
            .unwrap()
            .get(0);
    }
    out
}

/// Wait up to `within` for `f` to hold.
pub async fn until<F, Fut>(within: Duration, what: &str, mut f: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = Instant::now() + within;
    while !f().await {
        assert!(Instant::now() < deadline, "not within {within:?}: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// An account opened in `transit` at the simulated clock.
pub async fn open_account(c: &mut Client, transit: i32) -> i64 {
    let cmd = ledger::open::OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: transit,
    };
    ledger::open::open_account(
        c,
        &super::v2(),
        Clock::Simulated,
        &cmd,
        ledger::store::Stamps::NONE,
    )
    .await
    .unwrap()
    .account_id
}

use intake::batch::pass::{Conn, Decider, Ended, Leased, PassSettings, Stats, run_once};
use intake::handler::LedgerHandler;
use transaction_rules::AccountTypeRuntime;

pub fn decider_with(rt: AccountTypeRuntime, settings: PassSettings) -> Arc<Decider> {
    let handler = Arc::new(LedgerHandler {
        rt,
        clock: Clock::Simulated,
    });
    Arc::new(Decider { handler, settings })
}

pub fn decider(group: usize) -> Arc<Decider> {
    decider_with(
        super::v2(),
        PassSettings {
            group,
            visibility_secs: 2,
            ..PassSettings::default()
        },
    )
}

/// A worker connection named `name`.
pub async fn conn(url: &str, name: &'static str) -> Conn {
    let c = named(url, name)(1).await.unwrap();
    Conn::new(c, false).await.unwrap()
}

pub async fn once(c: &mut Conn, d: &Decider) -> Ended {
    run_once(c, d, &Leased::default(), &Stats::default()).await
}

pub async fn finished(c: &Client, id: Uuid) -> bool {
    c.query_one(
        "SELECT state = 'finished' FROM batches WHERE batch_id = $1",
        &[&id],
    )
    .await
    .unwrap()
    .get(0)
}

/// Make every hidden batch message visible now; parked messages (in the TSQ) stay hidden.
pub async fn visible(c: &Client) {
    c.execute(
        "UPDATE pgmq.q_batch SET vt = clock_timestamp() WHERE vt <> 'infinity'",
        &[],
    )
    .await
    .unwrap();
}

/// Passes on one connection until the batch is finished (30 s at most).
pub async fn drain(url: &str, d: &Decider, id: Uuid, admin: &Client) {
    let mut c = conn(url, "batch-worker-drain").await;
    let deadline = Instant::now() + Duration::from_secs(30);
    while !finished(admin, id).await {
        assert!(Instant::now() < deadline, "batch {id} not finished");
        let e = once(&mut c, d).await;
        if !e.connection_ok {
            c = conn(url, "batch-worker-drain").await;
        }
        if matches!(e.end, intake::batch::pass::PassEnd::Empty) {
            visible(admin).await;
        }
    }
}

/// Each partition's `failed_passes`, in partition order.
pub async fn failed_passes(c: &Client, id: Uuid) -> Vec<i32> {
    c.query(
        "SELECT failed_passes FROM batch_partition WHERE batch_id = $1 ORDER BY partition",
        &[&id],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| r.get(0))
    .collect()
}

/// Each partition's `state`, in partition order.
pub async fn partition_states(c: &Client, id: Uuid) -> Vec<String> {
    c.query(
        "SELECT state FROM batch_partition WHERE batch_id = $1 ORDER BY partition",
        &[&id],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| r.get(0))
    .collect()
}

/// The open TSQ entries of the batch queue: `(message, fifo_group)`.
pub async fn parked(c: &Client) -> Vec<(Value, Option<String>)> {
    reliable_command::tsq::list(c, &intake::db::batch_queue())
        .await
        .unwrap()
        .into_iter()
        .map(|i| (i.message, i.fifo_group))
        .collect()
}

/// Put `msg` of the batch queue into the TSQ (`note`), as a park does.
pub async fn put_in_tsq(c: &mut Client, msg: &reliable_command::queue::Message, note: &str) {
    reliable_command::tsq::put(c, &intake::db::batch_queue(), msg, note)
        .await
        .unwrap()
        .unwrap();
}

/// `(line, status, result)` of every line, in line order.
pub async fn results(c: &Client, id: Uuid) -> Vec<(i64, Option<String>, Option<Value>)> {
    c.query(
        "SELECT line, status, result FROM batch_line WHERE batch_id = $1 ORDER BY line",
        &[&id],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| (r.get(0), r.get(1), r.get(2)))
    .collect()
}

/// The ledger's and the batch's state, to compare before and after a fault.
pub async fn snapshot(c: &Client) -> Value {
    let q = |sql: &'static str| async move {
        c.query_one(sql, &[])
            .await
            .unwrap()
            .get::<_, Option<Value>>(0)
            .unwrap_or(Value::Null)
    };
    serde_json::json!({
        "account": q("SELECT jsonb_agg(a ORDER BY id) FROM account a").await,
        "ledger_entry": q("SELECT jsonb_agg(l ORDER BY l) FROM (SELECT to_jsonb(e) l FROM ledger_entry e) x").await,
        "outbox": q("SELECT jsonb_agg(o.payload ORDER BY o.payload) FROM test.outbox o").await,
        "outcome": q("SELECT jsonb_agg(o ORDER BY txn_id) FROM command_outcome o").await,
        "lines": q("SELECT jsonb_agg(jsonb_build_array(line, status, result) ORDER BY batch_id, line) FROM batch_line").await,
    })
}

pub async fn backend_pid(c: &Client, app_name: &str) -> i32 {
    c.query_one(
        "SELECT pid FROM pg_stat_activity WHERE application_name = $1",
        &[&app_name],
    )
    .await
    .unwrap()
    .get(0)
}

pub async fn advisory_locks(c: &Client, pid: i32) -> i64 {
    c.query_one(
        "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND pid = $1",
        &[&pid],
    )
    .await
    .unwrap()
    .get(0)
}

/// Upload `lines` as a new batch at the simulated clock; its id.
pub async fn uploaded(url: &str, lines: &[String]) -> Uuid {
    let (app, _) = app(url).await;
    let id = Uuid::now_v7();
    let (status, _, body) = put(&app, id, file(lines)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    id
}

/// Hold `account`'s row lock from another session for `hold`, starting now.
pub async fn hold_account(url: &str, account: i64, hold: Duration) -> tokio::task::JoinHandle<()> {
    let mut c = ledger::db::connect(url).await.unwrap();
    let (held_tx, held_rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let tx = c.transaction().await.unwrap();
        tx.query_one(
            "SELECT id FROM account WHERE id = $1 FOR UPDATE",
            &[&account],
        )
        .await
        .unwrap();
        held_tx.send(()).unwrap();
        tokio::time::sleep(hold).await;
        tx.commit().await.unwrap();
    });
    held_rx.await.unwrap();
    task
}

use intake::batch::worker::{Session, WorkerSettings};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::watch;
use tokio::task::JoinSet;

/// Worker connections `batch-worker-test-{i}` with `session`; refused while `refuse` is set.
pub fn worker_connect(url: &str, session: Session, refuse: Arc<AtomicBool>) -> Connect {
    let base = named(url, "batch-worker-test");
    Arc::new(move |i| {
        let (base, refuse) = (base.clone(), refuse.clone());
        Box::pin(async move {
            if refuse.load(Ordering::SeqCst) {
                return Err("refused by the test".into());
            }
            let c = base(i).await?;
            c.batch_execute(&session.sql())
                .await
                .map_err(|e| e.to_string())?;
            Ok(c)
        })
    })
}

pub fn quick() -> WorkerSettings {
    WorkerSettings {
        poll: Duration::from_millis(100),
        backoff: Duration::from_millis(200),
        prepared_statements: false,
        pace: Duration::ZERO,
    }
}

pub struct Workers {
    stop: watch::Sender<bool>,
    tasks: JoinSet<()>,
    pub stats: Vec<Arc<Stats>>,
    pub refuse: Arc<AtomicBool>,
}

impl Workers {
    pub fn start(
        url: &str,
        d: Arc<Decider>,
        s: WorkerSettings,
        session: Session,
        n: usize,
    ) -> Workers {
        let (stop, rx) = watch::channel(false);
        let refuse = Arc::new(AtomicBool::new(false));
        let mut tasks = JoinSet::new();
        let mut stats = Vec::new();
        for i in 1..=n {
            let st = Arc::new(Stats::default());
            stats.push(st.clone());
            tasks.spawn(intake::batch::worker::run(
                i,
                d.clone(),
                s,
                worker_connect(url, session, refuse.clone()),
                st,
                rx.clone(),
            ));
        }
        Workers {
            stop,
            tasks,
            stats,
            refuse,
        }
    }

    pub fn sum(&self, f: impl Fn(&Stats) -> &std::sync::atomic::AtomicU64) -> u64 {
        self.stats.iter().map(|s| f(s).load(Ordering::SeqCst)).sum()
    }

    pub async fn stop(mut self) {
        let _ = self.stop.send(true);
        while self.tasks.join_next().await.is_some() {}
    }
}

pub async fn kill(c: &Client, like: &str) -> i64 {
    c.query_one(
        "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE application_name LIKE $1",
        &[&like],
    )
    .await
    .unwrap()
    .get(0)
}

/// Whether backend `pid` is still connected.
pub async fn alive(c: &Client, pid: i32) -> bool {
    c.query_one(
        "SELECT count(*) > 0 FROM pg_stat_activity WHERE pid = $1",
        &[&pid],
    )
    .await
    .unwrap()
    .get(0)
}

/// The test workers' connections.
pub async fn worker_connections(c: &Client) -> i64 {
    c.query_one(
        "SELECT count(*) FROM pg_stat_activity WHERE application_name LIKE 'batch-worker-test-%'",
        &[],
    )
    .await
    .unwrap()
    .get(0)
}

/// The advisory locks the test workers' sessions hold.
pub async fn worker_advisory_locks(c: &Client) -> i64 {
    c.query_one(
        "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s ON s.pid = l.pid
          WHERE l.locktype = 'advisory' AND s.application_name LIKE 'batch-worker-test-%'",
        &[],
    )
    .await
    .unwrap()
    .get(0)
}

/// Every line's txn_id has exactly one outcome event in the outbox.
pub async fn decided_once(c: &Client, id: Uuid) {
    let twice: i64 = c
        .query_one(
            "SELECT count(*) FROM (
               SELECT l.txn_id, count(o.*) n FROM batch_line l
                 LEFT JOIN test.outbox o ON o.payload::jsonb->>'txn_id' = l.txn_id::text
                      AND o.payload::jsonb->>'event_type' IN ('deposited', 'withdrawn', 'transaction_rejected')
                WHERE l.batch_id = $1 GROUP BY l.txn_id) x WHERE n <> 1",
            &[&id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(twice, 0, "a line decided twice or never");
}
