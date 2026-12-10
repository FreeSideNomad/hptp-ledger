//! Reconciliation end to end (plan 9, Task 4): the ledger, Debezium, Kafka and MinIO in
//! containers, and the runner reading `events`, reading the ledger and writing reports to S3.
mod support;

use futures::TryStreamExt;
use futures::future::BoxFuture;
use jiff::Timestamp;
use jiff::civil::{Date, date};
use ledger::clock::Clock;
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use recon::check::{Source, SourceDay};
use recon::error::ReconError;
use recon::runner::{Config, Runner};
use recon::store::Store;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use support::{Cluster, TIME_ZONE, TRANSIT};
use testcontainers::core::{ExecCommand, IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio_postgres::Client;
use transaction_rules::{AccountType, AccountTypeRuntime};
use uuid::Uuid;

const D1: Date = date(2027, 1, 4);
const D2: Date = date(2027, 1, 5);
const D3: Date = date(2027, 1, 6);

// ---- MinIO (the same image and setup as plan 6's archiver tests) ----

const USER: &str = "recon";
const PASSWORD: &str = "recon-secret";

struct Minio {
    endpoint: String,
    _container: ContainerAsync<GenericImage>,
}

/// MinIO (`cgr.dev/chainguard/minio:latest`) with the buckets `buckets`.
async fn minio(buckets: &[&str]) -> Minio {
    let container = GenericImage::new("cgr.dev/chainguard/minio", "latest")
        .with_exposed_port(9000.tcp())
        .with_wait_for(WaitFor::message_on_stderr("API:"))
        .with_env_var("MINIO_ROOT_USER", USER)
        .with_env_var("MINIO_ROOT_PASSWORD", PASSWORD)
        .with_cmd(["server", "/tmp/data", "--address", ":9000"])
        .start()
        .await
        .expect("MinIO starts");
    let make: Vec<String> = buckets.iter().map(|b| format!("mc mb local/{b}")).collect();
    let mut r = container
        .exec(ExecCommand::new([
            "sh".to_string(),
            "-c".to_string(),
            format!(
                "export HOME=/tmp; mc alias set local http://127.0.0.1:9000 {USER} {PASSWORD} && {}",
                make.join(" && ")
            ),
        ]))
        .await
        .expect("mc runs");
    let out = String::from_utf8_lossy(&r.stderr_to_vec().await.unwrap()).into_owned();
    assert_eq!(r.exit_code().await.unwrap(), Some(0), "mc mb: {out}");
    let port = container.get_host_port_ipv4(9000).await.unwrap();
    Minio {
        endpoint: format!("http://127.0.0.1:{port}"),
        _container: container,
    }
}

impl Minio {
    fn store(&self, bucket: &str) -> Arc<dyn ObjectStore> {
        Arc::new(
            AmazonS3Builder::new()
                .with_endpoint(&self.endpoint)
                .with_bucket_name(bucket)
                .with_access_key_id(USER)
                .with_secret_access_key(PASSWORD)
                .with_region("us-east-1")
                .with_allow_http(true)
                .build()
                .unwrap(),
        )
    }
}

/// Every object under `reports/`, by path.
async fn reports(os: &dyn ObjectStore) -> BTreeMap<String, Vec<u8>> {
    let metas: Vec<_> = os
        .list(Some(&Path::from("reports")))
        .try_collect()
        .await
        .unwrap();
    let mut out = BTreeMap::new();
    for m in metas {
        let b = os.get(&m.location).await.unwrap().bytes().await.unwrap();
        out.insert(m.location.to_string(), b.to_vec());
    }
    out
}

fn day_end(all: &BTreeMap<String, Vec<u8>>, day: Date) -> Option<Value> {
    all.get(&format!("reports/dt={day}/transit={TRANSIT}/day-end.json"))
        .map(|b| serde_json::from_slice(b).unwrap())
}

// ---- the ledger ----

fn product_path() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../products/everyday_savings.v2.json")
}

fn v2() -> AccountTypeRuntime {
    ledger::product::load(&product_path()).unwrap()
}

/// Version 2 whose accrual divides by zero while the balance is over 900,000.00: the day-end
/// of such an account fails. Same version and shape, so `v2()` is the operator's fix.
fn broken_v2() -> AccountTypeRuntime {
    let json = std::fs::read_to_string(product_path()).unwrap();
    let mut p: Value = serde_json::from_str(&json).unwrap();
    for s in p["scheduled_transactions"].as_array_mut().unwrap() {
        if s["transaction_type"] == "accrual" {
            let e = s["amount_expression"].as_str().unwrap().to_string();
            s["amount_expression"] = format!("{e} / (account.balance > 900000 ? 0 : 1)").into();
        }
    }
    AccountTypeRuntime::new(serde_json::from_value::<AccountType>(p).unwrap()).unwrap()
}

async fn at(c: &Client, local: &str) {
    let instant = format!("{local}:00[{TIME_ZONE}]")
        .parse::<jiff::ZonedDateTime>()
        .unwrap()
        .timestamp();
    ledger::clock::set(c, instant).await.unwrap();
}

async fn open_account(c: &mut Client, rt: &AccountTypeRuntime) -> i64 {
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: TRANSIT,
    };
    open::open_account(c, rt, Clock::Simulated, &cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id
}

async fn deposit(c: &mut Client, rt: &AccountTypeRuntime, id: i64, amount: Decimal, value: Date) {
    let cmd = Posting {
        txn_id: Uuid::now_v7(),
        account_id: id,
        kind: Kind::Deposit,
        amount,
        value_date: value,
        accepted_on: None,
    };
    commands::post(c, rt, Clock::Simulated, &cmd, Stamps::NONE)
        .await
        .unwrap();
}

/// The midnight sweep: every account rolled to the clock's date.
async fn sweep(c: &mut Client, rt: &AccountTypeRuntime, accounts: &[i64]) {
    for id in accounts {
        ledger::catch_up::catch_up(c, rt, Clock::Simulated, *id)
            .await
            .unwrap();
    }
}

/// Day 1: three accounts, deposits; C holds 950,000.00. Midnight: A and B close day 1, C's
/// day-end fails and is announced. Day 2: a deposit to A value-dated day 1. Midnight: A and B
/// close day 2, C is announced again.
async fn history_to_day_2(cl: &mut Cluster) -> Vec<i64> {
    let (good, broken) = (v2(), broken_v2());
    at(&cl.client, "2027-01-04T10:00").await;
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(open_account(&mut cl.client, &good).await);
    }
    deposit(&mut cl.client, &good, ids[0], dec!(100), D1).await;
    deposit(&mut cl.client, &good, ids[1], dec!(200), D1).await;
    deposit(&mut cl.client, &good, ids[2], dec!(950000), D1).await;
    at(&cl.client, "2027-01-05T00:10").await;
    sweep(&mut cl.client, &broken, &ids).await;
    at(&cl.client, "2027-01-05T10:00").await;
    deposit(&mut cl.client, &good, ids[0], dec!(50), D1).await;
    at(&cl.client, "2027-01-06T00:10").await;
    sweep(&mut cl.client, &broken, &ids).await;
    ids
}

/// Day 3: C is fixed and rolled, closing days 1 and 2 late, booked on day 3.
async fn fix_c(cl: &mut Cluster, ids: &[i64]) {
    at(&cl.client, "2027-01-06T10:00").await;
    sweep(&mut cl.client, &v2(), &ids[2..]).await;
}

/// Midnight after day 3: every account closes it.
async fn close_day_3(cl: &mut Cluster, ids: &[i64]) {
    at(&cl.client, "2027-01-07T00:10").await;
    sweep(&mut cl.client, &v2(), ids).await;
}

/// The ledger's postings of transit 1 booked on `day`: (posting_type, adjustment, value_date)
/// → (count, sum).
async fn ledger_lines(c: &Client, day: Date) -> BTreeMap<(String, bool, String), (u64, Decimal)> {
    let p = v2();
    let rows = c
        .query(
            "SELECT e.txn_type, e.adjustment, e.value_date::text, count(*), sum(e.amount)
             FROM ledger_entry e JOIN account a ON a.id = e.account_id
             WHERE a.transit_id = $1 AND e.booking_date = $2::text::date
             GROUP BY 1, 2, 3",
            &[&TRANSIT, &day.to_string()],
        )
        .await
        .unwrap();
    rows.iter()
        .map(|r| {
            let t: i16 = r.get(0);
            let name = p
                .product()
                .transaction_type_name(t as u16)
                .unwrap()
                .to_string();
            let n: i64 = r.get(3);
            let sum: Decimal = r.get(4);
            ((name, r.get(1), r.get(2)), (n as u64, sum.normalize()))
        })
        .collect()
}

fn report_lines(v: &Value) -> BTreeMap<(String, bool, String), (u64, Decimal)> {
    v["lines"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| {
            (
                (
                    l["posting_type"].as_str().unwrap().to_string(),
                    l["adjustment"].as_bool().unwrap(),
                    l["value_date"].as_str().unwrap().to_string(),
                ),
                (
                    l["count"].as_u64().unwrap(),
                    l["amount"]
                        .as_str()
                        .unwrap()
                        .parse::<Decimal>()
                        .unwrap()
                        .normalize(),
                ),
            )
        })
        .collect()
}

fn config(cl: &Cluster) -> Config {
    Config {
        brokers: cl.brokers.clone(),
        topic: "events".into(),
        repair_url: cl.repair_url.clone(),
        products: vec![v2().product().clone()],
        first_day: D1,
        settle_every: Duration::from_secs(1),
        archive: None,
        audit_after: jiff::SignedDuration::from_hours(1),
        sources: Vec::new(),
    }
}

async fn start(cl: &Cluster, os: Arc<dyn ObjectStore>) -> Runner {
    Runner::start(config(cl), Store::new(os), Timestamp::now)
        .await
        .unwrap()
}

/// Each partition's high watermark of `events`.
fn watermarks(brokers: &str) -> BTreeMap<i32, i64> {
    use rdkafka::consumer::{BaseConsumer, Consumer};
    let c: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
    (0..support::PARTITIONS)
        .map(|p| {
            (
                p,
                // 0 until Kafka Connect creates the topic with the first event
                c.fetch_watermarks("events", p, Duration::from_secs(10))
                    .map_or(0, |w| w.1),
            )
        })
        .collect()
}

/// Wait until Kafka holds every event the ledger wrote.
async fn published(cl: &Cluster) {
    let n = support::written(&cl.client).await.len() as i64;
    support::eventually("Kafka holds every event written", || async {
        watermarks(&cl.brokers).values().sum::<i64>() >= n
    })
    .await;
}

/// Step the runner until `until`, within 120 s.
async fn step(r: &mut Runner, until: impl Fn(&Runner) -> bool) {
    tokio::time::timeout(Duration::from_secs(120), r.step(until))
        .await
        .expect("within 120 s")
        .unwrap();
}

/// Every partition read up to `marks`.
fn read_to(r: &Runner, marks: &BTreeMap<i32, i64>) -> bool {
    marks
        .iter()
        .all(|(p, m)| *m == 0 || r.offsets().get(p).is_some_and(|o| o >= m))
}

fn reported(r: &Runner) -> Option<Date> {
    r.recon.reported().get(&TRANSIT).copied()
}

/// A GL that has closed day 1 only, with nothing in it, and records the accounts it is asked
/// with.
#[derive(Default)]
struct GlClosedDay1(std::sync::Mutex<Vec<(Date, Vec<i64>)>>);

impl Source for GlClosedDay1 {
    fn name(&self) -> &str {
        "gl"
    }
    fn day<'a>(
        &'a self,
        _: i32,
        day: Date,
        counted: &'a [i64],
    ) -> BoxFuture<'a, Result<Option<SourceDay>, ReconError>> {
        self.0.lock().unwrap().push((day, counted.to_vec()));
        let answer = (day == D1).then(|| SourceDay {
            accounts: BTreeSet::new(),
            failed: BTreeSet::new(),
            totals: BTreeMap::new(),
            posting_types: None,
            damaged: Vec::new(),
        });
        Box::pin(async move { Ok(answer) })
    }
}

#[tokio::test]
async fn reconciliation_reports_each_day_and_finds_no_break() {
    let (mut cl, s3) = tokio::join!(support::start(), minio(&["recon"]));
    let ids = history_to_day_2(&mut cl).await;
    published(&cl).await;
    let os = s3.store("recon");
    let gl = Arc::new(GlClosedDay1::default());
    let mut cfg = config(&cl);
    cfg.sources = vec![gl.clone()];
    let mut r = Runner::start(cfg, Store::new(os.clone()), Timestamp::now)
        .await
        .unwrap();
    let marks = watermarks(&cl.brokers);
    step(&mut r, |r| reported(r) == Some(D2) && read_to(r, &marks)).await;
    fix_c(&mut cl, &ids).await;
    published(&cl).await;
    let marks = watermarks(&cl.brokers);
    step(&mut r, |r| read_to(r, &marks)).await;
    assert_eq!(
        reported(&r),
        Some(D2),
        "day 3 waits until its accounts close it"
    );
    close_day_3(&mut cl, &ids).await;
    published(&cl).await;
    step(&mut r, |r| reported(r) == Some(D3)).await;
    r.settle().await.unwrap();
    assert_eq!(r.repairs, 0);

    let all = reports(os.as_ref()).await;
    for day in [D1, D2, D3] {
        let v = day_end(&all, day).unwrap_or_else(|| panic!("a report for {day}"));
        assert_eq!(v["balanced"], true, "{day}: {v}");
        assert_eq!(v["position_breaks"], serde_json::json!([]), "{day}");
        assert_eq!(v["accounts"]["counted"], 3, "{day}");
        assert_eq!(
            report_lines(&v),
            ledger_lines(&cl.client, day).await,
            "{day}"
        );
    }
    for day in [D1, D2] {
        let v = day_end(&all, day).unwrap();
        assert_eq!(
            v["accounts"]["failed"],
            serde_json::json!([ids[2]]),
            "{day}"
        );
    }
    assert_eq!(
        day_end(&all, D3).unwrap()["accounts"]["failed"],
        serde_json::json!([])
    );
    assert!(
        all.keys().all(|k| !k.contains("/late/")),
        "{:?}",
        all.keys()
    );

    // the GL is asked with the accounts counted; its check is written for the day it closed
    let mut sorted = ids.clone();
    sorted.sort();
    assert!(gl.0.lock().unwrap().iter().all(|(_, c)| *c == sorted));
    let check = |day: Date| {
        all.get(&format!(
            "reports/dt={day}/transit={TRANSIT}/checks-gl.json"
        ))
        .map(|b| serde_json::from_slice::<Value>(b).unwrap())
    };
    let c = check(D1).expect("the GL's check of day 1");
    assert_eq!(c["missing_accounts"], serde_json::json!(sorted));
    assert_ne!(c["differences"], serde_json::json!([]));
    assert_eq!(check(D2), None, "the GL has not closed day 2");
    let waiting: Vec<Date> = r.checker.waiting().into_iter().map(|w| w.1).collect();
    assert_eq!(waiting, vec![D2, D3]);
}

#[tokio::test]
async fn a_restart_resumes_from_the_checkpoint_and_rewrites_nothing() {
    let (mut cl, s3) = tokio::join!(support::start(), minio(&["restarted", "whole"]));
    let ids = history_to_day_2(&mut cl).await;
    published(&cl).await;
    let marks = watermarks(&cl.brokers);
    // the same history, read by a runner that is never stopped
    let whole_os = s3.store("whole");
    let mut whole = start(&cl, whole_os.clone()).await;
    step(&mut whole, |r| {
        reported(r) == Some(D2) && read_to(r, &marks)
    })
    .await;

    let os = s3.store("restarted");
    let mut first = start(&cl, os.clone()).await;
    step(&mut first, |r| {
        reported(r) == Some(D2) && read_to(r, &marks)
    })
    .await;
    first.settle().await.unwrap();
    drop(first);

    fix_c(&mut cl, &ids).await;
    close_day_3(&mut cl, &ids).await;
    published(&cl).await;
    let mut second = start(&cl, os.clone()).await;
    step(&mut second, |r| reported(r) == Some(D3)).await;
    second.settle().await.unwrap();
    assert_eq!(second.repairs, 0);
    step(&mut whole, |r| reported(r) == Some(D3)).await;
    whole.settle().await.unwrap();

    let restarted = reports(os.as_ref()).await;
    assert_eq!(restarted, reports(whole_os.as_ref()).await);
    assert_eq!(restarted.len(), 3, "{:?}", restarted.keys());

    // with the checkpoint lost, no day is reported again and no report changes
    os.delete(&Path::from(recon::store::CHECKPOINT))
        .await
        .unwrap();
    let mut third = start(&cl, os.clone()).await;
    let marks = watermarks(&cl.brokers);
    step(&mut third, |r| read_to(r, &marks)).await;
    third.settle().await.unwrap();
    assert_eq!(reported(&third), Some(D3));
    assert!(third.written.is_empty(), "{:?}", third.written);
    assert_eq!(reports(os.as_ref()).await, restarted);

    // S3 keeps a report written once: the same bytes are a replay, other bytes are refused
    let path = format!("reports/dt={D1}/transit={TRANSIT}/day-end.json");
    let same = String::from_utf8(restarted[&path].clone()).unwrap();
    let store = Store::new(os.clone());
    assert!(
        store
            .write_once(&[(path.clone(), same)])
            .await
            .unwrap()
            .is_empty()
    );
    let other = vec![(path.clone(), "{}".to_string())];
    assert_eq!(store.write_once(&other).await.unwrap(), vec![path]);
    assert_eq!(reports(os.as_ref()).await, restarted);
}

/// Produce `value` to `events` keyed by `account`, as Debezium's Java producer partitions it.
async fn produce(brokers: &str, account: i64, value: &str) {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("partitioner", "murmur2_random")
        .create()
        .unwrap();
    let key = account.to_string();
    producer
        .send(
            FutureRecord::to("events").key(&key).payload(value),
            Duration::from_secs(10),
        )
        .await
        .map_err(|(e, _)| e)
        .unwrap();
}

#[tokio::test]
async fn a_rewritten_version_is_repaired_and_the_report_is_right() {
    let (mut cl, s3) = tokio::join!(support::start(), minio(&["recon"]));
    let good = v2();
    at(&cl.client, "2027-01-04T10:00").await;
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(open_account(&mut cl.client, &good).await);
    }
    for (id, amount) in ids.iter().zip([dec!(100), dec!(200), dec!(300)]) {
        deposit(&mut cl.client, &good, *id, amount, D1).await;
    }
    published(&cl).await;
    let os = s3.store("recon");
    let mut r = start(&cl, os.clone()).await;
    let marks = watermarks(&cl.brokers);
    step(&mut r, |r| read_to(r, &marks)).await;

    // a copy of A's last event, a deposit, with another amount
    let a = ids[0];
    let last: String = cl
        .client
        .query_one(
            "SELECT payload FROM test.outbox WHERE account_id = $1 ORDER BY id DESC LIMIT 1",
            &[&a],
        )
        .await
        .unwrap()
        .get(0);
    let mut copy: Value = serde_json::from_str(&last).unwrap();
    assert_eq!(copy["event_type"], "deposited");
    copy["amount"] = "999".into();
    produce(&cl.brokers, a, &copy.to_string()).await;
    step(&mut r, |r| r.repairs == 1).await;

    at(&cl.client, "2027-01-05T00:10").await;
    sweep(&mut cl.client, &good, &ids).await;
    published(&cl).await;
    step(&mut r, |r| reported(r) == Some(D1)).await;
    r.settle().await.unwrap();
    assert_eq!(r.repairs, 1);
    let v = day_end(&reports(os.as_ref()).await, D1).unwrap();
    assert_eq!(v["ledger_breaks"], serde_json::json!([]), "{v}");
    assert_eq!(v["balanced"], true, "{v}");
    assert_eq!(v["accounts"]["repaired"], serde_json::json!([a]));
    assert_eq!(report_lines(&v), ledger_lines(&cl.client, D1).await);
}
