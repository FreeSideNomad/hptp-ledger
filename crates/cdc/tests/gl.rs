//! The GL consumer end to end (plan 8, Task 5): the ledger, Debezium and Kafka in containers,
//! and `hptp-gl`'s loop. One cluster for every case, each case in a transit, a GL database and a
//! consumer group of its own (four sessions share Docker); MinIO in the first case only.
mod support;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Decimal128Type;
use gl::GlError;
use gl::config::Config;
use gl::consumer::{self, Gl};
use gl::files::{self, MANIFEST, TOTALS};
use gl::held::Held;
use gl::rules::Rules;
use gl::state::{Io, LedgerClient, Outcome, State};
use gl::store;
use jiff::civil::Date;
use jiff::{SignedDuration, Timestamp};
use ledger::clock::Clock;
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use object_store::aws::AmazonS3Builder;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rust_decimal::Decimal;
use serde_json::json;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;
use support::{Cluster, TIME_ZONE};
use testcontainers::core::{ExecCommand, IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio_postgres::Client;
use transaction_rules::{AccountType, AccountTypeRuntime};
use uuid::Uuid;

const PRODUCT: &str = "everyday_savings";

fn product_path(v: u32) -> PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(format!("../../products/everyday_savings.v{v}.json"))
}

fn runtime() -> AccountTypeRuntime {
    ledger::product::load(&product_path(2)).unwrap()
}

fn product(v: u32) -> AccountType {
    ledger::product::load(&product_path(v))
        .unwrap()
        .product()
        .clone()
}

fn d(s: &str) -> Date {
    s.parse().unwrap()
}

/// The rules file: every posting type of the product mapped, `fee` left out if `without_fee`.
fn rules_file(without_fee: bool) -> PathBuf {
    let types = [
        ("deposit", "cash", "customer_deposits"),
        ("withdrawal", "customer_deposits", "cash"),
        ("accrual", "interest_expense", "interest_payable"),
        ("capitalise", "interest_payable", "customer_deposits"),
        ("withholding_tax", "customer_deposits", "tax_payable"),
        ("fee", "customer_deposits", "fee_income"),
        ("fee_waived", "fee_waived_memo", "fee_waived_contra"),
    ];
    let rules: Vec<_> = types
        .iter()
        .filter(|(t, ..)| !(without_fee && *t == "fee"))
        .map(|(t, dr, cr)| {
            json!({ "product": PRODUCT, "posting_type": t, "effective_from": "2020-01-01",
                    "debit": dr, "credit": cr })
        })
        .collect();
    let dir = std::env::temp_dir().join(format!("gl-e2e-{}", Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("rules.json");
    std::fs::write(&path, json!({ "rules": rules }).to_string()).unwrap();
    path
}

/// Set the ledger's simulated clock to `local` (`YYYY-MM-DDTHH:MM`) in the transits' zone.
async fn at(c: &Client, local: &str) {
    let instant = format!("{local}:00[{TIME_ZONE}]")
        .parse::<jiff::ZonedDateTime>()
        .unwrap()
        .timestamp();
    ledger::clock::set(c, instant).await.unwrap();
}

async fn open_in(cl: &mut Cluster, transit: i32) -> i64 {
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: transit,
    };
    open::open_account(
        &mut cl.client,
        &runtime(),
        Clock::Simulated,
        &cmd,
        Stamps::NONE,
    )
    .await
    .unwrap()
    .account_id
}

async fn post(cl: &mut Cluster, account_id: i64, kind: Kind, amount: Decimal, value: &str) {
    let cmd = Posting {
        txn_id: Uuid::now_v7(),
        account_id,
        kind,
        amount,
        value_date: d(value),
        accepted_on: None,
    };
    // a command's stamps as the api and a worker set them: accepted, then handled, a moment ago
    let now = Timestamp::now();
    let stamps = Stamps {
        accepted_at: Some(now - SignedDuration::from_millis(40)),
        handled_at: Some(now - SignedDuration::from_millis(10)),
    };
    commands::post(&mut cl.client, &runtime(), Clock::Simulated, &cmd, stamps)
        .await
        .unwrap();
}

/// The ids ascending, as the manifest lists them.
fn sorted(ids: &[i64]) -> Vec<i64> {
    let mut v = ids.to_vec();
    v.sort_unstable();
    v
}

/// Roll `accounts` to the clock's date (the sweep's work): each closes its days.
async fn roll(cl: &mut Cluster, accounts: &[i64]) {
    for id in accounts {
        ledger::catch_up::catch_up(&mut cl.client, &runtime(), Clock::Simulated, *id)
            .await
            .unwrap();
    }
}

async fn version(c: &Client, account: i64) -> i64 {
    c.query_one("SELECT version FROM account WHERE id = $1", &[&account])
        .await
        .unwrap()
        .get(0)
}

/// The bytes the ledger wrote for `account`'s `version`.
async fn stored(c: &Client, account: i64, version: i64) -> String {
    c.query_one(
        "SELECT payload FROM test.outbox
         WHERE account_id = $1 AND (payload::jsonb->>'version')::bigint = $2",
        &[&account, &version],
    )
    .await
    .unwrap()
    .get(0)
}

/// The ledger's postings of `accounts`: (account, sequence, booking date, type, amount).
async fn postings(c: &Client, accounts: &[i64]) -> Vec<(i64, i64, Date, String, Decimal)> {
    let p = product(2);
    c.query(
        "SELECT account_id, sequence, booking_date::text, txn_type, amount FROM ledger_entry
         WHERE account_id = ANY($1) ORDER BY account_id, sequence",
        &[&accounts],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| {
        let t: i16 = r.get(3);
        (
            r.get(0),
            r.get(1),
            d(r.get(2)),
            p.transaction_type_name(t as u16).unwrap().to_string(),
            r.get(4),
        )
    })
    .collect()
}

/// The GL's journal for `accounts` on `day`, computed from the ledger's postings with the
/// rules: GL account → (debit, credit, legs).
async fn expected_totals(
    c: &Client,
    accounts: &[i64],
    day: Date,
    rules: &Rules,
) -> BTreeMap<String, (Decimal, Decimal, i64)> {
    let mut out: BTreeMap<String, (Decimal, Decimal, i64)> = BTreeMap::new();
    for (account_id, sequence, booked, posting_type, amount) in postings(c, accounts).await {
        if booked != day {
            continue;
        }
        let line = gl::line::Line {
            account_id,
            transit_id: 0,
            sequence,
            parent_sequence: None,
            booking_date: booked,
            value_date: booked,
            posting_type,
            adjustment: false,
            amount,
            txn_id: None,
        };
        let e = rules.entry(PRODUCT, &line).unwrap();
        let dr = out.entry(e.debit).or_default();
        dr.0 += e.gl_amount;
        dr.2 += 1;
        let cr = out.entry(e.credit).or_default();
        cr.1 += e.gl_amount;
        cr.2 += 1;
    }
    out
}

fn totals_of(bytes: bytes::Bytes) -> BTreeMap<String, (Decimal, Decimal, i64)> {
    let batches: Vec<RecordBatch> = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .unwrap()
        .build()
        .unwrap()
        .map(|b| b.unwrap())
        .collect();
    let mut out = BTreeMap::new();
    for b in batches {
        let names = b.column(0).as_string::<i32>();
        let money = |i: usize, row: usize| {
            Decimal::from_i128_with_scale(
                b.column(i).as_primitive::<Decimal128Type>().value(row),
                files::SCALE as u32,
            )
            .normalize()
        };
        let legs = b.column(3).as_primitive::<arrow_array::types::Int64Type>();
        for row in 0..b.num_rows() {
            out.insert(
                names.value(row).to_string(),
                (money(1, row), money(2, row), legs.value(row)),
            );
        }
    }
    out
}

async fn object(
    objects: &dyn ObjectStore,
    transit: i32,
    day: Date,
    name: &str,
) -> Option<bytes::Bytes> {
    let p = Path::from(format!("{}/{name}", files::prefix(transit, day)));
    match objects.get(&p).await {
        Ok(r) => Some(r.bytes().await.unwrap()),
        Err(object_store::Error::NotFound { .. }) => None,
        Err(e) => panic!("{e}"),
    }
}

async fn manifest(objects: &dyn ObjectStore, transit: i32, day: Date) -> Option<serde_json::Value> {
    object(objects, transit, day, MANIFEST)
        .await
        .map(|b| serde_json::from_slice(&b).unwrap())
}

/// Produce `value` to `events` keyed by `account`, as Debezium's Java producer would partition
/// it.
async fn produce(brokers: &str, account: i64, value: &[u8]) {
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

const MINIO_USER: &str = "minio";
const MINIO_PASSWORD: &str = "minio-secret";

/// MinIO with bucket `gl-days`.
async fn minio() -> (ContainerAsync<GenericImage>, Arc<dyn ObjectStore>) {
    let container = GenericImage::new("cgr.dev/chainguard/minio", "latest")
        .with_exposed_port(9000.tcp())
        .with_wait_for(WaitFor::message_on_stderr("API:"))
        .with_env_var("MINIO_ROOT_USER", MINIO_USER)
        .with_env_var("MINIO_ROOT_PASSWORD", MINIO_PASSWORD)
        .with_cmd(["server", "/tmp/data", "--address", ":9000"])
        .start()
        .await
        .expect("MinIO starts");
    let mut r = container
        .exec(ExecCommand::new([
            "sh".to_string(),
            "-c".to_string(),
            format!(
                "export HOME=/tmp; mc alias set local http://127.0.0.1:9000 {MINIO_USER} \
                 {MINIO_PASSWORD} && mc mb local/gl-days"
            ),
        ]))
        .await
        .expect("mc runs");
    let out = String::from_utf8_lossy(&r.stderr_to_vec().await.unwrap()).into_owned();
    assert_eq!(r.exit_code().await.unwrap(), Some(0), "mc mb: {out}");
    let port = container.get_host_port_ipv4(9000).await.unwrap();
    let s3 = AmazonS3Builder::new()
        .with_endpoint(format!("http://127.0.0.1:{port}"))
        .with_allow_http(true)
        .with_region("us-east-1")
        .with_bucket_name("gl-days")
        .with_access_key_id(MINIO_USER)
        .with_secret_access_key(MINIO_PASSWORD)
        .build()
        .unwrap();
    (container, Arc::new(s3))
}

/// The URL of GL database `gl_<name>`, beside the ledger's.
fn gl_db_url(cl: &Cluster, name: &str) -> String {
    let (server, _) = cl.db_url.rsplit_once('/').unwrap();
    format!("{server}/gl_{name}")
}

/// A GL of its own: database `gl_<name>` beside the ledger's, consumer group `name`.
struct Run {
    config: Config,
    io: Io<LedgerClient>,
}

async fn io(cl: &Cluster, config: &Config, objects: Arc<dyn ObjectStore>) -> Io<LedgerClient> {
    Io {
        gl: ledger::db::connect_with(&consumer::connection(&config.database_url).unwrap())
            .await
            .unwrap(),
        ledger: LedgerClient {
            client: ledger::db::connect_with(&consumer::connection(&cl.repair_url).unwrap())
                .await
                .unwrap(),
            product: product(2),
        },
        objects,
    }
}

impl Run {
    async fn new(cl: &Cluster, name: &str, objects: Arc<dyn ObjectStore>, batch: usize) -> Run {
        cl.client
            .batch_execute(&format!("CREATE DATABASE gl_{name}"))
            .await
            .unwrap();
        let config = Config {
            database_url: gl_db_url(cl, name),
            ledger_repair_url: cl.repair_url.clone(),
            product_path: product_path(2),
            brokers: cl.brokers.clone(),
            group: name.into(),
            rules_path: rules_file(false),
            bucket: "gl".into(),
            batch,
            first_day: None,
            metrics_addr: None,
        };
        let io = io(cl, &config, objects).await;
        Run { config, io }
    }

    async fn start(&mut self) -> Result<Gl, GlError> {
        consumer::start(
            &self.config,
            &mut self.io,
            &product(2),
            &AtomicBool::new(false),
        )
        .await
        .map(|gl| gl.expect("not stopped"))
    }

    /// Turn `gl` until `done` holds after a turn; panics after 120 s.
    async fn turn_until(
        &mut self,
        gl: &mut Gl,
        now: Timestamp,
        mut done: impl FnMut(&Gl, &consumer::Turn) -> bool,
    ) -> Vec<consumer::Turn> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
        let mut turns = Vec::new();
        loop {
            let t = gl.turn(&mut self.io, now).await.unwrap();
            let stop = done(gl, &t);
            turns.push(t);
            if stop {
                return turns;
            }
            assert!(tokio::time::Instant::now() < deadline, "not within 120 s");
        }
    }

    /// Turn until every one of `accounts` is held at the ledger's version.
    async fn catch_up(&mut self, gl: &mut Gl, cl: &Cluster, accounts: &[i64], now: Timestamp) {
        let mut want = Vec::new();
        for a in accounts {
            want.push((*a, version(&cl.client, *a).await));
        }
        self.turn_until(gl, now, |gl, _| {
            want.iter()
                .all(|(a, v)| gl.state.held.get(*a).is_some_and(|p| p.last == *v))
        })
        .await;
    }
}

fn now() -> Timestamp {
    "2027-03-01T12:00:00Z".parse().unwrap()
}

#[tokio::test]
async fn the_gl_end_to_end() {
    let mut cl = support::start().await;
    the_gl_writes_a_complete_day_that_matches_the_ledger(&mut cl).await;
    a_gap_is_repaired_and_the_day_still_matches(&mut cl).await;
    a_refused_read_keeps_the_account_diverged_and_others_flow(&mut cl).await;
    a_late_starter_writes_no_day_before_its_backlog_is_read(&mut cl).await;
    a_malformed_message_marks_its_account_and_the_retry_repairs_it(&mut cl).await;
    a_restart_adds_nothing_twice(&mut cl).await;
    the_gl_refuses_to_start_with_an_unmapped_posting_type(&mut cl).await;
    a_late_day_closed_holds_the_day(&mut cl).await;
}

/// Two accounts in transit 11, deposits and a withdrawal on 4 January, rolled: the GL writes
/// the day, its totals are the ledger's postings mapped with the rules, and the next day is not
/// written.
async fn the_gl_writes_a_complete_day_that_matches_the_ledger(cl: &mut Cluster) {
    const T: i32 = 11;
    ledger::open::create_transit(&cl.client, T, TIME_ZONE)
        .await
        .unwrap();
    let (_minio, s3) = minio().await;
    // this thread only: the test's runtime is current-thread, so the GL's loop records here
    let (recorder, metrics) = telemetry::recorder(&[]);
    let _recording = ::metrics::set_default_local_recorder(&recorder);
    at(&cl.client, "2027-01-04T10:00").await;
    let a = open_in(cl, T).await;
    let b = open_in(cl, T).await;
    post(cl, a, Kind::Deposit, Decimal::new(10000, 2), "2027-01-04").await;
    post(cl, b, Kind::Deposit, Decimal::new(5025, 2), "2027-01-04").await;
    post(cl, a, Kind::Withdrawal, Decimal::new(3000, 2), "2027-01-04").await;
    at(&cl.client, "2027-01-05T09:00").await;
    roll(cl, &[a, b]).await;

    let mut run = Run::new(cl, "complete", s3.clone(), 500).await;
    let mut gl = run.start().await.unwrap();
    run.catch_up(&mut gl, cl, &[a, b], now()).await;
    let day = d("2027-01-04");
    run.turn_until(&mut gl, now(), |gl, _| {
        gl.state.held.written_through(T) == Some(day)
    })
    .await;
    let m = manifest(&*s3, T, day).await.expect("the manifest");
    assert_eq!(m["accounts"], json!(sorted(&[a, b])));
    assert_eq!(m["accounts_failed"], json!([]));
    let rules = Rules::load(&run.config.rules_path).unwrap();
    let totals = totals_of(object(&*s3, T, day, TOTALS).await.unwrap());
    assert_eq!(
        totals,
        expected_totals(&cl.client, &[a, b], day, &rules).await
    );
    assert!(totals.contains_key("cash"));
    assert_eq!(m["debit"], m["credit"]);
    assert!(manifest(&*s3, T, d("2027-01-05")).await.is_none());

    // profiling: the stamped postings were consumed, so the five legs, the events counter and
    // each of the GL's stages have been recorded
    let text = metrics.render();
    assert!(
        counter(&text, "hptp_gl_events_total") >= 1.0,
        "no hptp_gl_events_total in\n{text}"
    );
    for leg in [
        "queue_wait",
        "ledger_to_kafka",
        "kafka_to_consumer",
        "receive_to_durable",
        "accept_to_applied",
    ] {
        assert!(
            stage_count(&text, "hptp_event_stage_seconds", leg) >= 1.0,
            "leg {leg} in\n{text}"
        );
    }
    for stage in ["wait", "gather", "apply", "store", "commit", "write_days"] {
        assert!(
            stage_count(&text, "hptp_gl_stage_seconds", stage) >= 1.0,
            "stage {stage} in\n{text}"
        );
        assert!(
            text.contains(&format!("hptp_gl_stage_seconds_bucket{{stage=\"{stage}\"")),
            "{stage} is not a histogram in\n{text}"
        );
    }
    assert!(telemetry::unexpected_label_values(&text).is_empty());
    // both of the GL's connections are named `gl`
    let named: i64 = cl
        .client
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'gl'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(named >= 1, "no connection named gl");
}

/// The value of the unlabelled counter `name` in rendered Prometheus text; 0 if it has none.
fn counter(text: &str, name: &str) -> f64 {
    text.lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or(0.0)
}

/// The `_count` of `family`'s histogram for `stage` in rendered Prometheus text.
fn stage_count(text: &str, family: &str, stage: &str) -> f64 {
    let prefix = format!("{family}_count{{stage=\"{stage}\"}} ");
    text.lines()
        .find_map(|l| l.strip_prefix(&prefix)?.parse().ok())
        .unwrap_or(0.0)
}

/// A gap: two deposits the GL has not read, and their last event handed to it directly. One
/// repair, from 0001-01-01 (nothing is written in transit 12); the lines held equal the
/// ledger's postings; after the roll the day is written and matches.
async fn a_gap_is_repaired_and_the_day_still_matches(cl: &mut Cluster) {
    const T: i32 = 12;
    ledger::open::create_transit(&cl.client, T, TIME_ZONE)
        .await
        .unwrap();
    at(&cl.client, "2027-01-11T10:00").await;
    let a = open_in(cl, T).await;
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut run = Run::new(cl, "gap", objects.clone(), 500).await;
    let mut gl = run.start().await.unwrap();
    run.catch_up(&mut gl, cl, &[a], now()).await;

    post(cl, a, Kind::Deposit, Decimal::new(100, 0), "2027-01-11").await;
    post(cl, a, Kind::Deposit, Decimal::new(7, 0), "2027-01-11").await;
    let v = version(&cl.client, a).await;
    let latest = stored(&cl.client, a, v).await;
    let out = gl
        .state
        .handle(
            &mut run.io.ledger,
            &a.to_string(),
            latest.as_bytes(),
            now(),
            now(),
        )
        .await
        .unwrap();
    assert_eq!(out, Outcome::Repaired { reads: 1 });
    gl.state.commit(&mut run.io.gl).await.unwrap();
    let held: Vec<(i64, i64)> = store::all_lines(&run.io.gl)
        .await
        .unwrap()
        .into_iter()
        .filter(|(acc, _)| *acc == a)
        .collect();
    let ledger: Vec<(i64, i64)> = postings(&cl.client, &[a])
        .await
        .into_iter()
        .map(|(acc, s, ..)| (acc, s))
        .collect();
    assert_eq!(held, ledger);
    assert_eq!(held.len(), 2);

    at(&cl.client, "2027-01-12T09:00").await;
    roll(cl, &[a]).await;
    let day = d("2027-01-11");
    run.turn_until(&mut gl, now(), |gl, _| {
        gl.state.held.written_through(T) == Some(day)
    })
    .await;
    let rules = Rules::load(&run.config.rules_path).unwrap();
    let totals = totals_of(object(&*objects, T, day, TOTALS).await.unwrap());
    assert_eq!(totals, expected_totals(&cl.client, &[a], day, &rules).await);
}

/// The GL's ledger reader given another product version: a gap on A fails its repair, A stays
/// diverged, B's events apply; with the right product the retry repairs A.
async fn a_refused_read_keeps_the_account_diverged_and_others_flow(cl: &mut Cluster) {
    const T: i32 = 13;
    ledger::open::create_transit(&cl.client, T, TIME_ZONE)
        .await
        .unwrap();
    at(&cl.client, "2027-01-18T10:00").await;
    let a = open_in(cl, T).await;
    let b = open_in(cl, T).await;
    let mut run = Run::new(cl, "refused", Arc::new(InMemory::new()), 500).await;
    let mut gl = run.start().await.unwrap();
    run.catch_up(&mut gl, cl, &[a, b], now()).await;

    run.io.ledger.product = product(1);
    post(cl, a, Kind::Deposit, Decimal::new(5, 0), "2027-01-18").await;
    post(cl, a, Kind::Deposit, Decimal::new(6, 0), "2027-01-18").await;
    let v = version(&cl.client, a).await;
    let latest = stored(&cl.client, a, v).await;
    let out = gl
        .state
        .handle(
            &mut run.io.ledger,
            &a.to_string(),
            latest.as_bytes(),
            now(),
            now(),
        )
        .await
        .unwrap();
    assert_eq!(out, Outcome::Failed { reads: 1 });
    gl.state.commit(&mut run.io.gl).await.unwrap();
    assert!(gl.state.held.get(a).unwrap().diverged.is_some());

    post(cl, b, Kind::Deposit, Decimal::new(9, 0), "2027-01-18").await;
    run.catch_up(&mut gl, cl, &[b], now()).await;
    assert!(gl.state.held.get(a).unwrap().diverged.is_some());

    run.io.ledger.product = product(2);
    let later = now() + SignedDuration::from_secs(61);
    run.catch_up(&mut gl, cl, &[a], later).await;
    assert!(gl.state.held.get(a).unwrap().diverged.is_none());
}

/// Accounts A and C of transit 14 on different partitions, both rolled past D. A GL started
/// afterwards, reading one message per turn, writes nothing until every partition is read to
/// its watermark; then D counts both.
async fn a_late_starter_writes_no_day_before_its_backlog_is_read(cl: &mut Cluster) {
    const T: i32 = 14;
    ledger::open::create_transit(&cl.client, T, TIME_ZONE)
        .await
        .unwrap();
    at(&cl.client, "2027-01-25T10:00").await;
    let mut accounts = Vec::new();
    let mut partitions = BTreeMap::new();
    while partitions.len() < 2 {
        let id = open_in(cl, T).await;
        let got = support::consume_until(&cl.brokers, "events", |r| {
            r.iter().any(|m| m.key == id.to_string())
        })
        .await;
        let p = got
            .iter()
            .find(|m| m.key == id.to_string())
            .unwrap()
            .partition;
        partitions.entry(p).or_insert(id);
        accounts.push(id);
    }
    for id in &accounts {
        post(cl, *id, Kind::Deposit, Decimal::new(1, 0), "2027-01-25").await;
    }
    at(&cl.client, "2027-01-26T09:00").await;
    roll(cl, &accounts).await;

    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut run = Run::new(cl, "late_starter", objects.clone(), 1).await;
    let mut gl = run.start().await.unwrap();
    let turns = run
        .turn_until(&mut gl, now(), |gl, _| gl.state.barrier_passed())
        .await;
    let before: Vec<_> = turns[..turns.len() - 1]
        .iter()
        .flat_map(|t| t.written.clone())
        .collect();
    assert!(before.is_empty(), "written before the barrier: {before:?}");
    let day = d("2027-01-25");
    run.turn_until(&mut gl, now(), |gl, _| {
        gl.state.held.written_through(T) == Some(day)
    })
    .await;
    let m = manifest(&*objects, T, day).await.unwrap();
    assert_eq!(m["accounts"], json!(sorted(&accounts)));
}

/// A message keyed by A that is not JSON: A is diverged and due now; the turn's retry repairs
/// it; its day is written once it rolls.
async fn a_malformed_message_marks_its_account_and_the_retry_repairs_it(cl: &mut Cluster) {
    const T: i32 = 15;
    ledger::open::create_transit(&cl.client, T, TIME_ZONE)
        .await
        .unwrap();
    at(&cl.client, "2027-02-01T10:00").await;
    let a = open_in(cl, T).await;
    post(cl, a, Kind::Deposit, Decimal::new(3, 0), "2027-02-01").await;
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut run = Run::new(cl, "malformed", objects.clone(), 500).await;
    let mut gl = run.start().await.unwrap();
    run.catch_up(&mut gl, cl, &[a], now()).await;

    produce(&cl.brokers, a, b"not json").await;
    let turns = run
        .turn_until(&mut gl, now(), |_, t| {
            t.outcomes.contains(&Outcome::Malformed)
        })
        .await;
    let last = turns.last().unwrap();
    assert!(
        last.retries.contains(&(a, Outcome::Repaired { reads: 1 })),
        "{last:?}"
    );
    assert!(gl.state.held.get(a).unwrap().diverged.is_none());

    at(&cl.client, "2027-02-02T09:00").await;
    roll(cl, &[a]).await;
    let day = d("2027-02-01");
    run.turn_until(&mut gl, now(), |gl, _| {
        gl.state.held.written_through(T) == Some(day)
    })
    .await;
    let booked = postings(&cl.client, &[a])
        .await
        .into_iter()
        .filter(|p| p.2 == day)
        .count();
    assert_eq!(manifest(&*objects, T, day).await.unwrap()["lines"], booked);
}

/// Run, stop, run again from the committed offsets, and once more with no offsets committed:
/// every event replayed is a duplicate, the lines are unchanged, the day written is the same.
async fn a_restart_adds_nothing_twice(cl: &mut Cluster) {
    const T: i32 = 16;
    ledger::open::create_transit(&cl.client, T, TIME_ZONE)
        .await
        .unwrap();
    at(&cl.client, "2027-02-08T10:00").await;
    let a = open_in(cl, T).await;
    post(cl, a, Kind::Deposit, Decimal::new(4, 0), "2027-02-08").await;
    at(&cl.client, "2027-02-09T09:00").await;
    roll(cl, &[a]).await;
    post(cl, a, Kind::Deposit, Decimal::new(8, 0), "2027-02-09").await;

    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut run = Run::new(cl, "restart", objects.clone(), 500).await;
    let mut gl = run.start().await.unwrap();
    run.catch_up(&mut gl, cl, &[a], now()).await;
    let day = d("2027-02-08");
    run.turn_until(&mut gl, now(), |gl, _| {
        gl.state.held.written_through(T) == Some(day)
    })
    .await;
    let lines = store::all_lines(&run.io.gl).await.unwrap();
    let first = manifest(&*objects, T, day).await.unwrap();
    assert_eq!(lines.iter().filter(|(acc, _)| *acc == a).count(), 1);
    drop(gl);

    for group in ["restart", "restart_uncommitted"] {
        // the old connection's session, and with it the lock, ends once it is dropped
        run.config.group = group.into();
        run.io = io(cl, &run.config, objects.clone()).await;
        let mut gl = loop {
            match run.start().await {
                Err(GlError::Busy) => tokio::time::sleep(Duration::from_millis(100)).await,
                other => break other.unwrap(),
            }
        };
        let turns = run
            .turn_until(&mut gl, now(), |gl, t| {
                gl.state.barrier_passed() && t.outcomes.is_empty()
            })
            .await;
        // nothing is applied twice; the earlier case's message that is not JSON is malformed
        // again, and the account's next event repairs it
        let replayed: Vec<&Outcome> = turns.iter().flat_map(|t| &t.outcomes).collect();
        assert!(
            replayed.iter().all(|o| matches!(
                o,
                Outcome::Duplicate | Outcome::Malformed | Outcome::Repaired { .. }
            )),
            "{group}: {replayed:?}"
        );
        if group == "restart_uncommitted" {
            assert!(replayed.len() > 10, "{group}: every event replayed");
        }
        assert_eq!(
            store::all_lines(&run.io.gl).await.unwrap(),
            lines,
            "{group}"
        );
        assert_eq!(manifest(&*objects, T, day).await.unwrap(), first, "{group}");
        assert_eq!(
            gl.state.held.get(a).unwrap().last,
            version(&cl.client, a).await
        );
    }
}

/// Addition 3: a rules file with no rule for `fee` refuses the start, naming it.
async fn the_gl_refuses_to_start_with_an_unmapped_posting_type(cl: &mut Cluster) {
    let mut run = Run::new(cl, "unmapped", Arc::new(InMemory::new()), 500).await;
    run.config.rules_path = rules_file(true);
    match run.start().await {
        Err(GlError::NoRule {
            product,
            posting_type,
            ..
        }) => assert_eq!((product.as_str(), posting_type.as_str()), (PRODUCT, "fee")),
        Err(e) => panic!("{e}"),
        Ok(_) => panic!("started"),
    }
}

/// Addition 4: B's `day_closed(D)` held back; three days of retries and writes later, D is not
/// written; once it arrives, D is written with both accounts.
async fn a_late_day_closed_holds_the_day(cl: &mut Cluster) {
    const T: i32 = 17;
    ledger::open::create_transit(&cl.client, T, TIME_ZONE)
        .await
        .unwrap();
    at(&cl.client, "2027-02-15T10:00").await;
    let a = open_in(cl, T).await;
    let b = open_in(cl, T).await;
    post(cl, a, Kind::Deposit, Decimal::new(2, 0), "2027-02-15").await;
    at(&cl.client, "2027-02-16T09:00").await;
    roll(cl, &[a, b]).await;
    let vb = version(&cl.client, b).await;
    let mut events = Vec::new();
    for (acc, v) in [(a, version(&cl.client, a).await), (b, vb)] {
        for n in 1..=v {
            events.push((acc, stored(&cl.client, acc, n).await));
        }
    }
    let (held_back, rest): (Vec<_>, Vec<_>) = events
        .into_iter()
        .partition(|(acc, e)| *acc == b && e.contains("\"day_closed\""));
    assert_eq!(held_back.len(), 1);

    cl.client
        .batch_execute("CREATE DATABASE gl_late_day")
        .await
        .unwrap();
    let mut db = ledger::db::connect(&gl_db_url(cl, "late_day"))
        .await
        .unwrap();
    store::migrate(&mut db).await.unwrap();
    let objects = InMemory::new();
    let mut ledger = LedgerClient {
        client: ledger::db::connect(&cl.repair_url).await.unwrap(),
        product: product(2),
    };
    let mut s = State::new(
        Held::new(store::load(&db).await.unwrap(), None),
        Rules::load(&rules_file(false)).unwrap(),
    );
    s.pass_barrier();
    for (acc, e) in &rest {
        let o = s
            .handle(&mut ledger, &acc.to_string(), e.as_bytes(), now(), now())
            .await
            .unwrap();
        assert_eq!(o, Outcome::Applied);
    }
    s.commit(&mut db).await.unwrap();
    let day = d("2027-02-15");
    for hours in [1, 24, 48, 72] {
        let later = now() + SignedDuration::from_hours(hours);
        s.new_turn();
        assert!(s.repair_due(&mut ledger, later).await.is_empty());
        assert!(s.write_days(&mut db, &objects).await.unwrap().is_empty());
        assert!(manifest(&objects, T, day).await.is_none());
    }
    let (acc, e) = &held_back[0];
    s.handle(&mut ledger, &acc.to_string(), e.as_bytes(), now(), now())
        .await
        .unwrap();
    s.commit(&mut db).await.unwrap();
    assert_eq!(s.write_days(&mut db, &objects).await.unwrap(), [(T, day)]);
    assert_eq!(
        manifest(&objects, T, day).await.unwrap()["accounts"],
        json!(sorted(&[a, b]))
    );
}
