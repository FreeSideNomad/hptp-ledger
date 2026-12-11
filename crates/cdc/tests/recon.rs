//! Recon by query end to end (plan 9b): the ledger in PostgreSQL, the read store in
//! MongoDB and the GL with its own database, each consumer handed the ledger's events from
//! `test.outbox` in order by its own handler (`readstore::handler::Handler`,
//! `gl::state::State`), and recon's pass reading all three. Recon reads no Kafka, so Kafka and
//! Debezium are not started: the tests decide which events each consumer has seen. The buckets
//! are in memory.
use async_trait::async_trait;
use futures::TryStreamExt;
use futures::stream::BoxStream;
use gl::held::Held as GlHeld;
use gl::rules::Rules;
use gl::state::{LedgerClient, State};
use jiff::Timestamp;
use jiff::civil::{Date, date};
use ledger::clock::Clock;
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use mongodb::bson::{Document, doc};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use readstore::handler::{Handler, Outcome};
use readstore::store::{AccountDoc, PositionsAsOf, ReadStore};
use recon::config::RunConfig;
use recon::error::ReconError;
use recon::ledger::Products;
use recon::objects::Object;
use recon::pass::{
    Cause, Held, ManualClock, Pass, PassOutcome, ReadstoreStep, Settings, Sources, Step,
};
use recon::store::Store;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::mongo::Mongo;
use testcontainers_modules::postgres::Postgres;
use tokio::sync::watch;
use tokio_postgres::Client;
use transaction_rules::{AccountType, AccountTypeRuntime};
use uuid::Uuid;

const T: i32 = 1;
/// A second transit, for an error confined to it.
const T2: i32 = 2;
const TIME_ZONE: &str = "America/Toronto";
const D: Date = date(2027, 1, 4);
const D1: Date = date(2027, 1, 5);

fn root() -> PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn v2() -> AccountTypeRuntime {
    ledger::product::load(&root().join("products/everyday_savings.v2.json")).unwrap()
}

/// Version 2 whose accrual divides by zero while the balance is over 900,000.00: the day-end
/// of such an account fails. Same version and shape, so `v2()` is the operator's fix.
fn broken_v2() -> AccountTypeRuntime {
    let json = std::fs::read_to_string(root().join("products/everyday_savings.v2.json")).unwrap();
    let mut p: Value = serde_json::from_str(&json).unwrap();
    for s in p["scheduled_transactions"].as_array_mut().unwrap() {
        if s["transaction_type"] == "accrual" {
            let e = s["amount_expression"].as_str().unwrap().to_string();
            s["amount_expression"] = format!("{e} / (account.balance > 900000 ? 0 : 1)").into();
        }
    }
    AccountTypeRuntime::new(serde_json::from_value::<AccountType>(p).unwrap()).unwrap()
}

fn rules_path() -> PathBuf {
    root().join("products/gl-rules.json")
}

fn path(o: Object, day: Date) -> String {
    o.path(T, day)
}

/// Poll `check` every 100 ms for up to 60 s.
async fn eventually<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    for _ in 0..600 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("not within 60 s: {what}");
}

/// An in-memory bucket that counts its puts: a put not made is an object not rewritten.
#[derive(Debug, Default)]
struct Counting {
    inner: InMemory,
    puts: AtomicUsize,
}

impl Counting {
    fn puts(&self) -> usize {
        self.puts.load(Ordering::SeqCst)
    }
}

impl fmt::Display for Counting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Counting")
    }
}

#[async_trait]
impl ObjectStore for Counting {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.puts.fetch_add(1, Ordering::SeqCst);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

/// The ledger, the read store and the GL, each consumer fed by hand.
struct Env {
    /// The ledger, as its owner.
    client: Client,
    repair_url: String,
    mongo_uri: String,
    rt: AccountTypeRuntime,
    store: ReadStore,
    /// The read store's database, for raw commands.
    db: mongodb::Database,
    handler: Handler,
    /// The last `test.outbox` id handed to the read store.
    store_fed: i64,
    gl_db: Client,
    gl_ledger: LedgerClient,
    gl: State,
    /// The last `test.outbox` id handed to the GL.
    gl_fed: i64,
    gl_bucket: Arc<InMemory>,
    recon_bucket: Arc<Counting>,
    clock: ManualClock,
    _pg: ContainerAsync<Postgres>,
    _mongo: ContainerAsync<Mongo>,
}

async fn start() -> Env {
    let (pg, mongo) = tokio::join!(
        Postgres::default()
            .with_tag("17-alpine")
            .with_cmd(["postgres", "-c", "fsync=off"])
            .start(),
        Mongo::default().with_tag("7.0").start()
    );
    let (pg, mongo) = (pg.unwrap(), mongo.unwrap());
    let port = pg.get_host_port_ipv4(5432).await.unwrap();
    let server = format!("postgres://postgres:postgres@127.0.0.1:{port}");
    let mut client = ledger::db::connect(&format!("{server}/postgres"))
        .await
        .unwrap();
    ledger::db::migrate(&mut client).await.unwrap();
    ledger::testing::capture_outbox(&client).await.unwrap();
    client
        .batch_execute(
            "CREATE ROLE ledger_repair LOGIN PASSWORD 'repair';
             GRANT SELECT ON account, ledger_entry TO ledger_repair;",
        )
        .await
        .unwrap();
    // on its own: not in a transaction block
    client.batch_execute("CREATE DATABASE gl").await.unwrap();
    open::create_transit(&client, T, TIME_ZONE).await.unwrap();
    let repair_url = format!("postgres://ledger_repair:repair@127.0.0.1:{port}/postgres");

    let mut gl_db = ledger::db::connect(&format!("{server}/gl")).await.unwrap();
    gl::store::migrate(&mut gl_db).await.unwrap();
    let mut gl = State::new(
        GlHeld::new(gl::store::load(&gl_db).await.unwrap(), None),
        Rules::load(&rules_path()).unwrap(),
    );
    gl.pass_barrier();
    let rt = v2();
    let gl_ledger = LedgerClient {
        client: ledger::db::connect(&repair_url).await.unwrap(),
        product: rt.product().clone(),
    };

    let mongo_uri = format!(
        "mongodb://127.0.0.1:{}",
        mongo.get_host_port_ipv4(27017).await.unwrap()
    );
    let m = mongodb::Client::with_uri_str(&mongo_uri).await.unwrap();
    let db = m.database("readstore");
    let store = ReadStore::new(m, "readstore").await.unwrap();
    let handler = Handler::new(store.clone(), &repair_url, rt.product().clone())
        .await
        .unwrap();
    Env {
        client,
        repair_url,
        mongo_uri,
        rt,
        store,
        db,
        handler,
        store_fed: 0,
        gl_db,
        gl_ledger,
        gl,
        gl_fed: 0,
        gl_bucket: Arc::new(InMemory::new()),
        recon_bucket: Arc::new(Counting::default()),
        clock: ManualClock::default(),
        _pg: pg,
        _mongo: mongo,
    }
}

impl Env {
    /// Set the ledger's simulated clock to `local` (`YYYY-MM-DDTHH:MM`) in Toronto.
    async fn at(&self, local: &str) {
        let instant = format!("{local}:00[{TIME_ZONE}]")
            .parse::<jiff::ZonedDateTime>()
            .unwrap()
            .timestamp();
        ledger::clock::set(&self.client, instant).await.unwrap();
    }

    async fn open(&mut self) -> i64 {
        self.open_in(T).await
    }

    async fn open_in(&mut self, transit: i32) -> i64 {
        let cmd = OpenAccount {
            txn_id: Uuid::now_v7(),
            transit_id: transit,
        };
        open::open_account(
            &mut self.client,
            &self.rt,
            Clock::Simulated,
            &cmd,
            Stamps::NONE,
        )
        .await
        .unwrap()
        .account_id
    }

    async fn post(&mut self, id: i64, kind: Kind, amount: Decimal, value: Date) {
        let cmd = Posting {
            txn_id: Uuid::now_v7(),
            account_id: id,
            kind,
            amount,
            value_date: value,
            accepted_on: None,
        };
        commands::post(
            &mut self.client,
            &self.rt,
            Clock::Simulated,
            &cmd,
            Stamps::NONE,
        )
        .await
        .unwrap();
    }

    /// Roll `ids` to the clock's date with `rt` (the sweep's work).
    async fn sweep(&mut self, rt: &AccountTypeRuntime, ids: &[i64]) {
        for id in ids {
            ledger::catch_up::catch_up(&mut self.client, rt, Clock::Simulated, *id)
                .await
                .unwrap();
        }
    }

    /// Day D in transit 1: A, B and C open, with deposits of `amounts` and a withdrawal from
    /// A; at midnight every account is rolled with `rt`.
    async fn day_d(&mut self, amounts: [Decimal; 3], rt: &AccountTypeRuntime) -> [i64; 3] {
        self.at("2027-01-04T10:00").await;
        let mut ids = [0; 3];
        for (i, amount) in amounts.into_iter().enumerate() {
            ids[i] = self.open().await;
            self.post(ids[i], Kind::Deposit, amount, D).await;
        }
        self.post(ids[0], Kind::Withdrawal, dec!(30), D).await;
        self.at("2027-01-05T00:10").await;
        self.sweep(rt, &ids).await;
        ids
    }

    /// The ledger's events after `after`: (outbox id, account, payload).
    async fn outbox_after(&self, after: i64) -> Vec<(i64, i64, String)> {
        self.client
            .query(
                "SELECT id, account_id, payload::text FROM test.outbox WHERE id > $1 ORDER BY id",
                &[&after],
            )
            .await
            .unwrap()
            .iter()
            .map(|r| (r.get(0), r.get(1), r.get(2)))
            .collect()
    }

    /// Hand the read store every new event but those `hold` picks, which are returned.
    async fn feed_store_but(&mut self, hold: impl Fn(i64, &str) -> bool) -> Vec<(i64, String)> {
        let mut held = Vec::new();
        for (id, account, payload) in self.outbox_after(self.store_fed).await {
            self.store_fed = id;
            if hold(account, &payload) {
                held.push((account, payload));
                continue;
            }
            self.deliver(&[(account, payload)]).await;
        }
        held
    }

    async fn feed_store(&mut self) {
        assert!(self.feed_store_but(|_, _| false).await.is_empty());
    }

    async fn deliver(&mut self, events: &[(i64, String)]) {
        let now = Timestamp::now();
        for (account, payload) in events {
            let o = self
                .handler
                .handle(&account.to_string(), payload.as_bytes(), now, now)
                .await
                .unwrap();
            assert_eq!(o, Outcome::Applied, "account {account}: {payload}");
        }
    }

    /// Hand the GL every new event, then let it write the days now complete.
    async fn feed_gl(&mut self) -> Vec<(i32, Date)> {
        let now = Timestamp::now();
        for (id, account, payload) in self.outbox_after(self.gl_fed).await {
            self.gl_fed = id;
            self.gl
                .handle(
                    &mut self.gl_ledger,
                    &account.to_string(),
                    payload.as_bytes(),
                    now,
                    now,
                )
                .await
                .unwrap();
        }
        self.gl.commit(&mut self.gl_db).await.unwrap();
        self.gl
            .write_days(&mut self.gl_db, self.gl_bucket.as_ref())
            .await
            .unwrap()
    }

    fn products(&self) -> Products {
        Products::new([self.rt.product().clone()])
    }

    /// A pass with no settle time, an overdue time of `overdue` on the env's clock, and chunks
    /// of two accounts.
    fn pass_with(&self, overdue: Duration) -> Pass {
        Pass::new(
            Sources {
                ledger_url: self.repair_url.clone(),
                products: self.products(),
                mongodb_uri: self.mongo_uri.clone(),
                mongodb_database: "readstore".into(),
                gl: self.gl_bucket.clone(),
                gl_rules: Rules::load(&rules_path()).unwrap(),
            },
            Settings {
                first_day: D,
                settle: Duration::ZERO,
                overdue,
                chunk: 2,
            },
            Store::new(self.recon_bucket.clone()),
            Arc::new(self.clock.clone()),
        )
        .unwrap()
    }

    fn pass(&self) -> Pass {
        self.pass_with(Duration::from_secs(3600))
    }

    fn run_config(&self) -> RunConfig {
        RunConfig {
            ledger_url: self.repair_url.clone(),
            products: self.products(),
            gl_rules: Rules::load(&rules_path()).unwrap(),
            first_day: D,
            recon: self.recon_bucket.clone(),
            gl: self.gl_bucket.clone(),
            mongodb_uri: self.mongo_uri.clone(),
            mongodb_database: "readstore".into(),
            every: Duration::from_secs(1),
            settle: Duration::ZERO,
            chunk: 2,
            overdue: Duration::from_secs(3600),
            archive: None,
            audit_after: jiff::SignedDuration::from_hours(1),
            metrics_addr: None,
            clock: Arc::new(self.clock.clone()),
        }
    }

    async fn object(&self, o: Object, day: Date) -> Option<Value> {
        match self.recon_bucket.get(&Path::from(path(o, day))).await {
            Ok(g) => Some(serde_json::from_slice(&g.bytes().await.unwrap()).unwrap()),
            Err(object_store::Error::NotFound { .. }) => None,
            Err(e) => panic!("{e}"),
        }
    }

    /// Every object in the recon bucket, by path.
    async fn objects(&self) -> BTreeMap<String, Vec<u8>> {
        let metas: Vec<_> = self.recon_bucket.list(None).try_collect().await.unwrap();
        let mut out = BTreeMap::new();
        for m in metas {
            let b = self.recon_bucket.get(&m.location).await.unwrap();
            out.insert(m.location.to_string(), b.bytes().await.unwrap().to_vec());
        }
        out
    }

    fn mongo(&self) -> mongodb::Database {
        self.db.clone()
    }

    /// A read-store document of `transit` the ledger does not have: opened on and closed
    /// through D, so ready.
    async fn ghost(&self, id: i64, transit: i32) {
        let mut a = AccountDoc::new(id);
        a.progress.transit_id = Some(transit);
        a.progress.opened_on = Some(D);
        a.progress.closed_through = Some(D);
        a.progress.last = 1;
        a.positions_as_of = Some(PositionsAsOf {
            version: 1,
            day: Some(D.to_string()),
            late: Some(false),
        });
        self.store.commit(&a, 0).await.unwrap();
    }

    /// The ledger's postings of transit 1 booked on `day`: (posting_type, adjustment,
    /// value_date) → (count, sum).
    async fn ledger_lines(&self, day: Date) -> BTreeMap<(String, bool, String), (u64, Decimal)> {
        let p = self.rt.product();
        self.client
            .query(
                "SELECT e.txn_type, e.adjustment, e.value_date::text, count(*), sum(e.amount)
                 FROM ledger_entry e JOIN account a ON a.id = e.account_id
                 WHERE a.transit_id = $1 AND e.booking_date = $2::text::date
                 GROUP BY 1, 2, 3",
                &[&T, &day.to_string()],
            )
            .await
            .unwrap()
            .iter()
            .map(|r| {
                let t: i16 = r.get(0);
                let name = p.transaction_type_name(t as u16).unwrap().to_string();
                let n: i64 = r.get(3);
                let sum: Decimal = r.get(4);
                ((name, r.get(1), r.get(2)), (n as u64, sum.normalize()))
            })
            .collect()
    }
}

fn lines_of(v: &Value) -> BTreeMap<(String, bool, String), (u64, Decimal)> {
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
                    l["amount"].as_str().unwrap().parse::<Decimal>().unwrap(),
                ),
            )
        })
        .collect()
}

fn sorted(ids: &[i64]) -> Vec<i64> {
    let mut v = ids.to_vec();
    v.sort_unstable();
    v
}

fn written(out: &PassOutcome) -> BTreeSet<String> {
    out.written.iter().cloned().collect()
}

fn all_three(day: Date) -> BTreeSet<String> {
    Object::ALL.into_iter().map(|o| path(o, day)).collect()
}

fn held_by(out: &PassOutcome, cause: Cause) -> Vec<&Held> {
    out.held.iter().filter(|h| h.cause == cause).collect()
}

/// A readstore check with no finding.
fn clean_readstore(v: &Value) {
    assert_eq!(v["positions"], json!([]), "{v}");
    assert_eq!(v["postings"], json!([]), "{v}");
    assert_eq!(v["unknown_accounts"], json!([]), "{v}");
}

fn clean_gl(v: &Value) {
    for k in [
        "differences",
        "missing_accounts",
        "unknown_accounts",
        "damaged",
    ] {
        assert_eq!(v[k], json!([]), "{k}: {v}");
    }
    assert_eq!(v["rules_mismatch"], false, "{v}");
}

const AMOUNTS: [Decimal; 3] = [dec!(100), dec!(200), dec!(300)];

fn is_day_closed(account: i64) -> impl Fn(i64, &str) -> bool {
    move |a, p| a == account && p.contains("\"day_closed\"")
}

// 1
#[tokio::test]
async fn a_clean_day_writes_all_three_objects_with_the_ledgers_totals() {
    let mut env = start().await;
    let [a, b, c] = env.day_d(AMOUNTS, &v2()).await;
    // opened on D+1: it has a read-store document, and is not counted on D
    env.at("2027-01-05T10:00").await;
    let next_day = env.open().await;
    // a ready document of the transit, opened by D, that the ledger does not have
    let ghost = 900_000_001;
    env.ghost(ghost, T).await;
    // B's close of D held back from the read store: the first pass builds its cache and waits
    let held = env.feed_store_but(is_day_closed(b)).await;
    assert_eq!(held.len(), 1);
    assert_eq!(env.feed_gl().await, [(T, D)]);
    let mut pass = env.pass();
    let out = pass.pass().await.unwrap();
    assert_eq!(
        written(&out),
        BTreeSet::from([path(Object::DayEnd, D), path(Object::ChecksGl, D)])
    );
    let waiting = held_by(&out, Cause::ReadstorePending);
    assert_eq!(waiting.len(), 1, "{out:?}");
    assert_eq!((waiting[0].day, &waiting[0].accounts), (D, &vec![b]));

    // an account opened after the cache was built, then B's close
    let later = env.open().await;
    env.feed_store().await;
    env.deliver(&held).await;
    let out = pass.pass().await.unwrap();
    assert_eq!(
        written(&out),
        BTreeSet::from([path(Object::ChecksReadstore, D)])
    );
    assert!(out.held.is_empty(), "{out:?}");

    let day_end = env.object(Object::DayEnd, D).await.unwrap();
    assert_eq!(day_end["accounts"]["counted"], 3);
    assert_eq!(lines_of(&day_end), env.ledger_lines(D).await);
    let totals: Decimal = day_end["totals"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["amount"].as_str().unwrap().parse::<Decimal>().unwrap())
        .sum();
    let ledger_total: Decimal = env.ledger_lines(D).await.values().map(|v| v.1).sum();
    assert_eq!(totals, ledger_total);
    let rs = env.object(Object::ChecksReadstore, D).await.unwrap();
    assert_eq!(rs["positions"], json!([]), "{rs}");
    assert_eq!(rs["postings"], json!([]), "{rs}");
    assert_eq!(rs["unknown_accounts"], json!([ghost]), "{rs}");
    assert_eq!(rs["compared"], 3, "{rs}");
    assert_eq!(rs["not_comparable"], json!([]), "{rs}");
    let gl = env.object(Object::ChecksGl, D).await.unwrap();
    clean_gl(&gl);
    // both later accounts have documents of transit 1 opened on D+1, in the ledger: neither is
    // unknown nor counted
    for id in [next_day, later] {
        let doc = env.store.account(id).await.unwrap().expect("a document");
        assert_eq!(doc.progress.opened_on, Some(D1));
        assert!(![a, b, c].contains(&id));
    }
    // nothing more is due
    assert_eq!(pass.pass().await.unwrap(), PassOutcome::default());
}

// 1b
#[tokio::test]
async fn a_document_opened_by_the_day_that_the_ledger_opened_later_is_unknown() {
    let mut env = start().await;
    env.day_d(AMOUNTS, &v2()).await;
    env.feed_store().await;
    env.feed_gl().await;
    let mut pass = env.pass();
    pass.list().await.unwrap();
    assert_eq!(pass.due_days(T).await.unwrap().due, [D]);
    // the ledger of D is read and cached
    assert!(matches!(
        pass.day_end_step(T, D).await.unwrap(),
        Step::Written(_)
    ));
    // then two accounts open on D+1; the store records the first as opened on D
    env.at("2027-01-05T10:00").await;
    let wrong = env.open().await;
    let right = env.open().await;
    env.feed_store().await;
    env.mongo()
        .collection::<Document>("accounts")
        .update_one(
            doc! { "_id": wrong },
            doc! { "$set": {
                "progress.opened_on": D.to_string(),
                "progress.closed_through": D.to_string(),
            } },
        )
        .await
        .unwrap();
    let ReadstoreStep::Compared(compared) = pass.readstore_step(T, D).await.unwrap() else {
        panic!("compared")
    };
    // the ledger has it, opened after D: unknown on D; the other is not D's at all
    assert_eq!(compared.check.unknown_accounts, vec![wrong]);
    assert!(!compared.check.unknown_accounts.contains(&right));
}

// 2
#[tokio::test]
async fn a_lost_posting_is_one_postings_finding_and_clean_after_the_repair() {
    let mut env = start().await;
    let [a, ..] = env.day_d(AMOUNTS, &v2()).await;
    env.feed_store().await;
    env.feed_gl().await;
    let deleted = env
        .mongo()
        .collection::<Document>("postings")
        .delete_one(
            doc! { "account_id": a, "booking_date": D.to_string(), "posting_type": "deposit" },
        )
        .await
        .unwrap()
        .deleted_count;
    assert_eq!(deleted, 1);
    let mut pass = env.pass();
    let out = pass.pass().await.unwrap();
    assert_eq!(written(&out), all_three(D));
    let rs = env.object(Object::ChecksReadstore, D).await.unwrap();
    assert_eq!(
        rs["postings"],
        json!([{ "account_id": a, "posting_type": "deposit", "adjustment": false,
                 "count": 1, "amount": "100", "store_count": 0, "store_amount": "0" }]),
        "{rs}"
    );
    assert_eq!(rs["positions"], json!([]), "{rs}");

    readstore::repair::mark(&env.store, a, D).await.unwrap();
    let done = env.handler.retry_due(Timestamp::now()).await.unwrap();
    assert!(
        matches!(done[..], [(id, Outcome::Repaired { .. })] if id == a),
        "{done:?}"
    );
    let c = recon::check(&env.run_config(), T, D, None).await.unwrap();
    assert!(c.clean(), "{c:?}");
    // A's positions now come from the repair's snapshot, which has no day: not compared
    let rs_now = c.readstore.unwrap();
    assert_eq!((rs_now.compared, rs_now.not_comparable), (2, vec![a]));
    let one = recon::check(&env.run_config(), T, D, Some(a))
        .await
        .unwrap();
    assert!(one.clean(), "{one:?}");
    assert_eq!(one.day_end.accounts.counted, 1);
    assert_eq!(one.readstore.unwrap().not_comparable, vec![a]);
    // the written object does not change
    assert_eq!(env.object(Object::ChecksReadstore, D).await.unwrap(), rs);
}

// 3
#[tokio::test]
async fn a_tampered_position_is_one_position_finding() {
    let mut env = start().await;
    let [a, ..] = env.day_d(AMOUNTS, &v2()).await;
    env.feed_store().await;
    env.feed_gl().await;
    let doc = env.store.account(a).await.unwrap().unwrap();
    let as_of = doc.positions_as_of.unwrap();
    assert_eq!(
        (as_of.day.as_deref(), as_of.late),
        (Some("2027-01-04"), Some(false))
    );
    let wrong = readstore::store::to_decimal128(dec!(999)).unwrap();
    env.mongo()
        .collection::<Document>("accounts")
        .update_one(
            doc! { "_id": a },
            doc! { "$set": { "positions.balance": wrong } },
        )
        .await
        .unwrap();
    let out = env.pass().pass().await.unwrap();
    assert_eq!(written(&out), all_three(D));
    let rs = env.object(Object::ChecksReadstore, D).await.unwrap();
    let positions = rs["positions"].as_array().unwrap();
    assert_eq!(positions.len(), 1, "{rs}");
    assert_eq!(positions[0]["account_id"], a);
    assert_eq!(positions[0]["position"], "balance");
    assert_eq!(positions[0]["as_of"], "2027-01-04");
    assert_eq!(positions[0]["store"], "999");
    assert_ne!(positions[0]["ledger"], "999");
    assert_eq!(rs["postings"], json!([]), "{rs}");
}

// 4
#[tokio::test]
async fn a_document_whose_x_moves_before_confirmation_makes_the_object_wait() {
    let mut env = start().await;
    let [a, ..] = env.day_d(AMOUNTS, &v2()).await;
    env.feed_store().await;
    env.feed_gl().await;
    let postings = env.mongo().collection::<Document>("postings");
    let filter = doc! { "account_id": a, "booking_date": D.to_string(), "posting_type": "deposit" };
    let lost = postings.find_one(filter.clone()).await.unwrap().unwrap();
    postings.delete_one(filter).await.unwrap();

    let mut pass = env.pass();
    pass.list().await.unwrap();
    let due = pass.due_days(T).await.unwrap();
    assert_eq!(due.due, [D]);
    assert!(matches!(
        pass.day_end_step(T, D).await.unwrap(),
        Step::Written(_)
    ));
    let ReadstoreStep::Compared(compared) = pass.readstore_step(T, D).await.unwrap() else {
        panic!("compared")
    };
    assert_eq!(compared.flagged, BTreeSet::from([a]));
    assert_eq!(compared.check.postings.len(), 1);

    // between the bulk read and the confirmation, the document's X moves: the object waits
    let accounts = env.mongo().collection::<Document>("accounts");
    let moved = |late: bool| {
        doc! { "$set": { "positions_as_of.late": late }, "$inc": { "rev": 1 } }
    };
    accounts
        .update_one(doc! { "_id": a }, moved(true))
        .await
        .unwrap();
    match pass.confirm(&compared).await.unwrap() {
        Step::Held(h) => {
            assert_eq!(
                (h.cause, h.day, h.accounts),
                (Cause::ReadstorePending, D, vec![a])
            )
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(env.object(Object::ChecksReadstore, D).await, None);

    // X back as compared, and the store puts the posting back: the finding is gone when
    // confirmed, and the object is written clean
    accounts
        .update_one(doc! { "_id": a }, moved(false))
        .await
        .unwrap();
    postings.insert_one(lost).await.unwrap();
    match pass.confirm(&compared).await.unwrap() {
        Step::Written(p) => assert_eq!(p, path(Object::ChecksReadstore, D)),
        other => panic!("{other:?}"),
    }
    clean_readstore(&env.object(Object::ChecksReadstore, D).await.unwrap());
}

// 4c
#[tokio::test]
async fn a_finding_still_there_after_an_unrelated_write_is_confirmed() {
    let mut env = start().await;
    let [a, ..] = env.day_d(AMOUNTS, &v2()).await;
    env.feed_store().await;
    env.feed_gl().await;
    env.mongo()
        .collection::<Document>("postings")
        .delete_one(
            doc! { "account_id": a, "booking_date": D.to_string(), "posting_type": "deposit" },
        )
        .await
        .unwrap();

    let mut pass = env.pass();
    pass.list().await.unwrap();
    assert_eq!(pass.due_days(T).await.unwrap().due, [D]);
    pass.day_end_step(T, D).await.unwrap();
    let ReadstoreStep::Compared(compared) = pass.readstore_step(T, D).await.unwrap() else {
        panic!("compared")
    };
    assert_eq!(compared.flagged, BTreeSet::from([a]));

    // an unrelated write moves the document on, its X unchanged, the posting still lost:
    // the finding is confirmed from the fresh reads and written
    env.mongo()
        .collection::<Document>("accounts")
        .update_one(doc! { "_id": a }, doc! { "$inc": { "rev": 1 } })
        .await
        .unwrap();
    match pass.confirm(&compared).await.unwrap() {
        Step::Written(p) => assert_eq!(p, path(Object::ChecksReadstore, D)),
        other => panic!("{other:?}"),
    }
    let rs = env.object(Object::ChecksReadstore, D).await.unwrap();
    let postings = rs["postings"].as_array().unwrap();
    assert_eq!(postings.len(), 1, "{rs}");
    assert_eq!(postings[0]["account_id"], a);
}

// 4b
#[tokio::test]
async fn a_document_diverged_before_confirmation_makes_the_object_wait() {
    let mut env = start().await;
    let [a, ..] = env.day_d(AMOUNTS, &v2()).await;
    env.feed_store().await;
    env.feed_gl().await;
    env.mongo()
        .collection::<Document>("postings")
        .delete_one(
            doc! { "account_id": a, "booking_date": D.to_string(), "posting_type": "deposit" },
        )
        .await
        .unwrap();

    let mut pass = env.pass();
    pass.list().await.unwrap();
    assert_eq!(pass.due_days(T).await.unwrap().due, [D]);
    pass.day_end_step(T, D).await.unwrap();
    let ReadstoreStep::Compared(compared) = pass.readstore_step(T, D).await.unwrap() else {
        panic!("compared")
    };
    assert_eq!(compared.flagged, BTreeSet::from([a]));

    // the document diverges, its rev unchanged: the finding is not confirmed
    let accounts = env.mongo().collection::<Document>("accounts");
    accounts
        .update_one(
            doc! { "_id": a },
            doc! { "$set": { "progress.diverged": { "version": 4_i64 } } },
        )
        .await
        .unwrap();
    match pass.confirm(&compared).await.unwrap() {
        Step::Held(h) => assert_eq!(
            (h.cause, h.day, h.accounts),
            (Cause::ReadstorePending, D, vec![a])
        ),
        other => panic!("{other:?}"),
    }
    assert_eq!(env.object(Object::ChecksReadstore, D).await, None);

    // no longer diverged: the lost posting is confirmed and written
    accounts
        .update_one(
            doc! { "_id": a },
            doc! { "$unset": { "progress.diverged": "" } },
        )
        .await
        .unwrap();
    let out = pass.pass().await.unwrap();
    assert!(
        written(&out).contains(&path(Object::ChecksReadstore, D)),
        "{out:?}"
    );
    let rs = env.object(Object::ChecksReadstore, D).await.unwrap();
    assert_eq!(rs["postings"].as_array().unwrap().len(), 1, "{rs}");
}

// 5
#[tokio::test]
async fn a_pending_account_is_the_only_document_read_again() {
    let mut env = start().await;
    let [_, b, _] = env.day_d(AMOUNTS, &v2()).await;
    let held = env.feed_store_but(is_day_closed(b)).await;
    env.feed_gl().await;
    let mut pass = env.pass();
    let out = pass.pass().await.unwrap();
    assert!(!written(&out).contains(&path(Object::ChecksReadstore, D)));
    assert_eq!(env.object(Object::ChecksReadstore, D).await, None);
    let waiting = held_by(&out, Cause::ReadstorePending);
    assert_eq!(waiting[0].accounts, vec![b], "{out:?}");

    env.deliver(&held).await;
    // MongoDB's profiler records every read of the second pass
    let db = env.mongo();
    db.run_command(doc! { "profile": 2 }).await.unwrap();
    let out = pass.pass().await.unwrap();
    db.run_command(doc! { "profile": 0 }).await.unwrap();
    assert_eq!(
        written(&out),
        BTreeSet::from([path(Object::ChecksReadstore, D)])
    );
    let reads: Vec<Document> = db
        .collection::<Document>("system.profile")
        .find(doc! { "ns": "readstore.accounts", "command.find": "accounts" })
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert!(!reads.is_empty());
    for r in &reads {
        let filter = r
            .get_document("command")
            .unwrap()
            .get_document("filter")
            .unwrap();
        assert_eq!(
            filter,
            &doc! { "_id": { "$in": [b] } },
            "only B is read again: {reads:?}"
        );
    }
    let rs = env.object(Object::ChecksReadstore, D).await.unwrap();
    clean_readstore(&rs);
    assert_eq!(rs["compared"], 3, "{rs}");
}

// 6
#[tokio::test]
async fn a_gl_that_is_not_running_holds_only_its_check() {
    let mut env = start().await;
    let ids = env.day_d(AMOUNTS, &v2()).await;
    env.feed_store().await;
    let mut pass = env.pass();
    let out = pass.pass().await.unwrap();
    assert_eq!(
        written(&out),
        BTreeSet::from([path(Object::DayEnd, D), path(Object::ChecksReadstore, D)])
    );
    let waiting = held_by(&out, Cause::GlManifest);
    assert_eq!(waiting.len(), 1, "{out:?}");
    assert_eq!(
        (waiting[0].day, waiting[0].accounts.clone()),
        (D, sorted(&ids))
    );
    assert_eq!(env.object(Object::ChecksGl, D).await, None);

    // the GL runs
    assert_eq!(env.feed_gl().await, [(T, D)]);
    let out = pass.pass().await.unwrap();
    assert_eq!(written(&out), BTreeSet::from([path(Object::ChecksGl, D)]));
    assert!(out.held.is_empty(), "{out:?}");
    clean_gl(&env.object(Object::ChecksGl, D).await.unwrap());
}

// 7
#[tokio::test]
async fn a_failed_day_end_holds_the_transit_day_until_the_ledger_repair() {
    let mut env = start().await;
    let [_, _, c] = env
        .day_d([dec!(100), dec!(200), dec!(950000)], &broken_v2())
        .await;
    env.feed_store().await;
    env.feed_gl().await;
    let mut pass = env.pass_with(Duration::from_secs(1));
    let out = pass.pass().await.unwrap();
    assert!(out.written.is_empty(), "{out:?}");
    assert_eq!(
        out.held,
        vec![Held {
            transit: T,
            day: D,
            cause: Cause::LedgerDayEnd,
            accounts: vec![c],
            detail: None,
        }]
    );
    assert!(out.overdue.is_empty());
    env.clock.advance(Duration::from_secs(1));
    let out = pass.pass().await.unwrap();
    assert_eq!(out.overdue, vec![(T, D, Cause::LedgerDayEnd)]);
    assert!(env.objects().await.is_empty());

    // the operator's fix: C rolls day D late
    env.at("2027-01-05T10:00").await;
    env.sweep(&v2(), &[c]).await;
    env.feed_store().await;
    env.feed_gl().await;
    let out = pass.pass().await.unwrap();
    assert_eq!(written(&out), all_three(D));
    assert!(out.held.is_empty(), "{out:?}");
    assert!(out.overdue.is_empty(), "{out:?}");
    let rs = env.object(Object::ChecksReadstore, D).await.unwrap();
    clean_readstore(&rs);
    // C's close of D was late: its positions are not compared
    assert_eq!(rs["not_comparable"], json!([c]), "{rs}");
    clean_gl(&env.object(Object::ChecksGl, D).await.unwrap());
}

/// The backends whose `application_name` is `name`.
async fn backends(c: &Client, name: &str) -> Vec<i32> {
    c.query(
        "SELECT pid FROM pg_stat_activity WHERE application_name = $1",
        &[&name],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| r.get(0))
    .collect()
}

// 8
#[tokio::test]
async fn one_recon_holds_the_lock_and_stops_when_it_is_lost() {
    let env = start().await;
    let (stop, stopped) = watch::channel(false);
    let first = tokio::spawn(recon::run(env.run_config(), stopped.clone()));
    eventually("the lock's connection is named hptp-recon", || async {
        !backends(&env.client, recon::lock::APPLICATION_NAME)
            .await
            .is_empty()
    })
    .await;
    assert_eq!(
        recon::run(env.run_config(), stopped.clone()).await,
        Err(ReconError::Busy)
    );
    let pids = backends(&env.client, "hptp-recon").await;
    assert_eq!(pids.len(), 1);
    env.client
        .execute("SELECT pg_terminate_backend($1)", &[&pids[0]])
        .await
        .unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(30), first)
        .await
        .expect("run stops within 30 s")
        .unwrap();
    assert!(matches!(ended, Err(ReconError::LockLost(_))), "{ended:?}");
    drop(stop);
}

/// `recon::run` until the day's three objects are written, then stopped.
async fn run_until(config: RunConfig, bucket: Arc<Counting>, day: Date) {
    let (stop, stopped) = watch::channel(false);
    let task = tokio::spawn(recon::run(config, stopped));
    eventually("the day's three objects", || async {
        let mut n = 0;
        for o in Object::ALL {
            if bucket.head(&Path::from(path(o, day))).await.is_ok() {
                n += 1;
            }
        }
        n == 3
    })
    .await;
    stop.send(true).unwrap();
    task.await.unwrap().unwrap();
}

// 9
#[tokio::test]
async fn a_restart_rewrites_nothing() {
    let (recorder, metrics) = telemetry::recorder(&[]);
    let _recording = ::metrics::set_default_local_recorder(&recorder);
    let mut env = start().await;
    let ids = env.day_d(AMOUNTS, &v2()).await;
    env.feed_store().await;
    env.feed_gl().await;
    run_until(env.run_config(), env.recon_bucket.clone(), D).await;
    let first = env.objects().await;
    assert_eq!(first.keys().cloned().collect::<BTreeSet<_>>(), all_three(D));
    assert_eq!(env.recon_bucket.puts(), 3);

    // the next day, after a restart: the ledger is read again, day D is not written again
    env.at("2027-01-06T00:10").await;
    env.sweep(&v2(), &ids).await;
    env.feed_store().await;
    env.feed_gl().await;
    run_until(env.run_config(), env.recon_bucket.clone(), D1).await;
    let second = env.objects().await;
    assert_eq!(second.len(), 6);
    // three puts for D+1, none for D: not even a put that the bucket refuses
    assert_eq!(env.recon_bucket.puts(), 6);
    for (k, v) in &first {
        assert_eq!(&second[k], v, "{k}");
    }
    let text = metrics.render();
    assert!(text.contains("hptp_recon_reports_total 2"), "{text}");
    assert!(text.contains("hptp_recon_checks_total 4"), "{text}");
    // a write of the same bytes is a replay
    let store = Store::new(env.recon_bucket.clone());
    let replay: Vec<(String, String)> = first
        .iter()
        .map(|(k, v)| (k.clone(), String::from_utf8(v.clone()).unwrap()))
        .collect();
    assert!(store.write_once(&replay).await.unwrap().is_empty());
    assert_eq!(env.objects().await, second);
    // and a fresh pass finds nothing to do, and puts nothing
    let puts = env.recon_bucket.puts();
    let out = env.pass().pass().await.unwrap();
    assert!(out.written.is_empty(), "{out:?}");
    assert_eq!(env.recon_bucket.puts(), puts);
}

// 9b
#[tokio::test]
async fn a_restart_after_day_end_and_checks_gl_reports_a_document_the_ledger_lacks() {
    let mut env = start().await;
    let [a, b, _] = env.day_d(AMOUNTS, &v2()).await;
    let held = env.feed_store_but(is_day_closed(b)).await;
    env.feed_gl().await;
    // a document of the transit, opened by D and not ready, that the ledger does not have
    let accounts = env.mongo().collection::<Document>("accounts");
    let mut stray = accounts.find_one(doc! { "_id": a }).await.unwrap().unwrap();
    let stray_id = 9_000_000_001_i64;
    stray.insert("_id", stray_id);
    accounts.insert_one(stray).await.unwrap();
    accounts
        .update_one(
            doc! { "_id": stray_id },
            doc! { "$set": {
                "progress.opened_on": D.to_string(),
                "progress.closed_through": "2027-01-03",
            } },
        )
        .await
        .unwrap();

    // day-end and checks-gl are written; B holds checks-readstore
    let out = env.pass().pass().await.unwrap();
    assert_eq!(
        written(&out),
        BTreeSet::from([path(Object::DayEnd, D), path(Object::ChecksGl, D)]),
        "{out:?}"
    );
    assert_eq!(held_by(&out, Cause::ReadstorePending)[0].accounts, vec![b]);

    // after a restart, with B delivered, the stray document does not hold the day
    env.deliver(&held).await;
    let out = env.pass().pass().await.unwrap();
    assert_eq!(
        written(&out),
        BTreeSet::from([path(Object::ChecksReadstore, D)]),
        "{out:?}"
    );
    let rs = env.object(Object::ChecksReadstore, D).await.unwrap();
    assert_eq!(rs["unknown_accounts"], json!([stray_id]), "{rs}");
}

// 10
#[tokio::test]
async fn a_rules_file_missing_a_kept_type_refuses_the_start() {
    let rules = std::fs::read_to_string(rules_path()).unwrap();
    let mut file: Value = serde_json::from_str(&rules).unwrap();
    file["rules"]
        .as_array_mut()
        .unwrap()
        .retain(|r| r["posting_type"] != "fee");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rules.json");
    std::fs::write(&path, file.to_string()).unwrap();
    let config = RunConfig {
        // never reached: the start checks come first
        ledger_url: "postgres://nobody@127.0.0.1:1/none".into(),
        products: Products::new([v2().product().clone()]),
        gl_rules: Rules::load(&path).unwrap(),
        first_day: D,
        recon: Arc::new(InMemory::new()),
        gl: Arc::new(InMemory::new()),
        mongodb_uri: "mongodb://127.0.0.1:1".into(),
        mongodb_database: "readstore".into(),
        every: Duration::from_secs(1),
        settle: Duration::ZERO,
        chunk: 10,
        overdue: Duration::from_secs(1),
        archive: None,
        audit_after: jiff::SignedDuration::from_hours(1),
        metrics_addr: None,
        clock: Arc::new(ManualClock::default()),
    };
    let (_stop, stopped) = watch::channel(false);
    match recon::run(config, stopped).await {
        Err(ReconError::Config(m)) => assert!(m.contains("fee"), "{m}"),
        other => panic!("{other:?}"),
    }
}

// 11
#[tokio::test]
async fn a_pass_works_on_one_due_day_per_transit_oldest_first() {
    let mut env = start().await;
    let ids = env.day_d(AMOUNTS, &v2()).await;
    env.at("2027-01-06T00:10").await;
    env.sweep(&v2(), &ids).await;
    env.feed_store().await;
    let gl_days: BTreeSet<(i32, Date)> = env.feed_gl().await.into_iter().collect();
    assert_eq!(gl_days, BTreeSet::from([(T, D), (T, D1)]));
    let mut pass = env.pass();
    let out = pass.pass().await.unwrap();
    assert_eq!(written(&out), all_three(D));
    assert!(out.held.is_empty(), "{out:?}");
    let out = pass.pass().await.unwrap();
    assert_eq!(written(&out), all_three(D1));
    assert_eq!(pass.pass().await.unwrap(), PassOutcome::default());
}

// 12
#[tokio::test]
async fn an_error_in_one_transit_holds_only_that_transit() {
    let mut env = start().await;
    open::create_transit(&env.client, T2, TIME_ZONE)
        .await
        .unwrap();
    env.at("2027-01-04T10:00").await;
    let other = env.open_in(T2).await;
    env.post(other, Kind::Deposit, dec!(50), D).await;
    env.day_d(AMOUNTS, &v2()).await;
    env.sweep(&v2(), &[other]).await;
    env.feed_store().await;
    let gl_days = env.feed_gl().await;
    assert!(
        gl_days.contains(&(T, D)) && gl_days.contains(&(T2, D)),
        "{gl_days:?}"
    );
    // a document of the second transit recon cannot read
    let accounts = env.mongo().collection::<Document>("accounts");
    accounts
        .insert_one(doc! {
            "_id": 900_000_002_i64,
            "rev": 1_i64,
            "progress": { "transit_id": T2, "opened_on": D.to_string() },
            "positions": { "balance": "not a decimal" },
        })
        .await
        .unwrap();

    let mut pass = env.pass();
    let out = pass.pass().await.unwrap();
    let mut expect = all_three(D);
    expect.insert(Object::DayEnd.path(T2, D));
    expect.insert(Object::ChecksGl.path(T2, D));
    assert_eq!(written(&out), expect);
    let errors = held_by(&out, Cause::Error);
    assert_eq!(errors.len(), 1, "{out:?}");
    assert_eq!((errors[0].transit, errors[0].day), (T2, D));
    assert!(errors[0].detail.is_some());
    assert_eq!(out.held.len(), 1, "{out:?}");

    // the document is fixed: the next pass finishes the second transit's day
    accounts
        .delete_one(doc! { "_id": 900_000_002_i64 })
        .await
        .unwrap();
    let out = pass.pass().await.unwrap();
    assert_eq!(
        written(&out),
        BTreeSet::from([Object::ChecksReadstore.path(T2, D)])
    );
    assert!(out.held.is_empty(), "{out:?}");
}

// 13
#[tokio::test]
async fn a_gl_day_recon_cannot_read_holds_only_its_check() {
    let mut env = start().await;
    env.day_d(AMOUNTS, &v2()).await;
    env.feed_store().await;
    assert_eq!(env.feed_gl().await, [(T, D)]);
    let manifest = Path::from(format!(
        "{}/{}",
        gl::files::prefix(T, D),
        gl::files::MANIFEST
    ));
    let good = env
        .gl_bucket
        .get(&manifest)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    env.gl_bucket
        .put(&manifest, PutPayload::from("not a manifest"))
        .await
        .unwrap();

    let mut pass = env.pass();
    let out = pass.pass().await.unwrap();
    assert_eq!(
        written(&out),
        BTreeSet::from([path(Object::DayEnd, D), path(Object::ChecksReadstore, D)])
    );
    assert_eq!(out.held.len(), 1, "{out:?}");
    assert_eq!(
        (out.held[0].transit, out.held[0].day, out.held[0].cause),
        (T, D, Cause::Error)
    );
    assert!(
        out.held[0]
            .detail
            .as_deref()
            .is_some_and(|m| m.contains("GL manifest")),
        "{out:?}"
    );
    assert_eq!(env.object(Object::ChecksGl, D).await, None);

    // the GL's manifest is put back: the next pass writes the check
    env.gl_bucket
        .put(&manifest, PutPayload::from(good))
        .await
        .unwrap();
    let out = pass.pass().await.unwrap();
    assert_eq!(written(&out), BTreeSet::from([path(Object::ChecksGl, D)]));
    clean_gl(&env.object(Object::ChecksGl, D).await.unwrap());
}
