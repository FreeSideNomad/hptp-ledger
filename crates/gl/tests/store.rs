//! The GL's store and writing a day (plan 8, Task 4), against PostgreSQL in a container. One
//! container for every case: four sessions share Docker.
use async_trait::async_trait;
use completeness::{AccountProgress, Event};
use futures::stream::BoxStream;
use gl::GlError;
use gl::files::{self, MANIFEST};
use gl::held::Held;
use gl::line::Line;
use gl::rules::Rules;
use gl::store::{self, Write, Writes};
use jiff::Timestamp;
use jiff::civil::Date;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use std::fmt;
use std::sync::Mutex;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use tokio_postgres::Client;

const T: i32 = 1;

fn day(n: i8) -> Date {
    Date::new(2027, 1, n).unwrap()
}

fn seen() -> Timestamp {
    "2027-01-10T10:00:00Z".parse().unwrap()
}

/// An in-memory store that records the order of puts and can refuse a put whose path ends with
/// `refuse` (a crash at that put).
#[derive(Debug, Default)]
struct Recording {
    inner: InMemory,
    puts: Mutex<Vec<String>>,
    refuse: Mutex<Option<&'static str>>,
}

impl fmt::Display for Recording {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Recording")
    }
}

impl Recording {
    fn puts(&self) -> Vec<String> {
        self.puts.lock().unwrap().clone()
    }

    fn refuse(&self, suffix: Option<&'static str>) {
        *self.refuse.lock().unwrap() = suffix;
    }

    async fn bytes(&self, transit: i32, d: Date, name: &str) -> Option<bytes::Bytes> {
        let p = Path::from(format!("{}/{name}", files::prefix(transit, d)));
        match self.inner.get(&p).await {
            Ok(r) => Some(r.bytes().await.unwrap()),
            Err(object_store::Error::NotFound { .. }) => None,
            Err(e) => panic!("{e}"),
        }
    }
}

#[async_trait]
impl ObjectStore for Recording {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        if let Some(s) = *self.refuse.lock().unwrap()
            && location.as_ref().ends_with(s)
        {
            return Err(object_store::Error::Generic {
                store: "Recording",
                source: "refused".into(),
            });
        }
        self.puts.lock().unwrap().push(location.to_string());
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

/// An account's progress built by applying parsed events with the library.
fn progress(id: i64, events: &[(&str, Date, Value)]) -> AccountProgress {
    let mut p = AccountProgress::new(id);
    for (t, booked, fields) in events {
        let mut m = json!({
            "event_id": "x", "event_type": t, "account_id": id, "transit_id": T,
            "version": p.last + 1, "booking_date": booked.to_string(),
            "recorded_at": "2027-01-10T10:00:00Z", "prev_hash": null,
        });
        m.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        p.apply(&Event::parse(m.to_string().as_bytes()).unwrap(), seen());
    }
    p
}

fn opened(on: Date) -> (&'static str, Date, Value) {
    (
        "account_opened",
        on,
        json!({ "product": "savings", "product_version": 2, "opened_on": on.to_string() }),
    )
}

fn closed(on: Date) -> (&'static str, Date, Value) {
    ("day_closed", on, json!({ "day": on.to_string() }))
}

fn line(account_id: i64, sequence: i64, booked: Date, amount: Decimal) -> Line {
    Line {
        account_id,
        transit_id: T,
        sequence,
        parent_sequence: None,
        booking_date: booked,
        value_date: booked,
        posting_type: "deposit".into(),
        adjustment: false,
        amount,
        txn_id: None,
    }
}

fn rules(debit: &str) -> Rules {
    let dir = std::env::temp_dir().join(format!("gl-store-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("rules.json");
    std::fs::write(
        &path,
        json!({ "rules": [{ "product": "savings", "posting_type": "deposit",
                            "effective_from": "2027-01-01", "debit": debit,
                            "credit": "deposits" }] })
        .to_string(),
    )
    .unwrap();
    Rules::load(&path).unwrap()
}

struct Pg {
    _container: ContainerAsync<Postgres>,
    port: u16,
}

impl Pg {
    async fn start() -> Pg {
        let container = Postgres::default()
            .with_tag("17-alpine")
            .with_cmd(["postgres", "-c", "fsync=off"])
            .start()
            .await
            .unwrap();
        let port = container.get_host_port_ipv4(5432).await.unwrap();
        Pg {
            _container: container,
            port,
        }
    }

    fn url(&self, db: &str) -> String {
        format!("postgres://postgres:postgres@127.0.0.1:{}/{db}", self.port)
    }

    /// A new, migrated database for one case.
    async fn fresh(&self, name: &str) -> Client {
        let admin = ledger::db::connect(&self.url("postgres")).await.unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {name}"))
            .await
            .unwrap();
        let mut c = ledger::db::connect(&self.url(name)).await.unwrap();
        store::migrate(&mut c).await.unwrap();
        c
    }
}

async fn held(c: &Client) -> Held {
    Held::new(store::load(c).await.unwrap(), None)
}

#[tokio::test]
async fn the_store_and_writing_a_day() {
    let pg = Pg::start().await;
    records_and_lines_survive_a_load(&pg).await;
    a_repair_replaces_lines_from_its_day(&pg).await;
    one_batch_applies_its_writes_in_order(&pg).await;
    a_batch_upserts_an_account_again_and_again(&pg).await;
    progress_records_are_compressed_with_lz4(&pg).await;
    writing_a_day_puts_the_manifest_last(&pg).await;
    a_missing_rule_writes_nothing(&pg).await;
    a_crash_after_the_manifest_never_changes_the_day(&pg).await;
    a_crash_before_the_manifest_writes_the_files_again(&pg).await;
    a_second_gl_is_busy(&pg).await;
}

async fn records_and_lines_survive_a_load(pg: &Pg) {
    let mut c = pg.fresh("load").await;
    let p = progress(7, &[opened(day(1)), closed(day(1))]);
    let mut w = Writes::default();
    w.push(Write::Upsert(p.clone()));
    w.push(Write::AddLines(vec![line(7, 1, day(2), dec!(10.5))]));
    store::commit(&mut c, &w).await.unwrap();
    store::written(&mut c, T, day(1)).await.unwrap();

    let h = held(&c).await;
    assert_eq!(h.get(7), Some(&p));
    let e = r#"{"event_id":"x","event_type":"day_closed","account_id":7,"transit_id":1,
        "version":3,"booking_date":"2027-01-02","recorded_at":"2027-01-10T10:00:00Z",
        "prev_hash":null,"day":"2027-01-02"}"#;
    let e = Event::parse(e.as_bytes()).unwrap();
    assert_eq!(h.get(7).unwrap().decide(&e), p.decide(&e));
    let t = &h.transits[&T];
    assert_eq!(
        (t.written_through, t.first_open, t.horizon),
        (Some(day(1)), Some(day(1)), Some(day(1)))
    );
    assert_eq!(
        store::lines(&c, T, day(2)).await.unwrap(),
        [line(7, 1, day(2), dec!(10.5))]
    );
}

async fn a_repair_replaces_lines_from_its_day(pg: &Pg) {
    let mut c = pg.fresh("repair").await;
    let mut w = Writes::default();
    w.push(Write::AddLines(vec![
        line(7, 1, day(1), dec!(1)),
        line(7, 2, day(2), dec!(2)),
        line(7, 3, day(3), dec!(3)),
    ]));
    store::commit(&mut c, &w).await.unwrap();
    let mut w = Writes::default();
    w.push(Write::DeleteLines {
        account: 7,
        from: day(2),
    });
    w.push(Write::AddLines(vec![
        line(7, 2, day(2), dec!(2)),
        line(7, 4, day(3), dec!(4)),
    ]));
    store::commit(&mut c, &w).await.unwrap();
    assert_eq!(
        store::all_lines(&c).await.unwrap(),
        [(7, 1), (7, 2), (7, 4)]
    );
}

async fn one_batch_applies_its_writes_in_order(pg: &Pg) {
    let mut c = pg.fresh("ordered").await;
    // a line added, then a repair of the account that deletes from before it and adds the
    // snapshot's lines, the same sequence among them
    let mut w = Writes::default();
    w.push(Write::AddLines(vec![line(7, 5, day(2), dec!(5))]));
    w.push(Write::DeleteLines {
        account: 7,
        from: day(1),
    });
    w.push(Write::AddLines(vec![
        line(7, 4, day(1), dec!(4)),
        line(7, 5, day(2), dec!(5)),
    ]));
    // a line added, then the account removed
    w.push(Write::Upsert(progress(8, &[opened(day(1))])));
    w.push(Write::AddLines(vec![line(8, 1, day(1), dec!(1))]));
    w.push(Write::Remove(8));
    store::commit(&mut c, &w).await.unwrap();
    assert_eq!(store::all_lines(&c).await.unwrap(), [(7, 4), (7, 5)]);
    assert!(store::load(&c).await.unwrap().records.is_empty());
}

/// gl-perf: a batch upserts one account many times (one per event) and its lines come one
/// event at a time; the last record wins, and a removal between upserts is kept in order.
async fn a_batch_upserts_an_account_again_and_again(pg: &Pg) {
    let mut c = pg.fresh("again").await;
    let first = progress(9, &[opened(day(1))]);
    let second = progress(9, &[opened(day(1)), closed(day(1))]);
    let mut w = Writes::default();
    w.push(Write::Upsert(first.clone()));
    w.push(Write::AddLines(vec![line(9, 1, day(1), dec!(1))]));
    w.push(Write::Upsert(second.clone()));
    w.push(Write::AddLines(vec![line(9, 2, day(2), dec!(2))]));
    w.push(Write::Upsert(progress(10, &[opened(day(1))])));
    w.push(Write::AddLines(vec![line(10, 1, day(1), dec!(1))]));
    w.push(Write::Upsert(second.clone()));
    // account 10 removed, then held again with a line of its own
    w.push(Write::Remove(10));
    w.push(Write::Upsert(first.clone()));
    w.push(Write::Upsert(progress(10, &[opened(day(2))])));
    w.push(Write::AddLines(vec![line(10, 3, day(2), dec!(3))]));
    store::commit(&mut c, &w).await.unwrap();
    let h = held(&c).await;
    assert_eq!(h.get(9), Some(&first));
    assert_eq!(h.get(10), Some(&progress(10, &[opened(day(2))])));
    assert_eq!(
        store::all_lines(&c).await.unwrap(),
        [(9, 1), (9, 2), (10, 3)]
    );
}

/// gl-perf: a record past ~2 KB is TOASTed on every upsert; lz4 compresses it several times
/// faster than PostgreSQL's default. The migration runs at every start, so twice is fine.
async fn progress_records_are_compressed_with_lz4(pg: &Pg) {
    let mut c = pg.fresh("lz4").await;
    store::migrate(&mut c).await.unwrap();
    let method: i8 = c
        .query_one(
            "SELECT attcompression FROM pg_attribute
             WHERE attrelid = 'gl.account'::regclass AND attname = 'progress'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(method as u8, b'l');
}

/// Account 7 opened and closed on day 1 with two deposits held, ready to write day 1.
async fn ready(pg: &Pg, name: &str) -> (Client, Held) {
    let mut c = pg.fresh(name).await;
    let mut w = Writes::default();
    w.push(Write::Upsert(progress(
        7,
        &[opened(day(1)), closed(day(1))],
    )));
    w.push(Write::AddLines(vec![
        line(7, 1, day(1), dec!(100)),
        line(7, 2, day(1), dec!(-5)),
    ]));
    store::commit(&mut c, &w).await.unwrap();
    let h = held(&c).await;
    assert_eq!(h.days_to_write(T), [day(1)]);
    (c, h)
}

async fn writing_a_day_puts_the_manifest_last(pg: &Pg) {
    // This test's thread only: everything here runs on it (a current-thread runtime).
    let (recorder, metrics) = telemetry::recorder(&[]);
    let _recording = ::metrics::set_default_local_recorder(&recorder);
    let (mut c, mut h) = ready(pg, "write").await;
    let objects = Recording::default();
    gl::write::day(&mut c, &objects, &rules("cash"), &mut h, T, day(1))
        .await
        .unwrap();
    let prefix = files::prefix(T, day(1));
    assert_eq!(
        objects.puts(),
        [files::DETAILS, files::ACCOUNTS, files::TOTALS, MANIFEST].map(|n| format!("{prefix}/{n}"))
    );
    let m: Value =
        serde_json::from_slice(&objects.bytes(T, day(1), MANIFEST).await.unwrap()).unwrap();
    assert_eq!(
        (m["lines"].clone(), m["accounts"].clone()),
        (json!(2), json!([7]))
    );
    assert!(store::all_lines(&c).await.unwrap().is_empty());
    assert_eq!(h.written_through(T), Some(day(1)));
    assert_eq!(store::load(&c).await.unwrap().written[&T], day(1));
    assert!(h.days_to_write(T).is_empty());
    // the two lines `ready` committed, and the one manifest
    let text = metrics.render();
    assert_eq!(counter(&text, "hptp_gl_lines_total"), 2, "{text}");
    assert_eq!(counter(&text, "hptp_gl_manifests_total"), 1, "{text}");
    // `ready`'s commit is the one `store` stage, rendered as a histogram
    assert!(
        text.contains("hptp_gl_stage_seconds_bucket{stage=\"store\",le=\"+Inf\"} 1"),
        "{text}"
    );
    assert!(telemetry::unexpected_label_values(&text).is_empty());
}

/// The value of the unlabelled counter `name` in rendered Prometheus text.
fn counter(text: &str, name: &str) -> usize {
    text.lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or_else(|| panic!("no {name} in\n{text}"))
}

async fn a_missing_rule_writes_nothing(pg: &Pg) {
    let (mut c, mut h) = ready(pg, "norule").await;
    let objects = Recording::default();
    let none = {
        let dir = std::env::temp_dir().join(format!("gl-store-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("r.json"), r#"{"rules":[]}"#).unwrap();
        Rules::load(&dir.join("r.json")).unwrap()
    };
    let r = gl::write::day(&mut c, &objects, &none, &mut h, T, day(1)).await;
    assert!(matches!(r, Err(GlError::NoRule { .. })), "{r:?}");
    assert!(objects.puts().is_empty());
    assert_eq!(store::all_lines(&c).await.unwrap(), [(7, 1), (7, 2)]);
    assert_eq!(h.written_through(T), None);
    assert!(store::load(&c).await.unwrap().written.is_empty());
}

async fn a_crash_after_the_manifest_never_changes_the_day(pg: &Pg) {
    let (mut c, mut h) = ready(pg, "crashafter").await;
    let objects = Recording::default();
    gl::write::day(&mut c, &objects, &rules("cash"), &mut h, T, day(1))
        .await
        .unwrap();
    let first: Vec<_> = futures::future::join_all(
        [files::DETAILS, files::ACCOUNTS, files::TOTALS, MANIFEST]
            .map(|n| objects.bytes(T, day(1), n)),
    )
    .await;
    // as if the commit of step 5 never happened: the lines back and nothing written; then a
    // line added for the day and the rules changed
    let mut w = Writes::default();
    w.push(Write::AddLines(vec![
        line(7, 1, day(1), dec!(100)),
        line(7, 2, day(1), dec!(-5)),
        line(7, 3, day(1), dec!(7)),
    ]));
    store::commit(&mut c, &w).await.unwrap();
    c.batch_execute("DELETE FROM gl.transit").await.unwrap();
    let mut h = held(&c).await;
    let puts = objects.puts().len();
    gl::write::day(&mut c, &objects, &rules("cash2"), &mut h, T, day(1))
        .await
        .unwrap();
    assert_eq!(objects.puts().len(), puts, "nothing put again");
    let again: Vec<_> = futures::future::join_all(
        [files::DETAILS, files::ACCOUNTS, files::TOTALS, MANIFEST]
            .map(|n| objects.bytes(T, day(1), n)),
    )
    .await;
    assert_eq!(first, again);
    assert!(store::all_lines(&c).await.unwrap().is_empty());
    assert_eq!(h.written_through(T), Some(day(1)));
}

async fn a_crash_before_the_manifest_writes_the_files_again(pg: &Pg) {
    let (mut c, mut h) = ready(pg, "crashbefore").await;
    let objects = Recording::default();
    objects.refuse(Some(MANIFEST));
    assert!(matches!(
        gl::write::day(&mut c, &objects, &rules("cash"), &mut h, T, day(1)).await,
        Err(GlError::Store(_))
    ));
    assert!(objects.bytes(T, day(1), files::DETAILS).await.is_some());
    assert!(objects.bytes(T, day(1), MANIFEST).await.is_none());
    assert_eq!(store::all_lines(&c).await.unwrap().len(), 2);
    assert_eq!(h.written_through(T), None);

    objects.refuse(None);
    gl::write::day(&mut c, &objects, &rules("cash"), &mut h, T, day(1))
        .await
        .unwrap();
    assert_eq!(objects.puts().len(), 3 + 4);
    let m: Value =
        serde_json::from_slice(&objects.bytes(T, day(1), MANIFEST).await.unwrap()).unwrap();
    for name in [files::DETAILS, files::ACCOUNTS, files::TOTALS] {
        let b = objects.bytes(T, day(1), name).await.unwrap();
        assert_eq!(
            m["files"][name]["sha256"],
            ledger::events::hash(&b),
            "{name}"
        );
    }
}

async fn a_second_gl_is_busy(pg: &Pg) {
    let c = pg.fresh("busy").await;
    store::lock(&c).await.unwrap();
    let other = ledger::db::connect(&pg.url("busy")).await.unwrap();
    assert!(matches!(store::lock(&other).await, Err(GlError::Busy)));
}
