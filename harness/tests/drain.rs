//! The drain's timeline and per-consumer completion (profiling spec, "The drain, per consumer"),
//! on a fake stack: in-memory buckets, and a scripted lag source and observer count. No Docker.
//! Time is tokio's paused clock: the drain polls once a second, so poll `n` is at `n` s.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures::future::BoxFuture;
use harness::outputs::{self, LagSource, MessageCount};
use harness::profile::StackKind;
use harness::stack::{ARCHIVE_BUCKET, Faults, GL_BUCKET, MongoUris, RECON_BUCKET, Stack};
use jiff::civil::{Date, date};
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use recon::objects::Object;

const TRANSIT: i32 = 1;
const DAY: Date = date(2027, 1, 15);
const TOTAL: i64 = 1_000;

struct Fake {
    gl: Arc<InMemory>,
    recon: Arc<InMemory>,
    archive: Arc<InMemory>,
}

impl Faults for Fake {
    fn restart_ledger<'a>(
        &'a self,
        _: Option<&'a Path>,
        _: bool,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Err("fake".into()) })
    }
    fn restart_connect(&self) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async { Err("fake".into()) })
    }
    fn restart_consumer<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Err("fake".into()) })
    }
    fn produce_raw<'a>(&'a self, _: &'a [u8], _: &'a [u8]) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Err("fake".into()) })
    }
}

impl Stack for Fake {
    fn kind(&self) -> StackKind {
        StackKind::Deployed
    }
    fn intake_url(&self) -> String {
        "http://fake".into()
    }
    fn operator_url(&self) -> String {
        "http://fake".into()
    }
    fn operator_token(&self) -> String {
        String::new()
    }
    fn admin_db_url(&self) -> String {
        String::new()
    }
    fn repair_db_url(&self) -> String {
        String::new()
    }
    fn gl_db_url(&self) -> String {
        String::new()
    }
    fn brokers(&self) -> String {
        "fake:9092".into()
    }
    fn objects(&self, bucket: &str) -> Arc<dyn ObjectStore> {
        match bucket {
            GL_BUCKET => self.gl.clone(),
            RECON_BUCKET => self.recon.clone(),
            ARCHIVE_BUCKET => self.archive.clone(),
            other => panic!("no bucket {other}"),
        }
    }
    fn products_dir(&self) -> PathBuf {
        PathBuf::new()
    }
    fn mongo(&self) -> MongoUris {
        MongoUris {
            uri: String::new(),
            reader_uri: String::new(),
            database: String::new(),
        }
    }
    fn consumer_failures(&self) -> BoxFuture<'_, Vec<String>> {
        Box::pin(async { vec![] })
    }
    fn faults(&self) -> &dyn Faults {
        self
    }
}

/// An output the script writes at a poll.
#[derive(Clone, Copy)]
enum Put {
    GlManifest,
    DayEnd,
    Check(&'static str),
}

/// The scripted lag source: at poll `n`, writes the outputs due then, and gives each group's lag
/// as the last step at or before `n` sets it.
struct Script {
    poll: AtomicU64,
    gl: Arc<InMemory>,
    recon: Arc<InMemory>,
    puts: Vec<(u64, Put)>,
    lags: Vec<(u64, &'static str, i64)>,
}

impl LagSource for Script {
    fn lags(&self) -> BoxFuture<'_, Result<outputs::Lags, String>> {
        Box::pin(async move {
            let n = self.poll.fetch_add(1, Ordering::SeqCst);
            for (_, put) in self.puts.iter().filter(|(at, _)| *at == n) {
                let (store, path) = match put {
                    Put::GlManifest => (
                        &self.gl,
                        format!("gl/dt={DAY}/transit={TRANSIT}/_manifest.json"),
                    ),
                    Put::DayEnd => (&self.recon, Object::DayEnd.path(TRANSIT, DAY)),
                    Put::Check(source) => (&self.recon, outputs::check_path(TRANSIT, DAY, source)),
                };
                store
                    .put(&ObjectPath::from(path), PutPayload::from_static(b"{}"))
                    .await
                    .unwrap();
            }
            let mut lags = BTreeMap::new();
            for group in ["readstore", "gl", "archiver"] {
                let lag = self
                    .lags
                    .iter()
                    .rfind(|(at, g, _)| *g == group && *at <= n)
                    .map_or(0, |(_, _, l)| *l);
                lags.insert(group.to_string(), lag);
            }
            Ok((lags, TOTAL))
        })
    }
}

/// The observer has read every message.
struct AllRead;

impl MessageCount for AllRead {
    fn messages(&self) -> u64 {
        TOTAL as u64
    }
}

/// Recon writes its day-end report at 2 s, the GL its day at 6 s; recon's check of the read
/// store at 4 s and of the GL at 8 s. The read store's lag is 0 at 1 s, back up at 2 s and 0 for
/// the last time at 3 s; the archiver's is 0, then 5 at 4 s, and 0 for the last time at 5 s.
fn script(stack: &Fake) -> Script {
    Script {
        poll: AtomicU64::new(0),
        gl: stack.gl.clone(),
        recon: stack.recon.clone(),
        puts: vec![
            (2, Put::DayEnd),
            (4, Put::Check("readstore")),
            (6, Put::GlManifest),
            (8, Put::Check("gl")),
        ],
        lags: vec![
            (0, "readstore", 50),
            (1, "readstore", 0),
            (2, "readstore", 10),
            (3, "readstore", 0),
            (4, "archiver", 5),
            (5, "archiver", 0),
        ],
    }
}

fn fake() -> Fake {
    Fake {
        gl: Arc::new(InMemory::new()),
        recon: Arc::new(InMemory::new()),
        archive: Arc::new(InMemory::new()),
    }
}

async fn drained(timeout: Duration) -> outputs::Drained {
    let stack = fake();
    let lags = script(&stack);
    outputs::drain_with(&stack, &lags, &AllRead, &[TRANSIT], DAY, DAY, timeout).await
}

/// Milliseconds after the drain's start.
fn after_start(d: &outputs::Drained, at: Option<i64>) -> Option<i64> {
    Some(at? - d.report.timeline.drain_start_ms?)
}

#[tokio::test(start_paused = true)]
async fn the_timelines_events_come_in_order() {
    let mut d = drained(Duration::from_secs(60)).await;
    assert!(d.findings.is_empty(), "{:?}", d.findings);
    // everything there at 8 s: the drain ends at that poll
    assert_eq!(after_start(&d, d.report.timeline.drain_end_ms), Some(8_000));
    // the driver's parts: the queue empty and the last day's closes before, the verify after
    let start = d.report.timeline.drain_start_ms.unwrap();
    let end = d.report.timeline.drain_end_ms.unwrap();
    d.report.timeline.queue_empty_ms = Some(start - 20_000);
    d.report.timeline.last_day_closes_ms = Some(start - 50);
    d.report.timeline.verify_end_ms = Some(end + 4_000);
    let events = d.report.events();
    let names: Vec<&str> = events.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(
        names,
        [
            "queue_empty",
            "last_day_closes",
            "drain_start",
            "recon_complete",
            "readstore_complete",
            "archiver_complete",
            "gl_complete",
            "drain_end",
            "verify_end",
        ]
    );
    let times: Vec<i64> = events.iter().map(|(_, t)| *t).collect();
    assert!(times.windows(2).all(|w| w[0] <= w[1]), "{events:?}");
    // results.json's `drain`: the timeline in order, and per consumer
    let json = d.report.to_json();
    assert_eq!(json["timeline"][0]["event"], "queue_empty");
    assert_eq!(json["timeline"][8]["event"], "verify_end");
    assert_eq!(json["per_consumer"]["last"][0], "gl");
}

#[tokio::test(start_paused = true)]
async fn a_gl_slower_than_recon_is_reported_as_the_gl() {
    let d = drained(Duration::from_secs(60)).await;
    let c = &d.report.per_consumer;
    assert_eq!(after_start(&d, c.gl), Some(6_000));
    assert_eq!(after_start(&d, c.recon.completed_ms), Some(2_000));
    assert_eq!(c.last, ["gl"]);
}

#[tokio::test(start_paused = true)]
async fn recons_check_for_gl_is_timed_from_the_gls_completion() {
    let d = drained(Duration::from_secs(60)).await;
    let checks = &d.report.per_consumer.recon.checks;
    assert_eq!(after_start(&d, checks["gl"].completed_ms), Some(8_000));
    // credited to recon: 2 s after the GL's day, not 8 s after the drain's start
    assert_eq!(checks["gl"].after_source_ms, Some(2_000));
    // the read store's: 1 s after its lag was 0 for the last time
    assert_eq!(checks["readstore"].after_source_ms, Some(1_000));
}

#[tokio::test(start_paused = true)]
async fn read_store_and_archiver_complete_at_their_last_lag_0() {
    let d = drained(Duration::from_secs(60)).await;
    let c = &d.report.per_consumer;
    // 0 at 1 s, then 10 at 2 s: complete at 3 s
    assert_eq!(after_start(&d, c.readstore), Some(3_000));
    // 0 from the start, then 5 at 4 s: complete at 5 s
    assert_eq!(after_start(&d, c.archiver), Some(5_000));
}

#[tokio::test(start_paused = true)]
async fn a_drain_that_times_out_leaves_the_unfinished_consumers_open() {
    // the GL's day comes at 6 s; the drain gives up at 5 s, past its 4 s timeout
    let d = drained(Duration::from_secs(4)).await;
    assert_eq!(d.findings.len(), 1);
    // a day recon holds never resolves on its own: the liveness finding names what is missing
    let detail = &d.findings[0].detail;
    assert!(
        detail.contains(&Object::ChecksGl.path(TRANSIT, DAY)),
        "{detail}"
    );
    assert!(
        !detail.contains(&Object::ChecksReadstore.path(TRANSIT, DAY)),
        "{detail}"
    );
    let c = &d.report.per_consumer;
    assert_eq!(c.gl, None);
    assert_eq!(after_start(&d, c.recon.completed_ms), Some(2_000));
    assert_eq!(c.recon.checks["gl"].completed_ms, None);
    assert_eq!(c.recon.checks["gl"].after_source_ms, None);
    // who held the drain is unknown while one is unfinished
    assert!(c.last.is_empty());
    assert!(d.report.timeline.drain_end_ms.is_some());
}

/// Final review B, Minor 5 (the drain-start mark): a consumer already complete at the drain's
/// first poll is marked "before drain start", in the timeline and per consumer, not recorded
/// as if it completed then; when all were, which finished last is not known.
#[tokio::test(start_paused = true)]
async fn completions_before_the_drains_first_poll_are_marked() {
    let stack = fake();
    let lags = Script {
        poll: AtomicU64::new(0),
        gl: stack.gl.clone(),
        recon: stack.recon.clone(),
        puts: vec![
            (0, Put::GlManifest),
            (0, Put::DayEnd),
            (0, Put::Check("readstore")),
            (0, Put::Check("gl")),
        ],
        lags: vec![],
    };
    let d = outputs::drain_with(
        &stack,
        &lags,
        &AllRead,
        &[TRANSIT],
        DAY,
        DAY,
        Duration::from_secs(60),
    )
    .await;
    assert!(d.findings.is_empty(), "{:?}", d.findings);
    let c = &d.report.per_consumer;
    assert_eq!(
        c.before_drain_start,
        ["gl", "readstore", "archiver", "recon"]
    );
    // a tie at the first poll is no answer to "which finished last"
    assert!(c.last.is_empty(), "{:?}", c.last);
    let names: Vec<String> = d.report.events().into_iter().map(|(n, _)| n).collect();
    for n in ["gl", "readstore", "archiver", "recon"] {
        assert!(
            names.contains(&format!("{n}_complete_before_drain_start")),
            "{names:?}"
        );
        assert!(!names.contains(&format!("{n}_complete")), "{names:?}");
    }
    let json = d.report.to_json();
    let marked: Vec<&serde_json::Value> = json["timeline"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["before_drain_start"] == true)
        .collect();
    assert_eq!(marked.len(), 4, "{json}");
    assert_eq!(
        json["per_consumer"]["before_drain_start"],
        serde_json::json!(["gl", "readstore", "archiver", "recon"])
    );

    // the scripted drain: the archiver's lag is 0 at the first poll but rises again, so it is
    // not complete before the drain; nothing is marked
    let d = drained(Duration::from_secs(60)).await;
    assert!(d.report.per_consumer.before_drain_start.is_empty());
    assert_eq!(d.report.per_consumer.last, ["gl"]);
}
