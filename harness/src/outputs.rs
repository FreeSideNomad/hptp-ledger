//! What the platform holds after a run, read for V4 to V9 (spec, "Reading the outputs"), and
//! the drain that waits for it (spec, "Pass criteria", liveness).
//!
//! Each output is read only through what its contract names: the ledger through contract 3
//! (`ledger::repair::read_account` on the repair role); the archive with `archiver::file::read`
//! and `archiver::audit::check`; the read store's `accounts` and `postings` with contract 5's
//! fields, as its reader user; the GL's manifest and `details.parquet` with contract 5's fields
//! and columns, every file's length and SHA-256 checked first; reconciliation's objects with
//! plan 9's types. What is read is plain data, so a check can be given a corrupted copy.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Decimal128Type, Int32Type, Int64Type};
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType;
use bytes::Bytes;
use futures::TryStreamExt;
use jiff::ToSpan;
use jiff::civil::Date;
use ledger::repair::AccountSnapshot;
use mongodb::bson::{self, Bson, Document, doc};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rdkafka::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::{Offset, TopicPartitionList};
use rust_decimal::Decimal;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::observe::{Copy, Observer, TOPIC, hex};
use crate::stack::{ARCHIVE_BUCKET, GL_BUCKET, GROUPS, RECON_BUCKET, Stack, product_path};
use crate::verify::{Check, Finding};

/// Count and sum per (`posting_type`, `adjustment`), in the event's own sign (contract 5).
pub type Totals = BTreeMap<(String, bool), (u64, Decimal)>;

/// What `observe` saw: each account's last version and its hash (V4), and every distinct copy
/// (V5).
#[derive(Clone, Debug, Default)]
pub struct Observed {
    pub ends: BTreeMap<i64, (i64, String)>,
    pub copies: BTreeSet<Copy>,
}

/// The ledger, through contract 3: every account `observe` saw opened, with its postings from
/// the run's first day; `None` when the ledger has no such account.
#[derive(Clone, Debug, Default)]
pub struct LedgerRead {
    pub accounts: BTreeMap<i64, Option<AccountSnapshot>>,
    pub errors: Vec<String>,
}

/// The archive: every row's (account, version, SHA-256), and `archiver::audit::check` over them.
#[derive(Clone, Debug, Default)]
pub struct ArchiveRead {
    pub events: BTreeSet<Copy>,
    pub audit: Vec<archiver::audit::Finding>,
    pub files: usize,
    pub errors: Vec<String>,
}

/// One document of the read store's `postings`, with contract 5's fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredPosting {
    pub account_id: i64,
    pub transit_id: i32,
    pub booking_date: Date,
    pub posting_type: String,
    pub adjustment: bool,
    pub amount: Decimal,
}

/// The read store (contract 5): each account's `progress` (contract 4's), its postings, and the
/// totals per (transit, booking day) summed from the same documents.
#[derive(Clone, Debug, Default)]
pub struct ReadStoreRead {
    pub accounts: BTreeMap<i64, completeness::AccountProgress>,
    pub postings: BTreeMap<i64, Vec<StoredPosting>>,
    pub totals: BTreeMap<(i32, Date), Totals>,
    pub errors: Vec<String>,
}

/// A GL day (contract 5): the manifest's lists, the files that do not match it, and the totals
/// of `details.parquet` (left empty when a file is damaged).
#[derive(Clone, Debug, Default)]
pub struct GlDay {
    pub accounts: Vec<i64>,
    pub accounts_failed: Vec<i64>,
    pub totals: Totals,
    pub damaged: Vec<String>,
    /// Rows of another transit or day, or columns that could not be read.
    pub errors: Vec<String>,
}

/// Every (transit, day) of the run: `None` when it has no manifest.
#[derive(Clone, Debug, Default)]
pub struct GlRead {
    pub days: BTreeMap<(i32, Date), Option<GlDay>>,
    pub errors: Vec<String>,
}

/// Reconciliation's objects for one (transit, day): `day-end.json`, `checks-gl.json` and
/// `checks-readstore.json` (`None` when absent), and the `late/` files' paths.
#[derive(Clone, Debug, Default)]
pub struct ReconDay {
    pub report: Option<recon::report::DayReport>,
    pub checks: BTreeMap<String, Option<recon::check::Check>>,
    pub late: Vec<String>,
}

#[derive(Clone, Debug, Default)]
pub struct ReconRead {
    pub days: BTreeMap<(i32, Date), ReconDay>,
    pub errors: Vec<String>,
}

/// Everything V4 to V9 compare.
#[derive(Clone, Debug, Default)]
pub struct Outputs {
    pub observed: Observed,
    pub ledger: LedgerRead,
    pub archive: ArchiveRead,
    pub readstore: ReadStoreRead,
    pub gl: GlRead,
    pub recon: ReconRead,
}

/// The sources reconciliation writes a check object for.
pub const SOURCES: [&str; 2] = ["gl", "readstore"];

fn run_days(first: Date, last: Date) -> Vec<Date> {
    first.series(1.day()).take_while(|d| *d <= last).collect()
}

/// Reads every output of the run: `transits` over `first..=last`.
pub async fn read(
    stack: &dyn Stack,
    observer: &Observer,
    transits: &[i32],
    first: Date,
    last: Date,
) -> Outputs {
    let (observed, ids) = {
        let r = observer.record();
        let observed = Observed {
            ends: r.chain_ends(),
            copies: r.copies().iter().copied().collect(),
        };
        (observed, r.ids())
    };
    let accounts: Vec<i64> = ids.values().copied().collect();
    let keys: Vec<(i32, Date)> = transits
        .iter()
        .flat_map(|t| run_days(first, last).into_iter().map(move |d| (*t, d)))
        .collect();
    Outputs {
        observed,
        ledger: read_ledger(stack, &accounts, first).await,
        archive: read_archive(stack.objects(ARCHIVE_BUCKET).as_ref()).await,
        readstore: read_store(stack).await,
        gl: read_gl(stack.objects(GL_BUCKET).as_ref(), &keys).await,
        recon: read_recon(stack.objects(RECON_BUCKET).as_ref(), &keys).await,
    }
}

/// The ledger's read of each account (contract 3), on the repair role.
pub async fn read_ledger(stack: &dyn Stack, accounts: &[i64], from: Date) -> LedgerRead {
    let mut out = LedgerRead::default();
    let product = match ledger::product::load(&product_path()) {
        Ok(p) => p.product().clone(),
        Err(e) => {
            out.errors.push(format!("the product: {e}"));
            return out;
        }
    };
    let mut c = match ledger::db::connect(&stack.repair_db_url()).await {
        Ok(c) => c,
        Err(e) => {
            out.errors
                .push(format!("the repair role's connection: {e}"));
            return out;
        }
    };
    for id in accounts {
        match ledger::repair::read_account(&mut c, &product, *id, from).await {
            Ok(s) => {
                out.accounts.insert(*id, s);
            }
            Err(e) => out.errors.push(format!("account {id}: {e}")),
        }
    }
    out
}

async fn get(store: &dyn ObjectStore, path: &str) -> Result<Option<Bytes>, String> {
    match store.get(&ObjectPath::from(path)).await {
        Ok(g) => g
            .bytes()
            .await
            .map(Some)
            .map_err(|e| format!("{path}: {e}")),
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(e) => Err(format!("{path}: {e}")),
    }
}

fn unhex(s: &str) -> Option<[u8; 32]> {
    if s.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, b) in out.iter_mut().enumerate() {
        *b = u8::from_str_radix(s.get(2 * i..2 * i + 2)?, 16).ok()?;
    }
    Some(out)
}

/// Every archive file, read with `archiver::file::read`, and the audit over all their rows.
pub async fn read_archive(store: &dyn ObjectStore) -> ArchiveRead {
    let mut out = ArchiveRead::default();
    let listed: Result<Vec<_>, _> = store.list(None).try_collect().await;
    let listed = match listed {
        Ok(l) => l,
        Err(e) => {
            out.errors.push(format!("listing the archive: {e}"));
            return out;
        }
    };
    let mut rows = Vec::new();
    for meta in listed {
        let path = meta.location.to_string();
        if !path.ends_with(".parquet") {
            continue;
        }
        let bytes = match get(store, &path).await {
            Ok(Some(b)) => b,
            Ok(None) => continue,
            Err(e) => {
                out.errors.push(e);
                continue;
            }
        };
        match archiver::file::read(&bytes) {
            Ok(r) => {
                out.files += 1;
                rows.extend(r);
            }
            Err(e) => out.errors.push(format!("{path}: {e}")),
        }
    }
    for r in &rows {
        match unhex(&r.hash) {
            Some(h) => {
                out.events.insert((r.account_id, r.version, h));
            }
            None => out
                .errors
                .push(format!("event {}: hash {:?}", r.event_id, r.hash)),
        }
    }
    out.audit = archiver::audit::check(&rows);
    out
}

fn field<'a>(d: &'a Document, name: &str) -> Result<&'a Bson, String> {
    d.get(name).ok_or_else(|| format!("no field {name}"))
}

fn stored_posting(d: &Document) -> Result<StoredPosting, String> {
    let booking: &str = field(d, "booking_date")?
        .as_str()
        .ok_or("booking_date is not a string")?;
    let amount = match field(d, "amount")? {
        Bson::Decimal128(x) => readstore::store::from_decimal128(*x).map_err(|e| e.to_string())?,
        other => return Err(format!("amount is {other:?}, not a decimal128")),
    };
    Ok(StoredPosting {
        account_id: field(d, "account_id")?
            .as_i64()
            .ok_or("account_id is not an int64")?,
        transit_id: field(d, "transit_id")?
            .as_i32()
            .ok_or("transit_id is not an int32")?,
        booking_date: booking
            .parse()
            .map_err(|e| format!("booking_date {booking}: {e}"))?,
        posting_type: field(d, "posting_type")?
            .as_str()
            .ok_or("posting_type is not a string")?
            .to_string(),
        adjustment: field(d, "adjustment")?
            .as_bool()
            .ok_or("adjustment is not a bool")?,
        amount,
    })
}

/// The read store's `accounts` and `postings`, as contract 5's reader.
pub async fn read_store(stack: &dyn Stack) -> ReadStoreRead {
    let mut out = ReadStoreRead::default();
    let uris = stack.mongo();
    let client = match mongodb::Client::with_uri_str(&uris.reader_uri).await {
        Ok(c) => c,
        Err(e) => {
            out.errors.push(format!("MongoDB: {e}"));
            return out;
        }
    };
    let db = client.database(&uris.database);
    let accounts: Result<Vec<Document>, _> = match db
        .collection::<Document>("accounts")
        .find(doc! {})
        .projection(doc! { "progress": 1 })
        .await
    {
        Ok(c) => c.try_collect().await,
        Err(e) => Err(e),
    };
    match accounts {
        Ok(docs) => {
            for d in docs {
                let id = d.get("_id").and_then(Bson::as_i64);
                let progress = d
                    .get("progress")
                    .cloned()
                    .ok_or_else(|| "no progress".to_string())
                    .and_then(|p| {
                        bson::from_bson::<completeness::AccountProgress>(p)
                            .map_err(|e| e.to_string())
                    });
                match (id, progress) {
                    (Some(id), Ok(p)) => {
                        out.accounts.insert(id, p);
                    }
                    (id, Err(e)) => out.errors.push(format!("account {id:?}: {e}")),
                    (None, Ok(_)) => out.errors.push(format!("an account _id: {d:?}")),
                }
            }
        }
        Err(e) => out.errors.push(format!("accounts: {e}")),
    }
    let postings: Result<Vec<Document>, _> =
        match db.collection::<Document>("postings").find(doc! {}).await {
            Ok(c) => c.try_collect().await,
            Err(e) => Err(e),
        };
    match postings {
        Ok(docs) => {
            for d in docs {
                match stored_posting(&d) {
                    Ok(p) => {
                        let t = out
                            .totals
                            .entry((p.transit_id, p.booking_date))
                            .or_default()
                            .entry((p.posting_type.clone(), p.adjustment))
                            .or_default();
                        t.0 += 1;
                        t.1 += p.amount;
                        out.postings.entry(p.account_id).or_default().push(p);
                    }
                    Err(e) => out.errors.push(format!("posting {:?}: {e}", d.get("_id"))),
                }
            }
        }
        Err(e) => out.errors.push(format!("postings: {e}")),
    }
    out
}

#[derive(Deserialize)]
struct ManifestFile {
    bytes: u64,
    sha256: String,
}

/// The manifest's fields contract 5 names.
#[derive(Deserialize)]
struct Manifest {
    booking_date: Date,
    transit_id: i32,
    accounts: Vec<i64>,
    accounts_failed: Vec<i64>,
    files: BTreeMap<String, ManifestFile>,
}

const DETAILS: &str = "details.parquet";

fn date32(days: i32) -> Option<Date> {
    jiff::civil::date(1970, 1, 1)
        .checked_add(i64::from(days).days())
        .ok()
}

/// `details.parquet`'s totals per (posting type, adjustment), checking each row is of
/// `transit` and `day`.
fn details(bytes: Bytes, transit: i32, day: Date, out: &mut GlDay) -> Result<(), String> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .map_err(|e| e.to_string())?
        .build()
        .map_err(|e| e.to_string())?;
    for batch in reader {
        let b: RecordBatch = batch.map_err(|e| e.to_string())?;
        let col = |name: &str| {
            b.column_by_name(name)
                .ok_or_else(|| format!("no column {name}"))
        };
        let account = col("account_id")?
            .as_primitive_opt::<Int64Type>()
            .ok_or("account_id is not Int64")?;
        let transit_id = col("transit_id")?
            .as_primitive_opt::<Int32Type>()
            .ok_or("transit_id is not Int32")?;
        let booking = col("booking_date")?
            .as_primitive_opt::<Date32Type>()
            .ok_or("booking_date is not Date32")?;
        let posting_type = col("posting_type")?
            .as_string_opt::<i32>()
            .ok_or("posting_type is not Utf8")?;
        let adjustment = col("adjustment")?
            .as_boolean_opt()
            .ok_or("adjustment is not Boolean")?;
        let amount_col = col("amount")?;
        let scale = match amount_col.data_type() {
            DataType::Decimal128(_, s) => u32::try_from(*s).map_err(|e| e.to_string())?,
            other => return Err(format!("amount is {other}, not Decimal128")),
        };
        let amount = amount_col
            .as_primitive_opt::<Decimal128Type>()
            .ok_or("amount is not Decimal128")?;
        for i in 0..b.num_rows() {
            let row_day = date32(booking.value(i));
            if transit_id.value(i) != transit || row_day != Some(day) {
                out.errors.push(format!(
                    "account {}'s line is of transit {} on {:?}",
                    account.value(i),
                    transit_id.value(i),
                    row_day
                ));
            }
            let t = out
                .totals
                .entry((posting_type.value(i).to_string(), adjustment.value(i)))
                .or_default();
            t.0 += 1;
            t.1 += Decimal::try_from_i128_with_scale(amount.value(i), scale)
                .map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}

async fn gl_day(store: &dyn ObjectStore, transit: i32, day: Date) -> Result<Option<GlDay>, String> {
    let prefix = format!("gl/dt={day}/transit={transit}");
    let Some(bytes) = get(store, &format!("{prefix}/_manifest.json")).await? else {
        return Ok(None);
    };
    let m: Manifest =
        serde_json::from_slice(&bytes).map_err(|e| format!("{prefix}/_manifest.json: {e}"))?;
    let mut out = GlDay {
        accounts: m.accounts,
        accounts_failed: m.accounts_failed,
        ..GlDay::default()
    };
    if (m.transit_id, m.booking_date) != (transit, day) {
        out.errors.push(format!(
            "the manifest is of transit {} on {}",
            m.transit_id, m.booking_date
        ));
    }
    let mut details_bytes = None;
    for (name, f) in &m.files {
        let path = format!("{prefix}/{name}");
        match get(store, &path).await? {
            None => out.damaged.push(format!("{name}: missing")),
            Some(b) => {
                let sha = hex(&Sha256::digest(&b));
                if b.len() as u64 != f.bytes || !sha.eq_ignore_ascii_case(&f.sha256) {
                    out.damaged.push(format!(
                        "{name}: {} bytes, SHA-256 {sha}; the manifest says {} bytes, {}",
                        b.len(),
                        f.bytes,
                        f.sha256
                    ));
                } else if name == DETAILS {
                    details_bytes = Some(b);
                }
            }
        }
    }
    if !m.files.contains_key(DETAILS) {
        out.damaged.push(format!("{DETAILS}: not in the manifest"));
    }
    if out.damaged.is_empty() {
        if let Some(b) = details_bytes {
            if let Err(e) = details(b, transit, day, &mut out) {
                out.errors.push(format!("{DETAILS}: {e}"));
            }
        }
    }
    Ok(Some(out))
}

/// Each (transit, day)'s manifest and, once its files match it, `details.parquet`.
pub async fn read_gl(store: &dyn ObjectStore, keys: &[(i32, Date)]) -> GlRead {
    let mut out = GlRead::default();
    for (t, d) in keys {
        match gl_day(store, *t, *d).await {
            Ok(day) => {
                out.days.insert((*t, *d), day);
            }
            Err(e) => out.errors.push(e),
        }
    }
    out
}

async fn json<T: serde::de::DeserializeOwned>(
    store: &dyn ObjectStore,
    path: &str,
) -> Result<Option<T>, String> {
    match get(store, path).await? {
        None => Ok(None),
        Some(b) => serde_json::from_slice(&b)
            .map(Some)
            .map_err(|e| format!("{path}: {e}")),
    }
}

/// Each (transit, day)'s `day-end.json`, check objects and `late/` files.
pub async fn read_recon(store: &dyn ObjectStore, keys: &[(i32, Date)]) -> ReconRead {
    let mut out = ReconRead::default();
    for (t, d) in keys {
        let mut day = ReconDay::default();
        let prefix = format!("reports/dt={d}/transit={t}");
        match json(store, &format!("{prefix}/day-end.json")).await {
            Ok(r) => day.report = r,
            Err(e) => out.errors.push(e),
        }
        for source in SOURCES {
            match json(store, &recon::check::path(*t, *d, source)).await {
                Ok(c) => {
                    day.checks.insert(source.to_string(), c);
                }
                Err(e) => out.errors.push(e),
            }
        }
        let late = ObjectPath::from(format!("{prefix}/late"));
        let listed: Result<Vec<_>, _> = store.list(Some(&late)).try_collect().await;
        match listed {
            Ok(l) => day.late = l.into_iter().map(|m| m.location.to_string()).collect(),
            Err(e) => out.errors.push(format!("{late}: {e}")),
        }
        out.days.insert((*t, *d), day);
    }
    out
}

/// Each consumer group's lag in messages (high watermark minus committed offset, summed over
/// the partitions; a partition with no commit counts whole), and the topic's message count.
pub fn lags(brokers: &str) -> Result<(BTreeMap<String, i64>, i64), String> {
    let probe: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .map_err(|e| e.to_string())?;
    let timeout = Duration::from_secs(5);
    let m = probe
        .fetch_metadata(None, timeout)
        .map_err(|e| e.to_string())?;
    let partitions = m
        .topics()
        .iter()
        .find(|t| t.name() == TOPIC)
        .map_or(0, |t| t.partitions().len() as i32);
    let mut highs = BTreeMap::new();
    let mut total = 0;
    for p in 0..partitions {
        let (low, high) = probe
            .fetch_watermarks(TOPIC, p, timeout)
            .map_err(|e| e.to_string())?;
        highs.insert(p, (low, high));
        total += high - low;
    }
    let mut lags = BTreeMap::new();
    for (name, group) in GROUPS {
        let c: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", group)
            .set("enable.auto.commit", "false")
            .create()
            .map_err(|e| e.to_string())?;
        let mut tpl = TopicPartitionList::new();
        for p in 0..partitions {
            tpl.add_partition(TOPIC, p);
        }
        let committed = c
            .committed_offsets(tpl, timeout)
            .map_err(|e| e.to_string())?;
        let mut lag = 0;
        for (p, (low, high)) in &highs {
            let at = match committed.find_partition(TOPIC, *p).map(|e| e.offset()) {
                Some(Offset::Offset(o)) => o,
                _ => *low,
            };
            lag += (high - at).max(0);
        }
        lags.insert(name.to_string(), lag);
    }
    Ok((lags, total))
}

/// What the drain still waits for; empty when every output is there.
async fn missing(
    stack: &dyn Stack,
    observer: &Observer,
    keys: &[(i32, Date)],
    present: &mut BTreeSet<String>,
) -> Vec<String> {
    let mut missing = Vec::new();
    let brokers = stack.brokers();
    let lag = tokio::task::spawn_blocking(move || lags(&brokers)).await;
    match lag {
        Ok(Ok((lags, total))) => {
            for (name, n) in lags {
                if n > 0 {
                    missing.push(format!("the {name}'s lag is {n}"));
                }
            }
            let read = observer.record().messages() as i64;
            if read < total {
                missing.push(format!("observe has read {read} of {total} messages"));
            }
        }
        Ok(Err(e)) => missing.push(format!("the lags: {e}")),
        Err(e) => missing.push(format!("the lags: {e}")),
    }
    let gl = stack.objects(GL_BUCKET);
    let recon = stack.objects(RECON_BUCKET);
    for (t, d) in keys {
        let wanted = [
            (gl.as_ref(), format!("gl/dt={d}/transit={t}/_manifest.json")),
            (
                recon.as_ref(),
                format!("reports/dt={d}/transit={t}/day-end.json"),
            ),
            (recon.as_ref(), recon::check::path(*t, *d, "gl")),
            (recon.as_ref(), recon::check::path(*t, *d, "readstore")),
        ];
        for (store, path) in wanted {
            if present.contains(&path) {
                continue;
            }
            match store.head(&ObjectPath::from(path.as_str())).await {
                Ok(_) => {
                    present.insert(path);
                }
                Err(_) => missing.push(path),
            }
        }
    }
    missing
}

fn short(items: &[String]) -> String {
    if items.len() > 8 {
        format!("{} … ({} in all)", items[..8].join("; "), items.len())
    } else {
        items.join("; ")
    }
}

/// How long reconciliation's `late/` files must stay unchanged once everything else is there:
/// three of its settles in `Local` (a late arrival is read from the ledger, then written at a
/// settle).
pub const LATE_QUIET: Duration = Duration::from_secs(3);

/// Every `late/` file reconciliation has written, by path.
async fn late_files(recon: &dyn ObjectStore) -> Result<BTreeSet<String>, String> {
    let listed: Vec<_> = recon
        .list(Some(&ObjectPath::from("reports")))
        .try_collect()
        .await
        .map_err(|e| format!("listing reports/: {e}"))?;
    Ok(listed
        .into_iter()
        .map(|m| m.location.to_string())
        .filter(|p| p.contains("/late/"))
        .collect())
}

/// The drain: polls, every second and for at most `timeout`, until the read store's, the GL's
/// and the archiver's lag is 0, `observe` has read every message, every (transit, day) of
/// `first..=last` has the GL's manifest, `day-end.json` and both check objects, and
/// reconciliation's `late/` files (a fault's late arrivals) have not changed for
/// [`LATE_QUIET`]. What is still missing then, or a consumer that stopped, is a liveness
/// finding.
pub async fn drain(
    stack: &dyn Stack,
    observer: &Observer,
    transits: &[i32],
    first: Date,
    last: Date,
    timeout: Duration,
) -> Vec<Finding> {
    let keys: Vec<(i32, Date)> = transits
        .iter()
        .flat_map(|t| run_days(first, last).into_iter().map(move |d| (*t, d)))
        .collect();
    let start = Instant::now();
    let mut present = BTreeSet::new();
    let recon = stack.objects(RECON_BUCKET);
    // the late files as last listed, and since when they are so
    let mut late: Option<(BTreeSet<String>, Instant)> = None;
    loop {
        let stopped = stack.consumer_failures().await;
        if !stopped.is_empty() {
            return stopped
                .into_iter()
                .map(|s| Finding::new(Check::Liveness, format!("a consumer stopped: {s}")))
                .collect();
        }
        let mut left = missing(stack, observer, &keys, &mut present).await;
        if left.is_empty() {
            match late_files(recon.as_ref()).await {
                Ok(now) => match &late {
                    Some((then, since)) if *then == now && since.elapsed() >= LATE_QUIET => {
                        tracing::info!("drained in {:?}", start.elapsed());
                        return vec![];
                    }
                    Some((then, _)) if *then == now => left.push("the late/ files settling".into()),
                    _ => {
                        late = Some((now, Instant::now()));
                        left.push("the late/ files settling".into());
                    }
                },
                Err(e) => left.push(e),
            }
        } else {
            late = None;
        }
        if start.elapsed() > timeout {
            return vec![Finding::new(
                Check::Liveness,
                format!(
                    "not drained within {} s: {}",
                    timeout.as_secs(),
                    short(&left)
                ),
            )];
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}
