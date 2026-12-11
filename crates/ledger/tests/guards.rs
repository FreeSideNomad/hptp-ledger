//! Build-time guards (plan 2d): an event's shape changes only with its committed list, only
//! `clock.rs` turns the clock into a date, and a product's names change only with theirs. Each
//! guard has a test showing that it can fail.
mod support;

use ledger::events::{AccountEvents, posting_event_type};
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use support::d;
use transaction_rules::Transaction;
use uuid::Uuid;

fn workspace() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

// ---- event shapes ----

fn json_type(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// One event of every type `AccountEvents` emits; each posting twice, with and without its
/// optional fields.
fn every_event() -> Vec<Value> {
    let rt = support::v2();
    let product = rt.product();
    let recorded = "2027-01-01T17:00:00Z".parse().unwrap();
    let mut ev = AccountEvents::new(7, 1, 0, None, recorded);
    ev.account_opened(&product.name, 2, d(2027, 1, 1), Uuid::nil());
    let mut sequence = 1;
    for (i, t) in product.transaction_types.iter().enumerate() {
        for adjustment in [false, true] {
            if posting_event_type(&t.name, adjustment).is_err() {
                continue;
            }
            for with_optionals in [true, false] {
                sequence += 1;
                let posting = Transaction {
                    value_date: d(2027, 1, 31),
                    transaction_type: i as u16,
                    amount: Decimal::ONE,
                    sequence,
                    parent: with_optionals.then_some(1),
                    adjustment,
                    ..Default::default()
                };
                let txn = with_optionals.then(Uuid::nil);
                ev.postings(product, d(2027, 2, 1), txn, &[posting])
                    .unwrap();
            }
        }
    }
    let rule = "no_overdraft";
    let one = Decimal::ONE;
    ev.rejected(
        d(2027, 2, 1),
        Uuid::nil(),
        "withdrawal",
        one,
        d(2027, 2, 1),
        "x",
        rule,
    );
    let positions = vec![Decimal::ZERO; product.positions.len()];
    ev.day_closed(product, d(2027, 2, 2), d(2027, 2, 1), &positions, false);
    ev.day_end_failed(d(2027, 2, 3), d(2027, 2, 2), d(2027, 2, 2), "x");
    ev.rows
        .iter()
        .map(|r| serde_json::from_str(&r.payload).unwrap())
        .collect()
}

/// The shape lines of `events`: per event type, each field with the union of its JSON types.
fn shapes(events: &[Value]) -> String {
    let mut by_type: BTreeMap<String, BTreeMap<String, BTreeSet<&str>>> = BTreeMap::new();
    for e in events {
        let fields = by_type
            .entry(e["event_type"].as_str().unwrap().to_string())
            .or_default();
        for (k, v) in e.as_object().unwrap() {
            fields.entry(k.clone()).or_default().insert(json_type(v));
        }
    }
    by_type
        .iter()
        .map(|(t, fields)| {
            let fields: Vec<String> = fields
                .iter()
                .map(|(f, types)| {
                    format!(
                        "{f}={}",
                        types.iter().copied().collect::<Vec<_>>().join("|")
                    )
                })
                .collect();
            format!("{t}: {}\n", fields.join(" "))
        })
        .collect()
}

#[test]
fn every_event_type_has_its_committed_shape() {
    let derived = shapes(&every_event());
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/event_shapes.txt");
    let committed = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        committed == derived,
        "event shapes changed: review the change, then commit this as {}:\n{derived}",
        path.display()
    );
}

// ---- one clock-to-date site ----

const CLOCK_FORMS: &[&str] = &[
    "to_zoned",
    "zoned::now",
    "timestamp::now",
    "systemtime",
    "current_date",
    "current_timestamp",
    "localtimestamp",
    "clock_timestamp",
    "now()",
];

/// The one place that turns the clock into a date, and the one other place that reads it.
const ALLOWED: &[(&str, &str)] = &[
    ("crates/ledger/src/clock.rs", "*"),
    // stamps the migrations table, not a date
    ("crates/ledger/src/db.rs", "clock_timestamp"),
    // a monotonic timer for a metric, not a date
    ("crates/service/src/workers.rs", "instant::now()"),
    // monotonic deadlines for the schema wait, not a date
    ("crates/service/src/schema.rs", "instant::now()"),
    // a wall-clock profiling stamp (handled_at), never turned into a date
    ("crates/intake/src/handler.rs", "timestamp::now()"),
    // a monotonic timer for a metric, not a date
    ("crates/intake/src/http.rs", "instant::now()"),
    // a monotonic timer for a metric, not a date
    ("crates/intake/src/submit.rs", "instant::now()"),
    // a wall-clock profiling stamp (accepted_at), never turned into a date
    ("crates/intake/src/submit.rs", "timestamp::now()"),
    // monotonic lap timers for stage metrics, not a date
    ("crates/ledger/src/laps.rs", "instant::now()"),
    // monotonic timers for metrics, not a date
    ("crates/service/src/sweep.rs", "instant::now()"),
    // a wall-clock profiling stamp (handled_at) for queue wait, never turned into a date
    ("crates/service/src/workers.rs", "timestamp::now()"),
    // mechanism A: the request's wall-clock stamps (accepted_at, handled_at), never turned into
    // a date, and a monotonic timer for the pool wait
    ("crates/intake/src/direct.rs", "timestamp::now()"),
    ("crates/intake/src/direct.rs", "instant::now()"),
    // monotonic times for the pool watchdog, not a date
    ("crates/service/src/app.rs", "instant::now()"),
    // the batch pass: a monotonic timer for the group metric, and the wall-clock profiling
    // stamp handled_at, never turned into a date (the line's dates come from uploaded_at)
    ("crates/intake/src/batch/pass.rs", "instant::now()"),
    ("crates/intake/src/batch/pass.rs", "timestamp::now()"),
    // the batch monitor: a monotonic time for the stall gauge, not a date
    ("crates/intake/src/batch/monitor.rs", "instant::now()"),
];

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

/// Every clock-to-date form in the ledger, intake and service sources outside `allowed`, as
/// `file:line: form`.
fn clock_to_date_sites(allowed: &[(&str, &str)]) -> Vec<String> {
    let root = workspace();
    let mut files = Vec::new();
    for c in ["ledger", "intake", "service"] {
        rust_files(&root.join("crates").join(c).join("src"), &mut files);
    }
    files.sort();
    let mut found = Vec::new();
    for path in files {
        let file = path
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .into_owned();
        let text = std::fs::read_to_string(&path).unwrap();
        for (n, line) in text.lines().enumerate() {
            let line = line.to_lowercase();
            for form in CLOCK_FORMS {
                let allowed = allowed.iter().any(|(f, what)| {
                    *f == file
                        && (*what == "*"
                            || what == form
                            || (what.contains(form) && line.contains(what)))
                });
                if line.contains(form) && !allowed {
                    found.push(format!("{file}:{}: {form}", n + 1));
                }
            }
        }
    }
    found
}

#[test]
fn only_the_clock_turns_an_instant_into_a_date() {
    let found = clock_to_date_sites(ALLOWED);
    assert!(
        found.is_empty(),
        "use ledger::clock (date_in, business_date) instead:\n{}",
        found.join("\n")
    );
}

/// Without its allowlist the scan reports the clock itself: it reads the sources and its forms
/// match.
#[test]
fn the_clock_scan_sees_the_clock() {
    let found = clock_to_date_sites(&[]);
    let files: BTreeSet<&str> = found.iter().map(|s| s.split(':').next().unwrap()).collect();
    assert_eq!(
        files,
        BTreeSet::from([
            "crates/intake/src/batch/monitor.rs",
            "crates/intake/src/batch/pass.rs",
            "crates/intake/src/direct.rs",
            "crates/intake/src/handler.rs",
            "crates/intake/src/http.rs",
            "crates/intake/src/submit.rs",
            "crates/ledger/src/clock.rs",
            "crates/ledger/src/db.rs",
            "crates/ledger/src/laps.rs",
            "crates/service/src/app.rs",
            "crates/service/src/schema.rs",
            "crates/service/src/sweep.rs",
            "crates/service/src/workers.rs"
        ]),
        "{found:?}"
    );
    assert!(found.iter().any(|s| s.ends_with("to_zoned")));
}

// ---- product names ----

/// Each product file's position and posting-type names, in order.
fn product_names() -> BTreeMap<String, Value> {
    let dir = workspace().join("products");
    let mut out = BTreeMap::new();
    for entry in std::fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        let file = path.file_name().unwrap().to_string_lossy().into_owned();
        // `names.json` is this guard's own record; `gl-rules.json` is the GL's posting rules
        // (plan 10), not a product.
        if !file.ends_with(".json") || file == "names.json" || file == "gl-rules.json" {
            continue;
        }
        let p: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        let types: Vec<&Value> = p["transaction_types"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| &t["name"])
            .collect();
        let names = serde_json::json!({ "positions": p["positions"], "posting_types": types });
        out.insert(file, names);
    }
    out
}

/// The product files whose names differ from `committed`'s, or that it lacks, and the entries
/// with no file.
fn name_differences(committed: &BTreeMap<String, Value>) -> Vec<String> {
    let actual = product_names();
    let mut out = Vec::new();
    for (file, names) in &actual {
        match committed.get(file) {
            None => out.push(format!("{file}: not in products/names.json")),
            Some(c) if c != names => out.push(format!("{file}: names changed")),
            Some(_) => {}
        }
    }
    for file in committed.keys().filter(|f| !actual.contains_key(*f)) {
        out.push(format!("{file}: no such product file"));
    }
    out
}

#[test]
fn product_names_are_the_committed_ones() {
    let path = workspace().join("products/names.json");
    let committed: BTreeMap<String, Value> = std::fs::read_to_string(&path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default();
    let found = name_differences(&committed);
    assert!(
        found.is_empty(),
        "{}\nA rename must also change the read store, the GL mapping rules and every \
         day_closed consumer. After reviewing, commit this as {}:\n{}",
        found.join("\n"),
        path.display(),
        serde_json::to_string_pretty(&product_names()).unwrap()
    );
}

/// With nothing committed, every product file is reported.
#[test]
fn the_name_check_sees_every_product_file() {
    let found = name_differences(&BTreeMap::new());
    assert_eq!(found.len(), product_names().len());
    assert!(found.len() >= 2, "{found:?}");
}
