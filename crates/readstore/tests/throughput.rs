//! The read store's handling and storing rate, against MongoDB 7.0 in a container. Not a
//! correctness test: `cargo test -p readstore --release --test throughput -- --ignored --nocapture`.
//! `READSTORE_BENCH_ACCOUNTS` (1000), `READSTORE_BENCH_VERSIONS` (700), `READSTORE_BENCH_BATCH`
//! (5000, `batch` path only), `READSTORE_BENCH_SEEN_STEP_SECS` (0: every event seen in the same
//! moment, so nothing prunes) and `READSTORE_BENCH_PATH` (`event`: `Handler::handle` per event;
//! `batch`: `Handler::handle_batch` on `READSTORE_BENCH_BATCH` messages at a time) shape the run.
use jiff::civil::Date;
use jiff::{SignedDuration, Timestamp};
use readstore::handler::{Handler, Msg};
use readstore::store::ReadStore;
use serde_json::json;
use std::sync::Arc;
use std::time::Instant;
use testcontainers::ImageExt;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::mongo::Mongo;
use uuid::Uuid;

/// Versions per throughput window.
const WINDOW: usize = 100;

fn env(k: &str, d: u64) -> u64 {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

/// Version 1 opens the account, every tenth closes a day, the rest deposit 10.
fn event(id: i64, version: i64, booked: Date, txn: Uuid) -> Vec<u8> {
    let mut m = json!({
        "event_id": format!("{id}:{version}"), "account_id": id, "transit_id": (id % 2) as i32 + 1,
        "version": version, "booking_date": booked.to_string(),
        "recorded_at": "2027-01-04T10:00:00Z", "prev_hash": null,
    });
    let f = if version == 1 {
        json!({ "event_type": "account_opened", "product": "savings", "product_version": 2,
                "opened_on": booked.to_string(), "txn_id": txn })
    } else if version % 10 == 0 {
        // deposits before this version: all but the opening and the earlier day closes
        let deposits = version - 1 - version / 10;
        json!({ "event_type": "day_closed", "day": booked.to_string(), "late": false,
                "positions": {
                    "balance": (deposits * 10).to_string(), "interest_paid": "0",
                    "tax_withheld": "0", "fees_charged": "0", "fees_waived": "0",
                } })
    } else {
        json!({ "event_type": "deposited", "value_date": booked.to_string(),
                "posting_type": "deposit", "amount": "10", "adjustment": false,
                "sequence": version, "parent_sequence": null, "txn_id": null })
    };
    m.as_object_mut()
        .unwrap()
        .extend(f.as_object().unwrap().clone());
    m.to_string().into_bytes()
}

#[tokio::test]
#[ignore = "a benchmark: run it with --ignored --nocapture"]
async fn handle_and_store_rate() {
    let accounts = env("READSTORE_BENCH_ACCOUNTS", 1000) as i64;
    let versions = env("READSTORE_BENCH_VERSIONS", 700) as i64;
    let batch = env("READSTORE_BENCH_BATCH", 5000) as usize;
    let step = SignedDuration::from_secs(env("READSTORE_BENCH_SEEN_STEP_SECS", 0) as i64);
    let path = std::env::var("READSTORE_BENCH_PATH").unwrap_or_else(|_| "event".into());
    let batched = match path.as_str() {
        "event" => false,
        "batch" => true,
        other => panic!("READSTORE_BENCH_PATH must be event or batch, not {other}"),
    };
    assert!(batch >= 1, "READSTORE_BENCH_BATCH must be at least 1");

    let mongo = Mongo::default().with_tag("7.0").start().await.unwrap();
    let port = mongo.get_host_port_ipv4(27017).await.unwrap();
    let client = mongodb::Client::with_uri_str(format!("mongodb://127.0.0.1:{port}"))
        .await
        .unwrap();
    let store = ReadStore::new(client, "readstore").await.unwrap();
    let product = {
        let p = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../products/everyday_savings.v2.json");
        Arc::new(ledger::product::load(&p).unwrap())
    };
    // the ledger is connected lazily, and nothing repairs: each version follows the last
    let mut handler = Handler::new(
        store,
        "postgres://ledger_repair:repair@127.0.0.1:1/postgres",
        product.product().clone(),
    )
    .await
    .unwrap();

    let t0: Timestamp = "2027-01-04T10:00:00Z".parse().unwrap();
    let first = Date::new(2027, 1, 1).unwrap();
    let txn = Uuid::now_v7();
    // Kafka's order across accounts: round-robin, each account's versions in order
    let total = (accounts * versions) as usize;
    let started = Instant::now();
    let mut window = Instant::now();
    // the batch path's messages not handled yet, and the next offset
    let mut pending: Vec<Msg> = Vec::new();
    let mut offset = 0;
    println!("versions,events,window_ev_per_s,overall_ev_per_s");
    for v in 1..=versions {
        let seen = t0 + step * v as i32;
        let booked = first
            .checked_add(SignedDuration::from_hours(24 * (v / 10)))
            .unwrap();
        let window_ends = (v as usize).is_multiple_of(WINDOW) || v == versions;
        for id in 1..=accounts {
            let bytes = event(id, v, booked, txn);
            if !batched {
                handler
                    .handle(&id.to_string(), &bytes, seen, seen)
                    .await
                    .unwrap();
                continue;
            }
            pending.push(Msg {
                key: id.to_string(),
                value: bytes,
                seen,
                partition: 0,
                offset,
                stamps: stages::EventStamps::default(),
                received_us: 0,
            });
            offset += 1;
            // full batches as they fill; at a window's end, the rest too
            let last = id == accounts && window_ends;
            while pending.len() >= batch || (last && !pending.is_empty()) {
                let n = pending.len().min(batch);
                let b = handler.handle_batch(&pending[..n], seen).await.unwrap();
                assert!(b.handled > 0, "a batch handled nothing");
                pending.drain(..b.handled);
            }
        }
        if window_ends {
            let in_window = if (v as usize).is_multiple_of(WINDOW) {
                WINDOW
            } else {
                v as usize % WINDOW
            };
            let events = (v * accounts) as usize;
            println!(
                "{v},{events},{:.0},{:.0}",
                (in_window as i64 * accounts) as f64 / window.elapsed().as_secs_f64(),
                events as f64 / started.elapsed().as_secs_f64()
            );
            window = Instant::now();
        }
    }
    let secs = started.elapsed().as_secs_f64();
    println!(
        "total {total} events in {secs:.1}s: {:.0} events/s",
        total as f64 / secs
    );
}
