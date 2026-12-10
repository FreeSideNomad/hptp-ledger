//! The GL's handling and storing rate, against PostgreSQL in a container (gl-perf). Not a
//! correctness test: `cargo test -p gl --release --test throughput -- --ignored --nocapture`.
//! `GL_BENCH_ACCOUNTS` (1000), `GL_BENCH_VERSIONS` (300), `GL_BENCH_BATCH` (500) and
//! `GL_BENCH_SEEN_STEP_SECS` (0: every event read in the same wall-clock moment, as in a load
//! run, where the 8-day hash window never prunes) shape the run; `GL_BENCH_SQL` is run after
//! the migration.
use completeness::AccountProgress;
use gl::held::Held;
use gl::rules::Rules;
use gl::state::{LedgerRead, State};
use gl::store::{self, Loaded};
use jiff::civil::Date;
use jiff::{SignedDuration, Timestamp};
use ledger::LedgerError;
use ledger::repair::AccountSnapshot;
use serde_json::json;
use std::time::{Duration, Instant};
use testcontainers::ImageExt;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::postgres::Postgres;

struct NoLedger;

impl LedgerRead for NoLedger {
    async fn read(&mut self, _: i64, _: Date) -> Result<Option<AccountSnapshot>, LedgerError> {
        Err(LedgerError::Engine("no repairs in the bench".into()))
    }
}

fn env(k: &str, d: u64) -> u64 {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

fn event(id: i64, version: i64, booked: Date) -> Vec<u8> {
    let mut m = json!({
        "event_id": format!("{id}:{version}"), "account_id": id, "transit_id": (id % 2) as i32 + 1,
        "version": version, "booking_date": booked.to_string(),
        "recorded_at": "2027-01-04T10:00:00Z", "prev_hash": null,
    });
    let f = if version == 1 {
        json!({ "event_type": "account_opened", "product": "savings", "product_version": 2,
                "opened_on": booked.to_string(), "txn_id": null })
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
    let accounts = env("GL_BENCH_ACCOUNTS", 1000) as i64;
    let versions = env("GL_BENCH_VERSIONS", 300) as i64;
    let batch = env("GL_BENCH_BATCH", 500) as usize;
    let step = SignedDuration::from_secs(env("GL_BENCH_SEEN_STEP_SECS", 0) as i64);

    let container = Postgres::default()
        .with_tag("17-alpine")
        .start()
        .await
        .unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let mut gl = ledger::db::connect(&format!(
        "postgres://postgres:postgres@127.0.0.1:{port}/postgres"
    ))
    .await
    .unwrap();
    store::migrate(&mut gl).await.unwrap();
    if let Ok(sql) = std::env::var("GL_BENCH_SQL") {
        gl.batch_execute(&sql).await.unwrap();
    }

    let dir = std::env::temp_dir().join(format!("gl-bench-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("r.json"), r#"{"rules":[]}"#).unwrap();
    let rules = Rules::load(&dir.join("r.json")).unwrap();
    let mut state = State::new(Held::new(Loaded::default(), None), rules);
    let mut ledger = NoLedger;

    let t0: Timestamp = "2027-01-04T10:00:00Z".parse().unwrap();
    let first = Date::new(2027, 1, 1).unwrap();
    // Kafka's order across accounts: round-robin, each account's versions in order
    let mut pending: Vec<(i64, i64)> = Vec::new();
    for v in 1..=versions {
        for id in 1..=accounts {
            pending.push((id, v));
        }
    }
    let total = pending.len();
    let (mut handle_t, mut commit_t) = (Duration::ZERO, Duration::ZERO);
    let started = Instant::now();
    let mut window = Instant::now();
    let mut window_n = 0usize;
    println!("events,handle_ms,commit_ms,window_ev_per_s,progress_json_bytes");
    for (n, chunk) in pending.chunks(batch).enumerate() {
        let a = Instant::now();
        for (id, v) in chunk {
            let seen = t0 + step * *v as i32;
            let booked = first
                .checked_add(SignedDuration::from_hours(24 * (*v / 10)))
                .unwrap();
            let bytes = event(*id, *v, booked);
            state
                .handle(&mut ledger, &id.to_string(), &bytes, seen, seen)
                .await
                .unwrap();
        }
        let b = Instant::now();
        state.commit(&mut gl).await.unwrap();
        let c = Instant::now();
        handle_t += b - a;
        commit_t += c - b;
        window_n += chunk.len();
        let done = (n + 1) * batch;
        if done.is_multiple_of(20_000) || done >= total {
            let size = state
                .held
                .get(1)
                .map(|p: &AccountProgress| serde_json::to_vec(p).unwrap().len())
                .unwrap_or(0);
            println!(
                "{},{},{},{:.0},{}",
                done.min(total),
                handle_t.as_millis(),
                commit_t.as_millis(),
                window_n as f64 / window.elapsed().as_secs_f64(),
                size
            );
            window = Instant::now();
            window_n = 0;
        }
    }
    let secs = started.elapsed().as_secs_f64();
    println!(
        "total {total} events in {secs:.1}s: {:.0} events/s (handle {}ms, commit {}ms)",
        total as f64 / secs,
        handle_t.as_millis(),
        commit_t.as_millis()
    );
}
