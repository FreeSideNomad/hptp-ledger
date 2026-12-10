#![allow(dead_code)]
use ledger::db;
use ledger::prepared::Prepared;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use tokio_postgres::Client;
use transaction_rules::Date;

pub const TRANSIT: i32 = 1;
pub const TIME_ZONE: &str = "America/Toronto";

pub struct Db {
    pub client: Client,
    /// `client`'s statement cache, on or off by [`prepared_on`].
    pub prepared: Prepared,
    pub url: String,
    _container: ContainerAsync<Postgres>,
}

/// A migrated PostgreSQL 17 with transit 1 (Toronto, completed through 31 December 2026).
pub async fn start() -> Db {
    let container = Postgres::default()
        .with_tag("17-alpine")
        .start()
        .await
        .unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    let mut client = db::connect(&url).await.unwrap();
    db::migrate(&mut client).await.unwrap();
    ledger::testing::capture_outbox(&client).await.unwrap();
    client
        .execute(
            "INSERT INTO transit (id, time_zone) VALUES ($1, $2)",
            &[&TRANSIT, &TIME_ZONE],
        )
        .await
        .unwrap();
    Db {
        client,
        prepared: Prepared::new(prepared_on()),
        url,
        _container: container,
    }
}

/// Whether the suites that run commands through [`Db::prepared`] (`tests/commands.rs`) run
/// with the statement cache: `PREPARED_STATEMENTS=on` in the test's environment; unset or `off`
/// is today's prepare per query. Anything else fails the test, so a typo never passes silently.
pub fn prepared_on() -> bool {
    match std::env::var("PREPARED_STATEMENTS").as_deref() {
        Err(_) | Ok("off") => false,
        Ok("on") => true,
        Ok(other) => panic!("PREPARED_STATEMENTS={other:?}: on or off"),
    }
}

pub fn d(y: i16, m: i8, day: i8) -> Date {
    Date::new(y, m, day).unwrap()
}

/// The outbox payloads of an account, in version order.
pub async fn events(c: &Client, account_id: i64) -> Vec<serde_json::Value> {
    c.query(
        "SELECT payload::jsonb FROM test.outbox WHERE account_id = $1 ORDER BY (payload::jsonb->>'version')::bigint",
        &[&account_id],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| r.get(0))
    .collect()
}

/// The event types of an account's events, in version order.
pub async fn event_types(c: &Client, account_id: i64) -> Vec<String> {
    events(c, account_id)
        .await
        .iter()
        .map(|e| e["event_type"].as_str().unwrap().to_string())
        .collect()
}

// ---- products (Task 2) ----

use transaction_rules::{AccountType, AccountTypeRuntime};

pub fn product_path(file: &str) -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../products")
        .join(file)
}

/// Everyday Savings version 2.
pub fn v2() -> AccountTypeRuntime {
    ledger::product::load(&product_path("everyday_savings.v2.json")).unwrap()
}

/// Version 2 with its accrual expression rewritten by `change`: same version and shape.
fn accrual_changed(change: impl Fn(&str) -> String) -> AccountTypeRuntime {
    let json = std::fs::read_to_string(product_path("everyday_savings.v2.json")).unwrap();
    let mut p: serde_json::Value = serde_json::from_str(&json).unwrap();
    for s in p["scheduled_transactions"].as_array_mut().unwrap() {
        if s["transaction_type"] == "accrual" {
            let e = s["amount_expression"].as_str().unwrap().to_string();
            s["amount_expression"] = change(&e).into();
        }
    }
    let p: AccountType = serde_json::from_value(p).unwrap();
    AccountTypeRuntime::new(p).unwrap()
}

/// Version 2 with a broken accrual: its day-end fails while the balance is over 900,000.00.
/// Same version and shape, so `v2()` loads its accounts: that is the operator's fix.
pub fn broken_v2() -> AccountTypeRuntime {
    accrual_changed(|e| format!("{e} / (account.balance > 900000 ? 0 : 1)"))
}

/// A partial fix of `broken_v2`: the day-end works until interest has been accrued, then fails.
pub fn partly_fixed_v2() -> AccountTypeRuntime {
    accrual_changed(|e| format!("{e} / (account.accrued > 0 ? 0 : 1)"))
}

/// Version 2 with the accrual doubled: same version and shape, other formulas.
pub fn doubled_v2() -> AccountTypeRuntime {
    accrual_changed(|e| format!("({e}) * 2"))
}

// ---- the simulated clock (Task 3) ----

use ledger::clock::{self, Clock};

pub const SIM: Clock = Clock::Simulated;

/// Set the simulated clock to `local` (`YYYY-MM-DDTHH:MM`) in Toronto.
pub async fn at(c: &Client, local: &str) {
    let instant = format!("{local}:00[{TIME_ZONE}]")
        .parse::<jiff::ZonedDateTime>()
        .unwrap()
        .timestamp();
    clock::set(c, instant).await.unwrap();
}
