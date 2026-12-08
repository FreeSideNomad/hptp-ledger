//! PostgreSQL 17 (the ledger, migrated, with `test.outbox` and the repair role) and MongoDB 7.0
//! in containers, a `Handler` and its store. Events are written by the ledger itself.
#![allow(dead_code)]
use jiff::Timestamp;
use ledger::clock::{self, Clock};
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use readstore::handler::{Handler, Outcome};
use readstore::store::ReadStore;
use rust_decimal::Decimal;
use std::sync::Arc;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::mongo::Mongo;
use testcontainers_modules::postgres::Postgres;
use tokio_postgres::Client;
use transaction_rules::AccountTypeRuntime;
use uuid::Uuid;

pub const TRANSIT: i32 = 1;
pub const TIME_ZONE: &str = "America/Toronto";
pub const SIM: Clock = Clock::Simulated;

pub struct Env {
    /// The ledger, as its owner.
    pub client: Client,
    pub repair_url: String,
    pub mongo_uri: String,
    pub rt: Arc<AccountTypeRuntime>,
    pub store: ReadStore,
    pub handler: Handler,
    _pg: ContainerAsync<Postgres>,
    _mongo: ContainerAsync<Mongo>,
}

pub fn product() -> Arc<AccountTypeRuntime> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../products/everyday_savings.v2.json");
    Arc::new(ledger::product::load(&path).unwrap())
}

pub async fn start() -> Env {
    let (pg, mongo) = tokio::join!(
        Postgres::default().with_tag("17-alpine").start(),
        Mongo::default().with_tag("7.0").start()
    );
    let (pg, mongo) = (pg.unwrap(), mongo.unwrap());
    let port = pg.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    let mut client = ledger::db::connect(&url).await.unwrap();
    ledger::db::migrate(&mut client).await.unwrap();
    ledger::testing::capture_outbox(&client).await.unwrap();
    client
        .batch_execute(
            "CREATE ROLE ledger_repair LOGIN PASSWORD 'repair';
             GRANT SELECT ON account, ledger_entry TO ledger_repair;",
        )
        .await
        .unwrap();
    open::create_transit(&client, TRANSIT, TIME_ZONE)
        .await
        .unwrap();
    let repair_url = format!("postgres://ledger_repair:repair@127.0.0.1:{port}/postgres");
    let mongo_port = mongo.get_host_port_ipv4(27017).await.unwrap();
    let mongo_uri = format!("mongodb://127.0.0.1:{mongo_port}");
    let store = store(&mongo_uri).await;
    let rt = product();
    let handler = Handler::new(store.clone(), &repair_url, rt.product().clone())
        .await
        .unwrap();
    Env {
        client,
        repair_url,
        mongo_uri,
        rt,
        store,
        handler,
        _pg: pg,
        _mongo: mongo,
    }
}

pub async fn store(uri: &str) -> ReadStore {
    let client = mongodb::Client::with_uri_str(uri).await.unwrap();
    ReadStore::new(client, "readstore").await.unwrap()
}

/// Set the simulated clock to `local` (`YYYY-MM-DDTHH:MM`) in Toronto.
pub async fn at(c: &Client, local: &str) {
    let instant = format!("{local}:00[{TIME_ZONE}]")
        .parse::<jiff::ZonedDateTime>()
        .unwrap()
        .timestamp();
    clock::set(c, instant).await.unwrap();
}

pub async fn open_account(env: &mut Env) -> i64 {
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: TRANSIT,
    };
    open::open_account(&mut env.client, &env.rt, SIM, &cmd)
        .await
        .unwrap()
        .account_id
}

pub async fn post(env: &mut Env, account_id: i64, kind: Kind, amount: Decimal, value_date: &str) {
    let cmd = Posting {
        txn_id: Uuid::now_v7(),
        account_id,
        kind,
        amount,
        value_date: value_date.parse().unwrap(),
        accepted_on: None,
    };
    commands::post(&mut env.client, &env.rt, SIM, &cmd)
        .await
        .unwrap();
}

pub async fn sweep(env: &mut Env, account_id: i64) {
    ledger::catch_up::catch_up(&mut env.client, &env.rt, SIM, account_id)
        .await
        .unwrap();
}

/// The account's events from `test.outbox`, in version order.
pub async fn outbox(c: &Client, account: i64) -> Vec<Vec<u8>> {
    c.query(
        "SELECT payload FROM test.outbox WHERE account_id = $1
         ORDER BY (payload::jsonb->>'version')::bigint",
        &[&account],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| r.get::<_, String>(0).into_bytes())
    .collect()
}

/// The account's version in the ledger.
pub async fn ledger_version(c: &Client, account: i64) -> i64 {
    c.query_one("SELECT version FROM account WHERE id = $1", &[&account])
        .await
        .unwrap()
        .get(0)
}

/// An ordinary instant for `seen` and `now`.
pub fn t0() -> Timestamp {
    "2027-01-04T15:00:00Z".parse().unwrap()
}

/// Hand `events` of `account` to `handler`, each at `t0`, returning the outcomes.
pub async fn hand(handler: &mut Handler, account: i64, events: &[Vec<u8>]) -> Vec<Outcome> {
    let mut out = Vec::new();
    for e in events {
        out.push(
            handler
                .handle(&account.to_string(), e, t0(), t0())
                .await
                .unwrap(),
        );
    }
    out
}

/// A copy of `event` with `field` set to `value`.
pub fn with(event: &[u8], field: &str, value: serde_json::Value) -> Vec<u8> {
    let mut v: serde_json::Value = serde_json::from_slice(event).unwrap();
    v[field] = value;
    v.to_string().into_bytes()
}
