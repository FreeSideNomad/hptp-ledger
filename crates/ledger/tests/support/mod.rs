#![allow(dead_code)]
use ledger::db;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use tokio_postgres::Client;
use transaction_rules::Date;

pub const TRANSIT: i32 = 1;
pub const TIME_ZONE: &str = "America/Toronto";

pub struct Db {
    pub client: Client,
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
    client
        .execute(
            "INSERT INTO transit (id, time_zone) VALUES ($1, $2)",
            &[&TRANSIT, &TIME_ZONE],
        )
        .await
        .unwrap();
    Db {
        client,
        url,
        _container: container,
    }
}

pub fn d(y: i16, m: i8, day: i8) -> Date {
    Date::new(y, m, day).unwrap()
}

/// The outbox payloads of an account, in version order.
pub async fn events(c: &Client, account_id: i64) -> Vec<serde_json::Value> {
    c.query(
        "SELECT payload FROM outbox WHERE account_id = $1 ORDER BY (payload->>'version')::bigint",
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
