#![allow(dead_code)]

use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use tokio_postgres::Client;

pub const TRANSIT: i32 = 1;
pub const TIME_ZONE: &str = "America/Toronto";

pub struct Db {
    pub client: Client,
    pub url: String,
    _container: ContainerAsync<Postgres>,
}

/// PostgreSQL 17 with pgmq 1.13.2 and the ledger's schema, with transit 1 in Toronto.
pub async fn start_db() -> Db {
    let container = Postgres::default()
        .with_name("ghcr.io/pgmq/pg17-pgmq")
        .with_tag("v1.13.2")
        .start()
        .await
        .unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    let mut client = ledger::db::connect(&url).await.unwrap();
    ledger::db::migrate(&mut client).await.unwrap();
    ledger::open::create_transit(&client, TRANSIT, TIME_ZONE)
        .await
        .unwrap();
    Db {
        client,
        url,
        _container: container,
    }
}

/// An outbox row as the ledger writes it, with a small payload naming its account and version.
pub async fn insert(c: &impl tokio_postgres::GenericClient, account_id: i64, version: i64) {
    let payload = serde_json::json!({ "account_id": account_id, "version": version });
    c.execute(
        "INSERT INTO outbox (event_id, account_id, transit_id, payload) VALUES ($1, $2, $3, $4)",
        &[
            &format!("{account_id}:{version}"),
            &account_id,
            &TRANSIT,
            &payload,
        ],
    )
    .await
    .unwrap();
}

/// The event ids of the rows not sent yet, in id order.
pub async fn unsent_ids(c: &Client) -> Vec<String> {
    c.query(
        "SELECT event_id FROM outbox WHERE sent_at IS NULL ORDER BY id",
        &[],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| r.get(0))
    .collect()
}

/// Poll `check` every 50 ms for up to 20 s.
pub async fn eventually<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    for _ in 0..400 {
        if check().await {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("not within 20 s: {what}");
}
