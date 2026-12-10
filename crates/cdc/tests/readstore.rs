//! The read store end to end: the ledger, Debezium and Kafka in containers, MongoDB beside them,
//! and `readstore::consumer::run` following the ledger (plan 7, Task 5).
mod support;

use ledger::clock::Clock;
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use mongodb::bson::Bson;
use readstore::config::Config;
use readstore::handler::Handler;
use readstore::store::{self, ReadStore};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::sync::Arc;
use std::time::Duration;
use support::{Cluster, TIME_ZONE};
use testcontainers::ImageExt;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::mongo::Mongo;
use tokio::sync::watch;
use tokio_postgres::Client;
use transaction_rules::AccountTypeRuntime;
use uuid::Uuid;

const PRODUCT: &str = "../../products/everyday_savings.v2.json";

async fn at(c: &Client, local: &str) {
    let instant = format!("{local}:00[{TIME_ZONE}]")
        .parse::<jiff::ZonedDateTime>()
        .unwrap()
        .timestamp();
    ledger::clock::set(c, instant).await.unwrap();
}

fn product_path() -> String {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(PRODUCT)
        .to_string_lossy()
        .into_owned()
}

async fn deposit(c: &mut Client, rt: &AccountTypeRuntime, account_id: i64) {
    let cmd = Posting {
        txn_id: Uuid::now_v7(),
        account_id,
        kind: Kind::Deposit,
        amount: dec!(100),
        value_date: "2027-01-04".parse().unwrap(),
        accepted_on: None,
    };
    commands::post(c, rt, Clock::Simulated, &cmd, Stamps::NONE)
        .await
        .unwrap();
}

async fn ledger_version(c: &Client, id: i64) -> i64 {
    c.query_one("SELECT version FROM account WHERE id = $1", &[&id])
        .await
        .unwrap()
        .get(0)
}

/// The balance-affecting postings the ledger holds for `account`: (sequence, amount).
async fn ledger_postings(c: &Client, rt: &AccountTypeRuntime, account: i64) -> Vec<(i64, Decimal)> {
    let p = rt.product();
    c.query(
        "SELECT sequence, amount, txn_type, adjustment FROM ledger_entry
         WHERE account_id = $1 ORDER BY sequence",
        &[&account],
    )
    .await
    .unwrap()
    .iter()
    .filter(|r| {
        let name = p.transaction_type_name(r.get::<_, i16>(2) as u16).unwrap();
        let (t, item) = ledger::events::posting_event_type(name, r.get(3)).unwrap();
        readstore::body::balance_affecting(t, item)
    })
    .map(|r| (r.get(0), r.get(1)))
    .collect()
}

async fn store_postings(s: &ReadStore, account: i64) -> Vec<(i64, Decimal)> {
    s.postings(account)
        .await
        .unwrap()
        .iter()
        .map(|p| {
            let Bson::Decimal128(x) = p.get("amount").unwrap() else {
                panic!("amount")
            };
            (
                p.get_i64("sequence").unwrap(),
                store::from_decimal128(*x).unwrap(),
            )
        })
        .collect()
}

/// Run the consumer in a task until every account in `wanted` reaches its version, then stop
/// it; returns the handler.
async fn run_until(
    handler: Handler,
    config: &Config,
    store: &ReadStore,
    wanted: &[(i64, i64)],
) -> Handler {
    let (stop, rx) = watch::channel(false);
    let config = config.clone();
    let task = tokio::spawn(async move {
        let mut handler = handler;
        readstore::consumer::run(&mut handler, &config, rx)
            .await
            .unwrap();
        handler
    });
    support::eventually("the read store reaches the ledger", || async {
        for (id, v) in wanted {
            match store.account(*id).await.unwrap() {
                Some(d) if d.progress.last == *v => {}
                _ => return false,
            }
        }
        true
    })
    .await;
    stop.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(30), task)
        .await
        .expect("the consumer stops within 30 s")
        .unwrap()
}

#[tokio::test]
async fn the_read_store_follows_the_ledger_through_kafka() {
    let mut cl: Cluster = support::start().await;
    let mongo = Mongo::default().with_tag("7.0").start().await.unwrap();
    let mongo_uri = format!(
        "mongodb://127.0.0.1:{}",
        mongo.get_host_port_ipv4(27017).await.unwrap()
    );
    let rt = Arc::new(ledger::product::load(std::path::Path::new(&product_path())).unwrap());

    at(&cl.client, "2027-01-04T10:00").await;
    let mut accounts = Vec::new();
    for _ in 0..3 {
        let cmd = OpenAccount {
            txn_id: Uuid::now_v7(),
            transit_id: support::TRANSIT,
        };
        accounts.push(
            open::open_account(&mut cl.client, &rt, Clock::Simulated, &cmd, Stamps::NONE)
                .await
                .unwrap()
                .account_id,
        );
    }
    let mut tasks = Vec::new();
    for _ in 0..4 {
        let (url, rt, accounts) = (cl.db_url.clone(), rt.clone(), accounts.clone());
        tasks.push(tokio::spawn(async move {
            let mut c = ledger::db::connect(&url).await.unwrap();
            for i in 0..6 {
                deposit(&mut c, &rt, accounts[i % accounts.len()]).await;
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    at(&cl.client, "2027-01-06T09:00").await;
    for id in &accounts {
        ledger::catch_up::catch_up(&mut cl.client, &rt, Clock::Simulated, *id)
            .await
            .unwrap();
    }

    let config = Config {
        brokers: cl.brokers.clone(),
        topic: "events".into(),
        group_id: "readstore-test".into(),
        mongodb_uri: mongo_uri.clone(),
        mongodb_database: "readstore".into(),
        ledger_repair_url: cl.repair_url.clone(),
        product_path: product_path(),
        metrics_addr: None,
        batch: readstore::config::DEFAULT_BATCH,
    };
    let client = mongodb::Client::with_uri_str(&mongo_uri).await.unwrap();
    let store = ReadStore::new(client, "readstore").await.unwrap();
    let handler = Handler::new(store.clone(), &cl.repair_url, rt.product().clone())
        .await
        .unwrap();
    let mut wanted = Vec::new();
    for id in &accounts {
        wanted.push((*id, ledger_version(&cl.client, *id).await));
    }
    let started = std::time::Instant::now();
    let handler = run_until(handler, &config, &store, &wanted).await;
    eprintln!(
        "followed {} events in {:?}",
        handler.counts().applied,
        started.elapsed()
    );
    for id in &accounts {
        assert_eq!(
            store_postings(&store, *id).await,
            ledger_postings(&cl.client, &rt, *id).await
        );
        assert!(
            store
                .account(*id)
                .await
                .unwrap()
                .unwrap()
                .progress
                .diverged
                .is_none()
        );
    }
    assert!(store.diverged().await.unwrap().is_empty());
    assert_eq!(handler.counts().repairs, 0);

    // the same group again, with a new handler: only the new events
    let a = accounts[0];
    let before = ledger_version(&cl.client, a).await;
    at(&cl.client, "2027-01-06T10:00").await;
    deposit(&mut cl.client, &rt, a).await;
    let after = ledger_version(&cl.client, a).await;
    let handler = Handler::new(store.clone(), &cl.repair_url, rt.product().clone())
        .await
        .unwrap();
    let handler = run_until(handler, &config, &store, &[(a, after)]).await;
    let counts = handler.counts();
    assert_eq!(counts.applied, (after - before) as u64, "{counts:?}");
    assert_eq!(counts.duplicates, 0, "{counts:?}");
    assert_eq!(counts.repairs, 0, "{counts:?}");
    assert_eq!(
        store_postings(&store, a).await,
        ledger_postings(&cl.client, &rt, a).await
    );
}
