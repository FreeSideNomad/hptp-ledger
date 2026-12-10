//! The archiver end to end (plan 6): the ledger, Debezium, Kafka and MinIO in containers. The
//! archive holds the bytes the ledger wrote, so its chain can be checked again from it, and a
//! rewritten version is kept twice and found.
//!
//! One test, in two steps, so the cluster starts once.
mod support;

use archiver::archive::{self, ArchiveError, TOPIC};
use archiver::audit::{self, Finding};
use archiver::config::Config;
use archiver::event::Row;
use archiver::{connect, testing};
use ledger::clock::Clock;
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rust_decimal_macros::dec;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use support::{Cluster, TIME_ZONE, eventually};
use tokio::sync::oneshot;
use tokio_postgres::Client;
use transaction_rules::AccountTypeRuntime;
use uuid::Uuid;

async fn at(c: &Client, local: &str) {
    let instant = format!("{local}:00[{TIME_ZONE}]")
        .parse::<jiff::ZonedDateTime>()
        .unwrap()
        .timestamp();
    ledger::clock::set(c, instant).await.unwrap();
}

fn product() -> Arc<AccountTypeRuntime> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../products/everyday_savings.v2.json");
    Arc::new(ledger::product::load(&path).unwrap())
}

async fn open_account(cl: &mut Cluster, rt: &AccountTypeRuntime) -> i64 {
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: support::TRANSIT,
    };
    open::open_account(&mut cl.client, rt, Clock::Simulated, &cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id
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

/// Three accounts, deposits from four connections at once, and a day-end.
async fn ledger_with_events(cl: &mut Cluster) -> Vec<i64> {
    let rt = product();
    at(&cl.client, "2027-01-04T10:00").await;
    let mut accounts = Vec::new();
    for _ in 0..3 {
        accounts.push(open_account(cl, &rt).await);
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
    accounts
}

/// The bytes the ledger wrote for `account`'s `version`.
async fn stored(c: &Client, account: i64, version: i64) -> String {
    c.query_one(
        "SELECT payload FROM test.outbox
         WHERE account_id = $1 AND (payload::jsonb->>'version')::bigint = $2",
        &[&account, &version],
    )
    .await
    .unwrap()
    .get(0)
}

/// Produce `value` to `events` keyed by `account`, as Debezium's Java producer would partition
/// it.
async fn produce(brokers: &str, account: i64, value: &str) {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("partitioner", "murmur2_random")
        .create()
        .unwrap();
    let key = account.to_string();
    producer
        .send(
            FutureRecord::to(TOPIC).key(&key).payload(value),
            Duration::from_secs(10),
        )
        .await
        .map_err(|(e, _)| e)
        .unwrap();
}

/// Every archived row, read back from the bucket.
async fn archived(store: &dyn object_store::ObjectStore) -> Vec<Row> {
    testing::files(store)
        .await
        .into_values()
        .flat_map(|(_, rows)| rows)
        .collect()
}

/// Wait until the archiver has committed every partition to its end and the archive holds
/// every payload in `expected`.
async fn archived_up_to(
    brokers: &str,
    store: &dyn object_store::ObjectStore,
    expected: &BTreeSet<String>,
) {
    eventually(
        "the archive holds every event and its offsets are committed",
        || async {
            let payloads: BTreeSet<String> = archived(store)
                .await
                .into_iter()
                .map(|r| r.payload)
                .collect();
            let high = testing::high_watermarks(brokers).await;
            expected.is_subset(&payloads)
                && testing::committed(brokers, "archiver").await
                    == high.iter().map(|&h| Some(h)).collect::<Vec<_>>()
        },
    )
    .await;
}

#[tokio::test]
async fn the_archive_holds_the_ledgers_bytes_and_finds_a_rewritten_version() {
    let (mut cl, minio) = tokio::join!(support::start(), testing::minio("archive"));
    let accounts = ledger_with_events(&mut cl).await;

    let config = Config {
        brokers: cl.brokers.clone(),
        group: "archiver".into(),
        bucket: minio.bucket.clone(),
        endpoint: Some(minio.endpoint.clone()),
        max_events: 100,
        max_age: Duration::from_secs(1),
        metrics_addr: None,
    };
    let store = connect::store(&config, minio.builder()).unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let task = {
        let store = store.clone();
        tokio::spawn(async move {
            let consumer = connect::consumer(&config).unwrap();
            archive::run(&config, &consumer, store.as_ref(), async {
                let _ = stopped.await;
            })
            .await
        })
    };

    // Step 1: the archive holds exactly the ledger's bytes, and its chain checks out.
    let written: BTreeSet<String> = support::written(&cl.client)
        .await
        .into_iter()
        .map(|(_, payload)| payload)
        .collect();
    archived_up_to(&cl.brokers, store.as_ref(), &written).await;
    let rows = archived(store.as_ref()).await;
    let payloads: BTreeSet<String> = rows.iter().map(|r| r.payload.clone()).collect();
    assert_eq!(
        payloads, written,
        "the archive holds the ledger's bytes, and nothing else"
    );
    for r in &rows {
        assert_eq!(r.hash, ledger::events::hash(r.payload.as_bytes()));
    }
    assert_eq!(audit::check(&rows), vec![]);

    // Step 2: a rewritten version (a copy of an older version with other bytes) is kept beside
    // the first copy and found.
    let a = accounts[0];
    let n: i64 = cl
        .client
        .query_one("SELECT version FROM account WHERE id = $1", &[&a])
        .await
        .unwrap()
        .get(0);
    let mut rewritten: serde_json::Value =
        serde_json::from_str(&stored(&cl.client, a, n - 1).await).unwrap();
    rewritten["recorded_at"] = "2027-01-04T23:59:59Z".into();
    let rewritten = rewritten.to_string();
    produce(&cl.brokers, a, &rewritten).await;
    let mut expected = written.clone();
    expected.insert(rewritten.clone());
    archived_up_to(&cl.brokers, store.as_ref(), &expected).await;

    let _ = stop.send(());
    let stopped: Result<(), ArchiveError> = task.await.unwrap();
    stopped.unwrap();

    let rows = archived(store.as_ref()).await;
    let copies: BTreeSet<&str> = rows
        .iter()
        .filter(|r| r.account_id == a && r.version == n - 1)
        .map(|r| r.hash.as_str())
        .collect();
    assert_eq!(
        copies.len(),
        2,
        "both copies of version {} are archived",
        n - 1
    );
    assert_eq!(
        audit::check(&rows),
        vec![Finding::Rewritten {
            account_id: a,
            version: n - 1,
            hashes: copies.iter().map(|h| h.to_string()).collect(),
        }]
    );
    // a rebuild reads the rewrite, which supersedes version n too: the stale tail
    let resolved: Vec<Row> = audit::resolve(&rows)
        .into_iter()
        .filter(|r| r.account_id == a)
        .collect();
    assert_eq!(resolved.last().unwrap().payload, rewritten);
}
