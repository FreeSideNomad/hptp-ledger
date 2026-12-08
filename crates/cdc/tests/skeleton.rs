//! The walking skeleton end to end (plan 5s): the ledger, Debezium and Kafka in containers, the
//! bare consumer checking the chain and repairing from the ledger, and the reconciliation stub.
mod support;

use ledger::clock::Clock;
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rust_decimal_macros::dec;
use skeleton::consumer::{Consumer, Outcome};
use skeleton::recon;
use std::sync::Arc;
use std::time::Duration;
use support::{Cluster, TIME_ZONE};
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
    open::open_account(&mut cl.client, rt, Clock::Simulated, &cmd)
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
    commands::post(c, rt, Clock::Simulated, &cmd).await.unwrap();
}

/// The cluster, a product, three accounts with deposits from four connections at once and a
/// day-end, and a consumer that has read every event.
async fn caught_up() -> (Cluster, Arc<AccountTypeRuntime>, Vec<i64>, Consumer) {
    let mut cl = support::start().await;
    let rt = product();
    at(&cl.client, "2027-01-04T10:00").await;
    let mut accounts = Vec::new();
    for _ in 0..3 {
        accounts.push(open_account(&mut cl, &rt).await);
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
    let mut consumer = Consumer::new(rt.product().clone(), &cl.repair_url, &cl.brokers)
        .await
        .unwrap();
    let versions = ledger_versions(&cl.client, &accounts).await;
    run_until(&mut consumer, |c| {
        versions.iter().all(|(id, v)| c.last(*id) == Some(*v))
    })
    .await;
    (cl, rt, accounts, consumer)
}

/// Each account's version in the ledger.
async fn ledger_versions(c: &Client, accounts: &[i64]) -> Vec<(i64, i64)> {
    let mut out = Vec::new();
    for id in accounts {
        let v: i64 = c
            .query_one("SELECT version FROM account WHERE id = $1", &[id])
            .await
            .unwrap()
            .get(0);
        out.push((*id, v));
    }
    out
}

async fn run_until(consumer: &mut Consumer, until: impl Fn(&Consumer) -> bool) {
    tokio::time::timeout(Duration::from_secs(120), consumer.run(until))
        .await
        .expect("the consumer got there within 120 s")
        .unwrap();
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
            FutureRecord::to("events").key(&key).payload(value),
            Duration::from_secs(10),
        )
        .await
        .map_err(|(e, _)| e)
        .unwrap();
}

async fn differences(
    cl: &Cluster,
    consumer: &Consumer,
    rt: &AccountTypeRuntime,
    accounts: &[i64],
) -> Vec<recon::Difference> {
    let mut c = ledger::db::connect(&cl.repair_url).await.unwrap();
    recon::compare(consumer, &mut c, rt.product(), accounts)
        .await
        .unwrap()
}

/// With nothing going wrong, the consumer follows the ledger without a repair, and
/// reconciliation finds no difference.
#[tokio::test]
async fn the_consumer_follows_the_ledger_and_reconciliation_finds_no_difference() {
    let (cl, rt, accounts, consumer) = caught_up().await;
    assert_eq!(consumer.repairs, 0);
    assert!(differences(&cl, &consumer, &rt, &accounts).await.is_empty());
}

/// A version rewritten after it was applied (a copy of an older version with other bytes, as a
/// failover with a broken precondition could produce) is detected and repaired once.
#[tokio::test]
async fn a_rewritten_version_is_detected_and_repaired() {
    let (cl, rt, accounts, mut consumer) = caught_up().await;
    let a = accounts[0];
    let n = consumer.last(a).unwrap();
    let mut rewritten: serde_json::Value =
        serde_json::from_str(&stored(&cl.client, a, n - 1).await).unwrap();
    rewritten["recorded_at"] = "2027-01-04T23:59:59Z".into();
    produce(&cl.brokers, a, &rewritten.to_string()).await;
    run_until(&mut consumer, |c| c.repairs == 1).await;
    assert_eq!(consumer.last(a), Some(n));
    assert!(differences(&cl, &consumer, &rt, &accounts).await.is_empty());
}

/// Events the consumer missed are a gap: it repairs from the ledger, and the missed events,
/// arriving later, are duplicates.
#[tokio::test]
async fn a_gap_is_detected_and_repaired() {
    let (mut cl, rt, accounts, mut consumer) = caught_up().await;
    let a = accounts[0];
    let n = consumer.last(a).unwrap();
    // a back-dated deposit writes its posting and the recomputed days: several events each
    deposit(&mut cl.client, &rt, a).await;
    deposit(&mut cl.client, &rt, a).await;
    let [(_, v)] = ledger_versions(&cl.client, &[a]).await[..] else {
        unreachable!()
    };
    assert!(v >= n + 2);
    let latest = stored(&cl.client, a, v).await;
    let outcome = consumer
        .handle(&a.to_string(), latest.as_bytes())
        .await
        .unwrap();
    assert_eq!(outcome, Outcome::Repaired { reads: 1 });
    assert_eq!(consumer.last(a), Some(v));
    let before = consumer.duplicates;
    let missed = (v - n) as u64;
    run_until(&mut consumer, |c| c.duplicates >= before + missed).await;
    assert_eq!(consumer.repairs, 1);
    assert_eq!(consumer.last(a), Some(v));
    assert!(differences(&cl, &consumer, &rt, &accounts).await.is_empty());
}

/// An event the ledger never wrote, ahead of it: the snapshot stays older than the event, so
/// after its ten reads the repair fails and the account is marked failed, holding the snapshot.
#[tokio::test]
async fn an_event_the_ledger_never_wrote_fails_the_repair() {
    let (cl, rt, accounts, mut consumer) = caught_up().await;
    let a = accounts[0];
    let n = consumer.last(a).unwrap();
    let mut forged: serde_json::Value =
        serde_json::from_str(&stored(&cl.client, a, n).await).unwrap();
    forged["version"] = (n + 3).into();
    forged["prev_hash"] = "0".repeat(64).into();
    let outcome = consumer
        .handle(&a.to_string(), forged.to_string().as_bytes())
        .await
        .unwrap();
    assert_eq!(outcome, Outcome::Failed { reads: 10 });
    assert!(consumer.is_failed(a));
    assert!(differences(&cl, &consumer, &rt, &accounts).await.is_empty());
}

/// An exact copy of an event already applied costs nothing: no repair, no difference.
#[tokio::test]
async fn a_duplicate_costs_nothing() {
    let (cl, rt, accounts, mut consumer) = caught_up().await;
    let a = accounts[1];
    let n = consumer.last(a).unwrap();
    produce(&cl.brokers, a, &stored(&cl.client, a, n - 1).await).await;
    let before = consumer.duplicates;
    run_until(&mut consumer, |c| c.duplicates == before + 1).await;
    assert_eq!(consumer.repairs, 0);
    assert!(differences(&cl, &consumer, &rt, &accounts).await.is_empty());
}

/// The ledger's hash changed without an event the consumer saw (standing in for a rewrite it
/// missed): reconciliation reports the account, and the account's next event repairs it.
#[tokio::test]
async fn a_ledger_that_disagrees_is_reported() {
    let (mut cl, rt, accounts, mut consumer) = caught_up().await;
    let a = accounts[2];
    let n = consumer.last(a).unwrap();
    cl.client
        .execute(
            "UPDATE account SET last_hash = $2 WHERE id = $1",
            &[&a, &"f".repeat(64)],
        )
        .await
        .unwrap();
    let found = differences(&cl, &consumer, &rt, &accounts).await;
    assert_eq!(found.iter().map(|d| d.account_id).collect::<Vec<_>>(), [a]);

    deposit(&mut cl.client, &rt, a).await;
    let [(_, v)] = ledger_versions(&cl.client, &[a]).await[..] else {
        unreachable!()
    };
    assert!(v > n);
    run_until(&mut consumer, |c| c.last(a) == Some(v)).await;
    assert_eq!(consumer.repairs, 1);
    assert!(differences(&cl, &consumer, &rt, &accounts).await.is_empty());
}
