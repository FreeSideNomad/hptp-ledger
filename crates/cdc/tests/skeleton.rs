//! The walking skeleton end to end (plan 5s): the ledger, Debezium and Kafka in containers, the
//! bare consumer checking the chain and repairing from the ledger, checked against the ledger
//! with contract 3's version-and-hash check (plan 9's reconciliation rule).
mod support;

use completeness::{AccountProgress, Diverged};
use jiff::{SignedDuration, Timestamp};
use ledger::clock::Clock;
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use ledger::repair::AccountSnapshot;
use ledger::store::Stamps;
use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rust_decimal_macros::dec;
use skeleton::consumer::{Consumer, Outcome};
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

/// Contract 3's version-and-hash rule for a read sent with the account's progress as it is now:
/// the ledger is behind the version applied, or its hash of the version it is at differs from
/// the one received for that version (a version whose hash was pruned is not hash-checked).
fn differs(progress: &AccountProgress, s: &AccountSnapshot) -> bool {
    if s.version < progress.last {
        return true;
    }
    match progress
        .hashes
        .get(&s.version)
        .and_then(|k| k.hash.as_ref())
    {
        Some(h) => s.last_hash.as_ref() != Some(h),
        None => false,
    }
}

/// The accounts among `accounts` where the consumer and the ledger disagree, by contract 3's
/// version-and-hash rule ([`differs`]); an account one side lacks is one.
async fn differences(
    cl: &Cluster,
    consumer: &Consumer,
    rt: &AccountTypeRuntime,
    accounts: &[i64],
) -> Vec<i64> {
    let mut c = ledger::db::connect(&cl.repair_url).await.unwrap();
    let mut found = Vec::new();
    for &id in accounts {
        // the check compares versions and hashes only, so it asks for no postings
        let s = ledger::repair::read_account(&mut c, rt.product(), id, jiff::civil::Date::MAX)
            .await
            .unwrap();
        let differs = match (consumer.tracker.get(id), s) {
            (Some(p), Some(s)) => differs(p, &s),
            _ => true,
        };
        if differs {
            found.push(id);
        }
    }
    found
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
    let now = Timestamp::now();
    let outcome = consumer
        .handle(&a.to_string(), latest.as_bytes(), now, now)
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
/// after its ten reads the repair fails and the account is diverged, wanting that version. The
/// timer retries a minute later and fails again: the version never comes.
#[tokio::test]
async fn an_event_the_ledger_never_wrote_fails_the_repair() {
    let (cl, rt, accounts, mut consumer) = caught_up().await;
    let a = accounts[0];
    let n = consumer.last(a).unwrap();
    let mut forged: serde_json::Value =
        serde_json::from_str(&stored(&cl.client, a, n).await).unwrap();
    forged["version"] = (n + 3).into();
    forged["prev_hash"] = "0".repeat(64).into();
    let now = Timestamp::now();
    let outcome = consumer
        .handle(&a.to_string(), forged.to_string().as_bytes(), now, now)
        .await
        .unwrap();
    assert_eq!(outcome, Outcome::Failed { reads: 10 });
    assert!(consumer.is_failed(a));
    assert_eq!(
        consumer.tracker.get(a).unwrap().diverged,
        Some(Diverged {
            tried: now,
            wanted: n + 3
        })
    );
    assert!(differences(&cl, &consumer, &rt, &accounts).await.is_empty());
    assert!(
        consumer
            .retry_due(now + SignedDuration::from_secs(30))
            .await
            .unwrap()
            .is_empty()
    );
    let later = now + SignedDuration::from_secs(61);
    assert_eq!(
        consumer.retry_due(later).await.unwrap(),
        [(a, Outcome::Failed { reads: 10 })]
    );
    assert_eq!(
        consumer.tracker.get(a).unwrap().diverged.unwrap().tried,
        later
    );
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
    assert_eq!(found, [a]);

    deposit(&mut cl.client, &rt, a).await;
    let [(_, v)] = ledger_versions(&cl.client, &[a]).await[..] else {
        unreachable!()
    };
    assert!(v > n);
    run_until(&mut consumer, |c| c.last(a) == Some(v)).await;
    assert_eq!(consumer.repairs, 1);
    assert!(differences(&cl, &consumer, &rt, &accounts).await.is_empty());
}

/// contract-4-review-1, M1: after a repair the account holds only the snapshot's version. A
/// copy of that version with other bytes meets row 4; the repair reads the same snapshot and
/// `resume` ignores the copy. The forged copy of version n − 1 handed again is a duplicate
/// (row 5: no hash is kept for it), with no read.
#[tokio::test]
async fn a_stale_copy_after_a_repair_is_a_duplicate() {
    let (cl, rt, accounts, mut consumer) = caught_up().await;
    let a = accounts[0];
    let n = consumer.last(a).unwrap();
    let mut rewritten: serde_json::Value =
        serde_json::from_str(&stored(&cl.client, a, n - 1).await).unwrap();
    rewritten["recorded_at"] = "2027-01-04T23:59:59Z".into();
    let now = Timestamp::now();
    let key = a.to_string();
    let outcome = consumer
        .handle(&key, rewritten.to_string().as_bytes(), now, now)
        .await
        .unwrap();
    assert_eq!(outcome, Outcome::Repaired { reads: 1 });
    assert_eq!(consumer.tracker.get(a).unwrap().hashes.len(), 1);

    let mut copy: serde_json::Value =
        serde_json::from_str(&stored(&cl.client, a, n).await).unwrap();
    copy["recorded_at"] = "2027-01-05T23:59:59Z".into();
    let outcome = consumer
        .handle(&key, copy.to_string().as_bytes(), now, now)
        .await
        .unwrap();
    assert_eq!(outcome, Outcome::Repaired { reads: 1 });
    assert!(!consumer.is_failed(a));
    assert_eq!(consumer.last(a), Some(n));
    assert!(differences(&cl, &consumer, &rt, &accounts).await.is_empty());

    let repairs = consumer.repairs;
    let outcome = consumer
        .handle(&key, rewritten.to_string().as_bytes(), now, now)
        .await
        .unwrap();
    assert_eq!(outcome, Outcome::Duplicate);
    assert_eq!(consumer.repairs, repairs);
}

/// The events of `account` the ledger wrote, in version order.
async fn outbox(c: &Client, account: i64) -> Vec<serde_json::Value> {
    c.query(
        "SELECT payload FROM test.outbox WHERE account_id = $1
         ORDER BY (payload::jsonb->>'version')::bigint",
        &[&account],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| serde_json::from_str(r.get::<_, &str>(0)).unwrap())
    .collect()
}

async fn hand(consumer: &mut Consumer, account: i64, events: &[serde_json::Value]) {
    let now = Timestamp::now();
    for e in events {
        let outcome = consumer
            .handle(&account.to_string(), e.to_string().as_bytes(), now, now)
            .await
            .unwrap();
        assert_eq!(outcome, Outcome::Applied, "{e}");
    }
}

/// Contract 4, "Checked by": A and B in transit 1. A's day-end fails on 4 January and is
/// announced through the 5th; A is repaired on the 6th, booking its late days on the 6th. B
/// closes the 6th before A's events arrive: the 6th stays incomplete until A closes it.
#[tokio::test]
async fn a_repaired_account_holds_its_transits_repair_day_until_its_events_arrive() {
    let mut cl = support::start().await;
    let (fixed, broken) = (product(), Arc::new(support::broken_v2()));
    at(&cl.client, "2027-01-04T10:00").await;
    let a = open_account(&mut cl, &fixed).await;
    let b = open_account(&mut cl, &fixed).await;
    for (id, amount) in [(a, dec!(950000)), (b, dec!(100))] {
        let cmd = Posting {
            txn_id: Uuid::now_v7(),
            account_id: id,
            kind: Kind::Deposit,
            amount,
            value_date: "2027-01-04".parse().unwrap(),
            accepted_on: None,
        };
        commands::post(&mut cl.client, &fixed, Clock::Simulated, &cmd, Stamps::NONE)
            .await
            .unwrap();
    }
    let sweep = async |cl: &mut Cluster, rt: &AccountTypeRuntime, id: i64| {
        ledger::catch_up::catch_up(&mut cl.client, rt, Clock::Simulated, id)
            .await
            .unwrap();
    };
    at(&cl.client, "2027-01-05T00:10").await;
    sweep(&mut cl, &broken, a).await;
    sweep(&mut cl, &fixed, b).await;
    at(&cl.client, "2027-01-06T00:10").await;
    sweep(&mut cl, &broken, a).await;
    sweep(&mut cl, &fixed, b).await;
    at(&cl.client, "2027-01-06T10:00").await;
    sweep(&mut cl, &fixed, a).await;
    at(&cl.client, "2027-01-07T00:10").await;
    sweep(&mut cl, &fixed, a).await;
    sweep(&mut cl, &fixed, b).await;

    let (ea, eb) = (outbox(&cl.client, a).await, outbox(&cl.client, b).await);
    let announced = ea
        .iter()
        .rposition(|e| e["event_type"] == "day_end_failed")
        .unwrap();
    let repaired = ea
        .iter()
        .rposition(|e| e["event_type"] == "day_closed" && e["late"] == true)
        .unwrap();
    assert_eq!(ea[announced]["day"], "2027-01-05");
    assert_eq!(ea[repaired]["booking_date"], "2027-01-06");

    let mut consumer = Consumer::new(fixed.product().clone(), &cl.repair_url, &cl.brokers)
        .await
        .unwrap();
    let day = |s: &str| s.parse::<jiff::civil::Date>().unwrap();
    hand(&mut consumer, b, &eb).await;
    hand(&mut consumer, a, &ea[..=announced]).await;
    let t = &consumer.tracker;
    assert!(t.is_complete(support::TRANSIT, day("2027-01-04")));
    assert!(t.is_complete(support::TRANSIT, day("2027-01-05")));
    assert_eq!(t.waiting_for(support::TRANSIT, day("2027-01-06")), [a]);

    hand(&mut consumer, a, &ea[announced + 1..=repaired]).await;
    let t = &consumer.tracker;
    assert!(t.is_complete(support::TRANSIT, day("2027-01-04")));
    assert!(t.is_complete(support::TRANSIT, day("2027-01-05")));
    assert_eq!(t.waiting_for(support::TRANSIT, day("2027-01-06")), [a]);

    hand(&mut consumer, a, &ea[repaired + 1..]).await;
    assert!(
        consumer
            .tracker
            .is_complete(support::TRANSIT, day("2027-01-06"))
    );
}
