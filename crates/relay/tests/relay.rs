mod support;

use ledger::clock::Clock;
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use relay::config::Config;
use relay::kafka::{self, Publisher};
use relay::worker::{Error, step};
use relay::{db, outbox};
use rust_decimal_macros::dec;
use std::time::Duration;
use support::{Received, TIME_ZONE, consume_until, eventually, insert, unsent_ids};
use tokio::sync::watch;
use tokio_postgres::Client;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(30);

fn config(db_url: &str, brokers: &str) -> Config {
    Config {
        database_url: db_url.into(),
        kafka_brokers: brokers.into(),
        topic: "events".into(),
        partitions: 3,
        batch: 3,
        delivery_timeout: Duration::from_secs(1),
        retention: Duration::from_secs(24 * 3600),
    }
}

/// The relay on its own task, until the returned sender says stop (or is dropped).
fn spawn(config: Config) -> (watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let (stop, rx) = watch::channel(false);
    (stop, tokio::spawn(relay::worker::run(config, rx)))
}

/// The `application_name` of the connection holding the relay lock, if any.
async fn holder(c: &Client) -> Option<String> {
    c.query_opt(
        "SELECT a.application_name FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
         WHERE l.locktype = 'advisory' AND l.granted
           AND l.objid = ($1::bigint & 4294967295)::oid",
        &[&db::RELAY_LOCK],
    )
    .await
    .unwrap()
    .map(|r| r.get(0))
}

fn version(m: &Received) -> i64 {
    let v: serde_json::Value = serde_json::from_str(&m.payload).unwrap();
    v["version"].as_i64().unwrap()
}

/// Per key, each message is a duplicate of an earlier version or the next one: no gap.
fn assert_no_gap(got: &[Received]) {
    let mut last: std::collections::HashMap<&str, i64> = Default::default();
    for m in got {
        let v = version(m);
        let seen = last.entry(m.key.as_str()).or_insert(0);
        assert!(
            v <= *seen + 1,
            "gap for account {}: {v} after {seen}",
            m.key
        );
        *seen = (*seen).max(v);
    }
}

#[tokio::test]
async fn a_step_publishes_a_batch_and_marks_it_sent() {
    let pg = support::start_db().await;
    let k = support::start_kafka().await;
    for (account, version) in [(7, 1), (8, 1), (7, 2), (9, 1), (8, 2)] {
        insert(&pg.client, account, version).await;
    }
    kafka::ensure_topic(&k.brokers, "events", 3, WAIT)
        .await
        .unwrap();
    let c = db::connect(&pg.url).await.unwrap();
    let p = Publisher::new(&k.brokers, "events", WAIT).unwrap();
    assert_eq!(step(&c, &p, 3).await.unwrap(), 3);
    assert_eq!(unsent_ids(&pg.client).await, ["9:1", "8:2"]);
    assert_eq!(step(&c, &p, 3).await.unwrap(), 2);
    assert_eq!(step(&c, &p, 3).await.unwrap(), 0);
    let got = consume_until(&k.brokers, "events", |m| m.len() == 5).await;
    let mut keys: Vec<&str> = got.iter().map(|m| m.key.as_str()).collect();
    keys.sort();
    assert_eq!(keys, ["7", "7", "8", "8", "9"]);
    p.discard();
}

#[tokio::test]
async fn a_batch_kafka_does_not_acknowledge_stays_unsent_and_goes_again() {
    let pg = support::start_db().await;
    let k = support::start_kafka().await;
    kafka::ensure_topic(&k.brokers, "events", 3, WAIT)
        .await
        .unwrap();
    for version in 1..=4 {
        insert(&pg.client, 7, version).await;
    }
    let c = db::connect(&pg.url).await.unwrap();
    let stuck = Publisher::new(&k.brokers, "events", Duration::from_secs(2)).unwrap();
    k.container.pause().await.unwrap();
    let err = step(&c, &stuck, 10).await.unwrap_err();
    assert!(matches!(err, Error::Kafka(_)), "{err}");
    assert_eq!(unsent_ids(&pg.client).await, ["7:1", "7:2", "7:3", "7:4"]);
    k.container.unpause().await.unwrap();
    stuck.discard();
    let fresh = Publisher::new(&k.brokers, "events", WAIT).unwrap();
    assert_eq!(step(&c, &fresh, 10).await.unwrap(), 4);
    let got = consume_until(&k.brokers, "events", |m| {
        (1..=4).all(|v| m.iter().any(|r| version(r) == v))
    })
    .await;
    assert_no_gap(&got);
    fresh.discard();
}

/// A commit that stopped waiting for the synchronous standby (a statement timeout, a
/// terminate) is visible on the primary before the standby has it, and a failover would lose
/// it: the relay waits for the standby before publishing. Here no standby ever connects, and
/// the writer commits with `synchronous_commit = local`, as such a commit ends.
#[tokio::test]
async fn a_row_the_synchronous_standby_lacks_is_not_published() {
    let pg = support::start_db().await;
    let k = support::start_kafka().await;
    kafka::ensure_topic(&k.brokers, "events", 3, WAIT)
        .await
        .unwrap();
    let standby = |names: &'static str| {
        let c = &pg.client;
        async move {
            c.batch_execute(&format!(
                "ALTER SYSTEM SET synchronous_standby_names = '{names}'"
            ))
            .await
            .unwrap();
            c.batch_execute("SELECT pg_reload_conf()").await.unwrap();
        }
    };
    standby("standby").await;
    let writer = ledger::db::connect(&pg.url).await.unwrap();
    writer
        .batch_execute("SET synchronous_commit = local")
        .await
        .unwrap();
    insert(&writer, 7, 1).await;
    let c = db::connect(&pg.url).await.unwrap();
    let p = Publisher::new(&k.brokers, "events", Duration::from_secs(1)).unwrap();
    // published without the wait, the relay's own commit of the marks would hang
    let err = tokio::time::timeout(Duration::from_secs(10), step(&c, &p, 10))
        .await
        .expect("the batch ends within 10 s")
        .unwrap_err();
    assert!(matches!(err, Error::Standby(_)), "{err}");
    assert_eq!(unsent_ids(&pg.client).await, ["7:1"]);
    standby("").await;
    eventually(
        "the row is published once nothing waits for a standby",
        || async { step(&c, &p, 10).await.is_ok() && unsent_ids(&pg.client).await.is_empty() },
    )
    .await;
    let got = consume_until(&k.brokers, "events", |m| !m.is_empty()).await;
    assert_eq!(version(&got[0]), 1);
    p.discard();
}

/// Set the simulated clock to `local` (`YYYY-MM-DDTHH:MM`) in Toronto.
async fn at(c: &Client, local: &str) {
    let instant = format!("{local}:00[{TIME_ZONE}]")
        .parse::<jiff::ZonedDateTime>()
        .unwrap()
        .timestamp();
    ledger::clock::set(c, instant).await.unwrap();
}

#[tokio::test]
async fn the_relay_publishes_the_ledgers_events_each_account_in_version_order() {
    let mut pg = support::start_db().await;
    let k = support::start_kafka().await;
    let (stop, running) = spawn(config(&pg.url, &k.brokers));
    let product = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../products/everyday_savings.v2.json");
    let rt = std::sync::Arc::new(ledger::product::load(&product).unwrap());
    at(&pg.client, "2027-01-04T10:00").await;
    let mut accounts = Vec::new();
    for _ in 0..3 {
        let cmd = OpenAccount {
            txn_id: Uuid::now_v7(),
            transit_id: support::TRANSIT,
        };
        let opened = open::open_account(&mut pg.client, &rt, Clock::Simulated, &cmd)
            .await
            .unwrap();
        accounts.push(opened.account_id);
    }
    // four connections post to the three accounts while the relay runs
    let mut tasks = Vec::new();
    for _ in 0..4 {
        let (url, rt, accounts) = (pg.url.clone(), rt.clone(), accounts.clone());
        tasks.push(tokio::spawn(async move {
            let mut c = ledger::db::connect(&url).await.unwrap();
            for i in 0..15 {
                let deposit = Posting {
                    txn_id: Uuid::now_v7(),
                    account_id: accounts[i % 3],
                    kind: Kind::Deposit,
                    amount: dec!(100),
                    value_date: "2027-01-04".parse().unwrap(),
                    accepted_on: None,
                };
                commands::post(&mut c, &rt, Clock::Simulated, &deposit)
                    .await
                    .unwrap();
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    at(&pg.client, "2027-01-06T09:00").await;
    for id in &accounts {
        ledger::catch_up::catch_up(&mut pg.client, &rt, Clock::Simulated, *id)
            .await
            .unwrap();
    }
    let rows: i64 = pg
        .client
        .query_one("SELECT count(*) FROM outbox", &[])
        .await
        .unwrap()
        .get(0);
    let got = consume_until(&k.brokers, "events", |m| m.len() as i64 >= rows).await;
    for id in &accounts {
        let published: Vec<serde_json::Value> = got
            .iter()
            .filter(|m| m.key == id.to_string())
            .map(|m| serde_json::from_str(&m.payload).unwrap())
            .collect();
        let stored: Vec<serde_json::Value> = pg
            .client
            .query(
                "SELECT payload FROM outbox WHERE account_id = $1
                 ORDER BY (payload->>'version')::bigint",
                &[id],
            )
            .await
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect();
        assert_eq!(published, stored, "account {id}");
    }
    eventually("every row marked sent", || async {
        unsent_ids(&pg.client).await.is_empty()
    })
    .await;
    stop.send(true).unwrap();
    running.await.unwrap();
}

#[tokio::test]
async fn one_relay_publishes_cleans_up_and_another_takes_over_when_it_stops() {
    let pg = support::start_db().await;
    let k = support::start_kafka().await;
    insert(&pg.client, 1, 1).await;
    pg.client
        .execute(
            "UPDATE outbox SET sent_at = clock_timestamp() - interval '48 hours'",
            &[],
        )
        .await
        .unwrap();
    let (stop_a, a) = spawn(config(
        &format!("{}?application_name=relay-a", pg.url),
        &k.brokers,
    ));
    eventually("relay a holds the lock", || async {
        holder(&pg.client).await.as_deref() == Some("relay-a")
    })
    .await;
    eventually("the old sent row is deleted", || async {
        outbox::backlog(&pg.client).await.unwrap().0 == 0
            && pg
                .client
                .query_one("SELECT count(*) FROM outbox", &[])
                .await
                .unwrap()
                .get::<_, i64>(0)
                == 0
    })
    .await;
    insert(&pg.client, 7, 1).await;
    eventually("relay a publishes", || async {
        unsent_ids(&pg.client).await.is_empty()
    })
    .await;
    let (_stop_b, _b) = spawn(config(
        &format!("{}?application_name=relay-b", pg.url),
        &k.brokers,
    ));
    tokio::time::sleep(Duration::from_millis(1500)).await; // more than b's retry interval
    assert_eq!(holder(&pg.client).await.as_deref(), Some("relay-a"));
    stop_a.send(true).unwrap();
    a.await.unwrap();
    eventually("relay b takes the lock", || async {
        holder(&pg.client).await.as_deref() == Some("relay-b")
    })
    .await;
    insert(&pg.client, 7, 2).await;
    let got = consume_until(&k.brokers, "events", |m| m.len() == 2).await;
    assert_eq!(got.iter().map(version).collect::<Vec<_>>(), [1, 2]);
}

#[tokio::test]
async fn a_relay_that_cannot_reach_kafka_lets_another_take_over() {
    let pg = support::start_db().await;
    let k = support::start_kafka().await;
    let (_stop_a, _a) = spawn(config(
        &format!("{}?application_name=relay-a", pg.url),
        &k.brokers,
    ));
    eventually("relay a holds the lock", || async {
        holder(&pg.client).await.as_deref() == Some("relay-a")
    })
    .await;
    k.container.pause().await.unwrap();
    insert(&pg.client, 7, 1).await;
    // five batches of 1 s, a second apart: relay a lets go of the lock
    eventually("relay a releases the lock", || async {
        holder(&pg.client).await.is_none()
    })
    .await;
    k.container.unpause().await.unwrap();
    let (_stop_b, _b) = spawn(config(
        &format!("{}?application_name=relay-b", pg.url),
        &k.brokers,
    ));
    eventually("relay b takes the lock", || async {
        holder(&pg.client).await.as_deref() == Some("relay-b")
    })
    .await;
    eventually("relay b publishes", || async {
        unsent_ids(&pg.client).await.is_empty()
    })
    .await;
    let got = consume_until(&k.brokers, "events", |m| !m.is_empty()).await;
    assert_eq!(version(&got[0]), 1);
}

/// A stop does not wait for the batch in hand: here Kafka does not answer and the relay would
/// wait 30 s for it.
#[tokio::test]
async fn a_stop_ends_the_relay_while_kafka_does_not_answer() {
    let pg = support::start_db().await;
    let k = support::start_kafka().await;
    let (stop, running) = spawn(Config {
        delivery_timeout: Duration::from_secs(30),
        ..config(&pg.url, &k.brokers)
    });
    eventually("the relay holds the lock", || async {
        holder(&pg.client).await.is_some()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await; // it has made its producer
    k.container.pause().await.unwrap();
    insert(&pg.client, 7, 1).await;
    tokio::time::sleep(Duration::from_secs(1)).await; // the batch is in hand
    let asked = std::time::Instant::now();
    stop.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .expect("the relay ends within 5 s of the stop")
        .unwrap();
    assert!(asked.elapsed() < Duration::from_secs(5));
    assert_eq!(unsent_ids(&pg.client).await, ["7:1"]);
    k.container.unpause().await.unwrap();
}

/// Housekeeping runs on its own connection: when it fails, publishing goes on.
#[tokio::test]
async fn publishing_goes_on_while_housekeeping_fails() {
    let pg = support::start_db().await;
    let k = support::start_kafka().await;
    insert(&pg.client, 1, 1).await;
    pg.client
        .batch_execute(
            "UPDATE outbox SET sent_at = clock_timestamp() - interval '48 hours';
             CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS
                 $$ BEGIN RAISE EXCEPTION 'no deletes'; END $$;
             CREATE TRIGGER refuse BEFORE DELETE ON outbox
                 FOR EACH STATEMENT EXECUTE FUNCTION refuse();",
        )
        .await
        .unwrap();
    let (_stop, _running) = spawn(config(&pg.url, &k.brokers));
    insert(&pg.client, 7, 1).await;
    eventually("the relay publishes", || async {
        unsent_ids(&pg.client).await.is_empty()
    })
    .await;
    let rows: i64 = pg
        .client
        .query_one("SELECT count(*) FROM outbox", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(rows, 2, "the old row could not be deleted");
}

/// The server ends the relay's session (an administrator, a restart): the relay connects
/// again, takes the lock again and goes on publishing.
#[tokio::test]
async fn a_relay_whose_session_is_ended_takes_the_lock_again_and_goes_on() {
    let pg = support::start_db().await;
    let k = support::start_kafka().await;
    let (_stop, _running) = spawn(config(
        &format!("{}?application_name=relay-a", pg.url),
        &k.brokers,
    ));
    let lock_holder = || async {
        pg.client
            .query_opt(
                "SELECT l.pid FROM pg_locks l
                 WHERE l.locktype = 'advisory' AND l.granted
                   AND l.objid = ($1::bigint & 4294967295)::oid",
                &[&db::RELAY_LOCK],
            )
            .await
            .unwrap()
            .map(|r| r.get::<_, i32>(0))
    };
    eventually("the relay holds the lock", || async {
        lock_holder().await.is_some()
    })
    .await;
    let first = lock_holder().await.unwrap();
    pg.client
        .execute("SELECT pg_terminate_backend($1)", &[&first])
        .await
        .unwrap();
    eventually("the relay holds the lock again", || async {
        lock_holder().await.is_some_and(|pid| pid != first)
    })
    .await;
    insert(&pg.client, 7, 1).await;
    eventually("the relay publishes", || async {
        unsent_ids(&pg.client).await.is_empty()
    })
    .await;
}
