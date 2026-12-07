mod support;

use ledger::catch_up::catch_up;
use ledger::clock::Clock;
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use relay::{db, outbox};
use rust_decimal_macros::dec;
use std::time::Duration;
use support::{TIME_ZONE, eventually, insert, unsent_ids};
use tokio::sync::watch;
use uuid::Uuid;

#[tokio::test]
async fn unsent_rows_come_in_id_order_a_batch_at_a_time() {
    let pg = support::start_db().await;
    for (account, version) in [(7, 1), (8, 1), (7, 2), (9, 1), (8, 2)] {
        insert(&pg.client, account, version).await;
    }
    let c = db::connect(&pg.url).await.unwrap();
    let first = outbox::unsent(&c, 3).await.unwrap();
    let seen: Vec<(i64, i64)> = first.iter().map(|r| (r.id, r.account_id)).collect();
    assert_eq!(seen, [(1, 7), (2, 8), (3, 7)]);
    assert_eq!(first[0].payload, r#"{"version": 1, "account_id": 7}"#);
    outbox::mark_sent(&c, &first).await.unwrap();
    assert_eq!(unsent_ids(&pg.client).await, ["9:1", "8:2"]);
    let rest = outbox::unsent(&c, 3).await.unwrap();
    assert_eq!(rest.iter().map(|r| r.id).collect::<Vec<_>>(), [4, 5]);
}

#[tokio::test]
async fn a_row_committed_late_is_read_once_it_commits() {
    let mut pg = support::start_db().await;
    let other = ledger::db::connect(&pg.url).await.unwrap();
    let late = pg.client.transaction().await.unwrap();
    insert(&late, 7, 1).await; // id 1, not committed yet
    insert(&other, 8, 1).await; // id 2, committed
    let c = db::connect(&pg.url).await.unwrap();
    let rows = outbox::unsent(&c, 10).await.unwrap();
    assert_eq!(rows.iter().map(|r| r.id).collect::<Vec<_>>(), [2]);
    outbox::mark_sent(&c, &rows).await.unwrap();
    late.commit().await.unwrap();
    let rows = outbox::unsent(&c, 10).await.unwrap();
    assert_eq!(rows.iter().map(|r| r.id).collect::<Vec<_>>(), [1]);
}

/// Set the simulated clock to `local` (`YYYY-MM-DDTHH:MM`) in Toronto.
async fn at(c: &tokio_postgres::Client, local: &str) {
    let instant = format!("{local}:00[{TIME_ZONE}]")
        .parse::<jiff::ZonedDateTime>()
        .unwrap()
        .timestamp();
    ledger::clock::set(c, instant).await.unwrap();
}

#[tokio::test]
async fn the_ledgers_rows_of_an_account_are_in_version_order_by_id() {
    let mut pg = support::start_db().await;
    let product = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../products/everyday_savings.v2.json");
    let rt = std::sync::Arc::new(ledger::product::load(&product).unwrap());
    at(&pg.client, "2027-01-04T10:00").await;
    let mut accounts = Vec::new();
    for _ in 0..2 {
        let cmd = OpenAccount {
            txn_id: Uuid::now_v7(),
            transit_id: support::TRANSIT,
        };
        let opened = open::open_account(&mut pg.client, &rt, Clock::Simulated, &cmd)
            .await
            .unwrap();
        accounts.push(opened.account_id);
    }
    // four connections post to both accounts at once, and move the clock halfway
    let mut tasks = Vec::new();
    for _ in 0..4 {
        let (url, rt, accounts) = (pg.url.clone(), rt.clone(), accounts.clone());
        tasks.push(tokio::spawn(async move {
            let mut c = ledger::db::connect(&url).await.unwrap();
            for i in 0..10 {
                if i == 5 {
                    // past four midnights: the rest are back-valued and roll the account
                    at(&c, "2027-01-08T09:00").await;
                }
                let deposit = Posting {
                    txn_id: Uuid::now_v7(),
                    account_id: accounts[i % 2],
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
    for id in &accounts {
        catch_up(&mut pg.client, &rt, Clock::Simulated, *id)
            .await
            .unwrap();
    }
    let (rows, out_of_order): (i64, i64) = {
        let r = pg
            .client
            .query_one(
                "SELECT count(*), count(*) FILTER (WHERE v <> previous + 1) FROM (
                     SELECT (payload->>'version')::bigint AS v,
                            lag((payload->>'version')::bigint) OVER (PARTITION BY account_id ORDER BY id) AS previous
                     FROM outbox) o",
                &[],
            )
            .await
            .unwrap();
        (r.get(0), r.get(1))
    };
    assert!(rows > 2 * 20 + 2 * 4, "{rows} rows"); // openings, deposits, 4 days closed each
    assert_eq!(out_of_order, 0);
}

#[tokio::test]
async fn cleanup_deletes_old_sent_rows_up_to_the_first_row_it_must_keep() {
    let pg = support::start_db().await;
    for version in 1..=6 {
        insert(&pg.client, 7, version).await;
    }
    let sent = |versions: &'static str, ago: &'static str| {
        let c = &pg.client;
        async move {
            c.execute(
                &format!(
                    "UPDATE outbox SET sent_at = clock_timestamp() - interval '{ago}'
                     WHERE (payload->>'version')::int IN ({versions})"
                ),
                &[],
            )
            .await
            .unwrap();
        }
    };
    sent("1, 2, 4", "30 hours").await;
    sent("5", "1 hour").await;
    let c = db::connect(&pg.url).await.unwrap();
    let day = Duration::from_secs(24 * 3600);
    let running = watch::channel(false).1;
    // 3 is unsent: it and everything after it stay
    assert_eq!(outbox::cleanup(&c, day, 1, &running).await.unwrap(), 2);
    assert_eq!(unsent_ids(&pg.client).await, ["7:3", "7:6"]);
    assert_eq!(outbox::backlog(&c).await.unwrap().0, 2);
    // once 3 is sent and old, 3 and 4 go, in batches of one; 5 is young
    sent("3", "25 hours").await;
    assert_eq!(outbox::cleanup(&c, day, 1, &running).await.unwrap(), 2);
    let left: Vec<String> = pg
        .client
        .query("SELECT event_id FROM outbox ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(left, ["7:5", "7:6"]);
    // with nothing to keep, every old sent row goes
    sent("5, 6", "48 hours").await;
    assert_eq!(outbox::cleanup(&c, day, 1000, &running).await.unwrap(), 2);
    assert_eq!(outbox::backlog(&c).await.unwrap(), (0, None));
}

#[tokio::test]
async fn only_one_connection_holds_the_relay_lock() {
    let pg = support::start_db().await;
    let first = db::connect(&pg.url).await.unwrap();
    let second = db::connect(&pg.url).await.unwrap();
    assert!(db::try_lock(&first).await.unwrap());
    assert!(db::try_lock(&first).await.unwrap()); // its holder may ask again
    assert!(!db::try_lock(&second).await.unwrap());
    drop(first); // closing the connection releases the lock
    eventually("the second connection takes the lock", || async {
        db::try_lock(&second).await.unwrap()
    })
    .await;
}

#[tokio::test]
async fn the_relays_connection_is_named_and_bounds_its_statements() {
    let pg = support::start_db().await;
    let c = db::connect(&pg.url).await.unwrap();
    let r = c
        .query_one(
            "SELECT current_setting('application_name'), current_setting('statement_timeout'),
                    current_setting('tcp_keepalives_idle'), current_setting('tcp_keepalives_interval'),
                    current_setting('tcp_keepalives_count'), current_setting('tcp_user_timeout')",
            &[],
        )
        .await
        .unwrap();
    let shown: Vec<String> = (0..6).map(|i| r.get(i)).collect();
    // the server's side: it notices a silent relay and releases its lock within about 60 s
    assert_eq!(shown, ["hptp-relay", "30s", "30", "10", "3", "30000"]);
}

/// The cut is read before the rows are deleted, and a transaction can commit an unsent row
/// below it in between: the delete looks at each row again.
#[tokio::test]
async fn a_row_committed_after_the_cut_is_not_deleted() {
    let pg = support::start_db().await;
    insert(&pg.client, 7, 1).await; // id 1: committed late, below the cut, never sent
    insert(&pg.client, 8, 1).await; // id 2: sent long ago
    pg.client
        .execute(
            "UPDATE outbox SET sent_at = clock_timestamp() - interval '30 hours' WHERE id = 2",
            &[],
        )
        .await
        .unwrap();
    let c = db::connect(&pg.url).await.unwrap();
    let (stop, running) = watch::channel(true);
    // stopped: nothing is deleted
    assert_eq!(
        outbox::delete_sent_below(&c, 3, Duration::ZERO, 10, &running)
            .await
            .unwrap(),
        0
    );
    stop.send(false).unwrap();
    assert_eq!(
        outbox::delete_sent_below(&c, 3, Duration::ZERO, 10, &running)
            .await
            .unwrap(),
        1
    );
    assert_eq!(unsent_ids(&pg.client).await, ["7:1"]);
}

/// A cleanup looks at most `CLEANUP_SCAN` ids past the smallest, so a large backlog of old
/// rows is deleted over several cleanups, each within the statement timeout.
#[tokio::test]
async fn a_cleanup_looks_at_a_bounded_range_of_ids() {
    let pg = support::start_db().await;
    insert(&pg.client, 7, 1).await; // id 1
    pg.client
        .execute(
            "SELECT setval('outbox_id_seq', $1)",
            &[&(outbox::CLEANUP_SCAN + 10)],
        )
        .await
        .unwrap();
    insert(&pg.client, 7, 2).await; // CLEANUP_SCAN + 11
    pg.client
        .execute(
            "UPDATE outbox SET sent_at = clock_timestamp() - interval '30 hours'",
            &[],
        )
        .await
        .unwrap();
    let c = db::connect(&pg.url).await.unwrap();
    let day = Duration::from_secs(24 * 3600);
    let running = watch::channel(false).1;
    assert_eq!(outbox::cleanup(&c, day, 100, &running).await.unwrap(), 1);
    assert_eq!(outbox::cleanup(&c, day, 100, &running).await.unwrap(), 1);
    assert_eq!(outbox::backlog(&c).await.unwrap(), (0, None));
}
