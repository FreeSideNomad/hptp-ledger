//! `Prepared`, the per-connection statement cache (`PREPARED_STATEMENTS`): with `on`, a
//! statement is prepared once per connection and its `Statement` reused; with `off`, every call
//! prepares, as a `&str` query does.
mod support;

use ledger::LedgerError;
use ledger::commands::{self, Kind, Outcome, Posting};
use ledger::open::{self, OpenAccount};
use ledger::prepared::Prepared;
use ledger::store::Stamps;
use rust_decimal_macros::dec;
use serde_json::Value;
use support::{SIM, at, d, v2};
use tokio_postgres::{Client, Statement};
use uuid::Uuid;

const SQL: &str = "SELECT time_zone FROM transit WHERE id = $1";

/// How many protocol-level prepared statements of `sql` this session holds.
async fn held(c: &Client, sql: &str) -> i64 {
    c.query_one(
        "SELECT count(*) FROM pg_prepared_statements WHERE statement = $1",
        &[&sql],
    )
    .await
    .unwrap()
    .get(0)
}

/// The statement's server-side name (`Statement::name` is private; its `Debug` shows it).
fn name(s: &Statement) -> String {
    let shown = format!("{s:?}");
    let from = shown.find("name: ").expect("Debug shows the name") + 6;
    shown[from..].split(',').next().unwrap().to_string()
}

#[test]
fn off_caches_nothing_and_on_starts_empty() {
    let off = Prepared::new(false);
    assert!(!off.is_on());
    assert!(off.cached(SQL).is_none());
    assert!(!Prepared::off().is_on());
    let on = Prepared::new(true);
    assert!(on.is_on());
    assert!(on.cached(SQL).is_none());
}

#[tokio::test]
async fn on_prepares_once_per_connection_and_reuses_the_statement() {
    let db = support::start().await;
    let p = Prepared::new(true);
    assert!(p.cached(SQL).is_none());
    let rows = p
        .query(&db.client, SQL, &[&support::TRANSIT])
        .await
        .unwrap();
    assert_eq!(rows[0].get::<_, String>(0), support::TIME_ZONE);
    let first = p.cached(SQL).expect("cached on first use");
    let row = p
        .query_one(&db.client, SQL, &[&support::TRANSIT])
        .await
        .unwrap();
    assert_eq!(row.get::<_, String>(0), support::TIME_ZONE);
    let second = p.cached(SQL).unwrap();
    assert_eq!(name(&first), name(&second), "the cached statement is run");
    assert_eq!(held(&db.client, SQL).await, 1);
    // `statement` hands back the cached one, without preparing again
    assert_eq!(
        name(&p.statement(&db.client, SQL).await.unwrap()),
        name(&first)
    );
    assert_eq!(held(&db.client, SQL).await, 1);
}

#[tokio::test]
async fn off_prepares_on_every_call_and_keeps_nothing() {
    let db = support::start().await;
    let p = Prepared::new(false);
    for _ in 0..3 {
        let row = p
            .query_opt(&db.client, SQL, &[&support::TRANSIT])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.get::<_, String>(0), support::TIME_ZONE);
        assert!(p.cached(SQL).is_none());
    }
    // each call's statement was closed after it ran, as a `&str` query's is
    assert_eq!(held(&db.client, SQL).await, 0);
    // `statement` prepares a fresh one each time
    let a = p.statement(&db.client, SQL).await.unwrap();
    let b = p.statement(&db.client, SQL).await.unwrap();
    assert_ne!(name(&a), name(&b));
}

#[tokio::test]
async fn a_cached_statement_survives_a_transaction_on_its_connection() {
    let mut db = support::start().await;
    let p = Prepared::new(true);
    {
        // prepared inside a transaction that rolls back
        let tx = db.client.transaction().await.unwrap();
        p.query_one(&tx, SQL, &[&support::TRANSIT]).await.unwrap();
        tx.rollback().await.unwrap();
    }
    let before = name(&p.cached(SQL).unwrap());
    // used on the client, then inside a committed transaction
    p.query_one(&db.client, SQL, &[&support::TRANSIT])
        .await
        .unwrap();
    let tx = db.client.transaction().await.unwrap();
    let n = p
        .execute(
            &tx,
            "UPDATE transit SET time_zone = time_zone WHERE id = $1",
            &[&support::TRANSIT],
        )
        .await
        .unwrap();
    assert_eq!(n, 1);
    p.query_one(&tx, SQL, &[&support::TRANSIT]).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(name(&p.cached(SQL).unwrap()), before);
    assert_eq!(held(&db.client, SQL).await, 1);
}

#[tokio::test]
async fn a_new_connection_starts_with_an_empty_cache() {
    let db = support::start().await;
    let first = Prepared::new(true);
    first
        .query_one(&db.client, SQL, &[&support::TRANSIT])
        .await
        .unwrap();
    let other = ledger::db::connect(&db.url).await.unwrap();
    let second = Prepared::new(true);
    assert!(second.cached(SQL).is_none());
    assert_eq!(held(&other, SQL).await, 0);
    second
        .query_one(&other, SQL, &[&support::TRANSIT])
        .await
        .unwrap();
    assert_eq!(held(&other, SQL).await, 1);
    assert_eq!(held(&db.client, SQL).await, 1);
}

/// One fixed sequence of commands on a fresh schema, every one through a `Prepared` that is
/// on or off: the outcomes (as `Debug` text, errors included), the account's outbox payloads
/// without what differs by nature (`event_id`, `recorded_at`, and `prev_hash`, which hashes
/// them), and how many protocol-level prepared statements the connection holds at the end.
async fn run_sequence(on: bool) -> (Vec<String>, Vec<Value>, i64) {
    let mut db = support::start().await;
    let p = Prepared::new(on);
    let rt = v2();
    let mut outcomes = Vec::new();
    at(&db.client, "2027-01-01T09:00").await;
    let opening = OpenAccount {
        txn_id: Uuid::from_u128(1),
        transit_id: support::TRANSIT,
    };
    let opened = open::open_account_with(&mut db.client, &p, &rt, SIM, &opening, Stamps::NONE)
        .await
        .unwrap();
    outcomes.push(format!("{opened:?}"));
    let id = opened.account_id;
    let posting = |n: u128, kind: Kind, amount, value_date| Posting {
        txn_id: Uuid::from_u128(n),
        account_id: id,
        kind,
        amount,
        value_date,
        accepted_on: None,
    };
    let deposit = posting(2, Kind::Deposit, dec!(1000.00), d(2027, 1, 1));
    let commands = [
        // a normal posting
        deposit.clone(),
        // rejected: more than the balance
        posting(3, Kind::Withdrawal, dec!(5000.00), d(2027, 1, 1)),
        // the same command again: its stored outcome, nothing new
        deposit.clone(),
        // the same txn_id as a different command: a conflict
        Posting {
            amount: dec!(1.00),
            ..deposit.clone()
        },
    ];
    let run = async |db: &mut support::Db, cmd: &Posting| {
        let r: Result<Outcome, LedgerError> =
            commands::post_with(&mut db.client, &p, &rt, SIM, cmd, Stamps::NONE).await;
        format!("{r:?}")
    };
    for cmd in &commands {
        outcomes.push(run(&mut db, cmd).await);
    }
    // two days later: the first command rolls 1 and 2 January
    at(&db.client, "2027-01-03T09:00").await;
    outcomes.push(
        run(
            &mut db,
            &posting(4, Kind::Deposit, dec!(20.00), d(2027, 1, 3)),
        )
        .await,
    );
    // back-valued: reads the history
    outcomes.push(
        run(
            &mut db,
            &posting(5, Kind::Withdrawal, dec!(30.00), d(2027, 1, 2)),
        )
        .await,
    );
    // and its resubmission
    outcomes.push(
        run(
            &mut db,
            &posting(5, Kind::Withdrawal, dec!(30.00), d(2027, 1, 2)),
        )
        .await,
    );
    let events = support::events(&db.client, id)
        .await
        .into_iter()
        .map(|mut e| {
            let o = e.as_object_mut().unwrap();
            for k in ["event_id", "recorded_at", "prev_hash"] {
                o.remove(k);
            }
            e
        })
        .collect();
    let held: i64 = db
        .client
        .query_one(
            // this query is itself prepared (a `&str`): not counted
            "SELECT count(*) FROM pg_prepared_statements
             WHERE statement NOT LIKE '%pg_prepared_statements%'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    (outcomes, events, held)
}

/// `PREPARED_STATEMENTS` changes no result: the same commands give the same outcomes and the
/// same events with the cache on as off (and on, the connection really holds statements).
#[tokio::test]
async fn postings_come_out_the_same_with_the_cache_on_and_off() {
    let (off_outcomes, off_events, off_held) = run_sequence(false).await;
    let (on_outcomes, on_events, on_held) = run_sequence(true).await;
    // the sequence covers what it says
    let types: Vec<&str> = off_events
        .iter()
        .map(|e| e["event_type"].as_str().unwrap())
        .collect();
    for t in [
        "account_opened",
        "deposited",
        "transaction_rejected",
        "day_closed",
        "withdrawn",
    ] {
        assert!(types.contains(&t), "{t} in {types:?}");
    }
    assert!(
        off_outcomes[1].starts_with("Ok(Accepted"),
        "{off_outcomes:?}"
    );
    assert!(
        off_outcomes[2].starts_with("Ok(Rejected"),
        "{off_outcomes:?}"
    );
    assert_eq!(off_outcomes[1], off_outcomes[3], "the resubmission");
    assert!(
        off_outcomes[4].starts_with("Err(Conflict"),
        "{off_outcomes:?}"
    );
    assert_eq!(off_outcomes[6], off_outcomes[7], "the resubmission");
    // the same results either way
    assert_eq!(on_outcomes, off_outcomes);
    assert_eq!(on_events, off_events);
    assert_eq!(off_held, 0);
    assert!(on_held > 0, "the cache was used");
}
