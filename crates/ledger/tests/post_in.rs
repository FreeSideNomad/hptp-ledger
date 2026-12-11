//! `post_in`: one posting inside the caller's transaction (batch intake spec, "The batch
//! worker"): it commits and rolls back with that transaction, and it takes the accepted day from
//! an instant in the account's zone.
mod support;

use jiff::civil::Date;
use ledger::commands::{self, Kind, Outcome, Posting};
use ledger::open::{self, OpenAccount};
use ledger::prepared::Prepared;
use ledger::store::Stamps;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use support::{Db, SIM, at, d, event_types, v2};
use uuid::Uuid;

async fn opened(db: &mut Db, local: &str) -> i64 {
    at(&db.client, local).await;
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    open::open_account(&mut db.client, &v2(), SIM, &cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id
}

fn deposit(account_id: i64, amount: Decimal, value_date: Date) -> Posting {
    Posting {
        txn_id: Uuid::now_v7(),
        account_id,
        kind: Kind::Deposit,
        amount,
        value_date,
        accepted_on: None,
    }
}

fn toronto(local: &str) -> jiff::Timestamp {
    format!("{local}:00[America/Toronto]")
        .parse::<jiff::ZonedDateTime>()
        .unwrap()
        .timestamp()
}

async fn count(db: &Db, sql: &str, txn: Uuid) -> i64 {
    db.client.query_one(sql, &[&txn]).await.unwrap().get(0)
}

#[tokio::test]
async fn post_in_posts_inside_the_callers_transaction_and_commits_with_it() {
    let mut db = support::start().await;
    let id = opened(&mut db, "2027-01-01T09:00").await;
    let cmd = deposit(id, dec!(10.00), d(2027, 1, 1));
    let tx = db.client.transaction().await.unwrap();
    tx.batch_execute("SAVEPOINT s").await.unwrap();
    let out = commands::post_in(&tx, &Prepared::off(), &v2(), SIM, &cmd, None, Stamps::NONE)
        .await
        .unwrap();
    tx.batch_execute("RELEASE s").await.unwrap();
    // still in the caller's transaction: it is not committed yet
    tx.query_one("SELECT 1", &[]).await.unwrap();
    tx.commit().await.unwrap();
    assert!(matches!(out, Outcome::Accepted { .. }), "{out:?}");
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM command_outcome WHERE txn_id = $1",
            cmd.txn_id
        )
        .await,
        1
    );
    assert_eq!(
        event_types(&db.client, id).await.last().unwrap(),
        "deposited"
    );
}

#[tokio::test]
async fn a_rolled_back_savepoint_leaves_no_posting() {
    let mut db = support::start().await;
    let id = opened(&mut db, "2027-01-01T09:00").await;
    let before: i64 = db
        .client
        .query_one("SELECT version FROM account WHERE id = $1", &[&id])
        .await
        .unwrap()
        .get(0);
    let cmd = deposit(id, dec!(10.00), d(2027, 1, 1));
    let tx = db.client.transaction().await.unwrap();
    tx.batch_execute("SAVEPOINT s").await.unwrap();
    commands::post_in(&tx, &Prepared::off(), &v2(), SIM, &cmd, None, Stamps::NONE)
        .await
        .unwrap();
    tx.batch_execute("ROLLBACK TO s; RELEASE s").await.unwrap();
    tx.commit().await.unwrap();
    let after: i64 = db
        .client
        .query_one("SELECT version FROM account WHERE id = $1", &[&id])
        .await
        .unwrap()
        .get(0);
    assert_eq!(before, after);
    for sql in [
        "SELECT count(*) FROM command_outcome WHERE txn_id = $1",
        "SELECT count(*) FROM ledger_entry WHERE txn_id = $1",
        "SELECT count(*) FROM test.outbox WHERE payload::jsonb->>'txn_id' = ($1::uuid)::text",
    ] {
        assert_eq!(count(&db, sql, cmd.txn_id).await, 0, "{sql}");
    }
}

#[tokio::test]
async fn accepted_at_sets_the_accepted_day_in_the_accounts_zone() {
    let mut db = support::start().await;
    let id = opened(&mut db, "2026-12-30T09:00").await;
    at(&db.client, "2027-01-07T10:00").await;
    // 6 days before the business date: outside the 5-day window when accepted today ...
    let late = deposit(id, dec!(5.00), d(2027, 1, 1));
    let out = commands::post_with(
        &mut db.client,
        &Prepared::off(),
        &v2(),
        SIM,
        &late,
        Stamps::NONE,
    )
    .await
    .unwrap();
    assert!(
        matches!(&out, Outcome::Rejected { reason, .. } if reason == "invalid_value_date"),
        "{out:?}"
    );
    // ... inside it when accepted on 3 January (the upload's day in Toronto)
    let cmd = deposit(id, dec!(5.00), d(2027, 1, 1));
    let tx = db.client.transaction().await.unwrap();
    let out = commands::post_in(
        &tx,
        &Prepared::off(),
        &v2(),
        SIM,
        &cmd,
        Some(toronto("2027-01-03T23:30")),
        Stamps::NONE,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert!(
        matches!(out, Outcome::Accepted { booking_date, value_date, .. }
            if booking_date == d(2027, 1, 7) && value_date == d(2027, 1, 1)),
        "{out:?}"
    );
}

#[tokio::test]
async fn a_stored_outcome_is_returned_and_the_transaction_stays_open() {
    let mut db = support::start().await;
    let id = opened(&mut db, "2027-01-01T09:00").await;
    let cmd = deposit(id, dec!(10.00), d(2027, 1, 1));
    let first = commands::post_with(
        &mut db.client,
        &Prepared::off(),
        &v2(),
        SIM,
        &cmd,
        Stamps::NONE,
    )
    .await
    .unwrap();
    let tx = db.client.transaction().await.unwrap();
    let again = commands::post_in(&tx, &Prepared::off(), &v2(), SIM, &cmd, None, Stamps::NONE)
        .await
        .unwrap();
    assert_eq!(first, again);
    tx.query_one("SELECT 1", &[]).await.unwrap();
    tx.commit().await.unwrap();
}
