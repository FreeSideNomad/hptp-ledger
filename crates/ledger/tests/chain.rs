mod support;

use ledger::commands::{self, Kind, Posting};
use ledger::events::{AccountEvents, hash};
use ledger::open::{self, OpenAccount};
use ledger::store;
use ledger::store::Stamps;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use support::{SIM, TRANSIT, at, d};
use tokio_postgres::Client;
use transaction_rules::AccountTypeRuntime;
use uuid::Uuid;

async fn open(c: &mut Client, rt: &AccountTypeRuntime) -> i64 {
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: TRANSIT,
    };
    open::open_account(c, rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id
}

fn deposit_of(account_id: i64, amount: Decimal) -> Posting {
    Posting {
        txn_id: Uuid::now_v7(),
        account_id,
        kind: Kind::Deposit,
        amount,
        value_date: "2027-01-04".parse().unwrap(),
        accepted_on: None,
    }
}

async fn deposit(c: &mut Client, rt: &AccountTypeRuntime, account_id: i64, amount: Decimal) {
    commands::post(c, rt, SIM, &deposit_of(account_id, amount), Stamps::NONE)
        .await
        .unwrap();
}

/// An account's events as written, in version order: (version, `prev_hash`, the bytes).
async fn chain(c: &Client, account_id: i64) -> Vec<(i64, Option<String>, String)> {
    c.query(
        "SELECT (payload::jsonb->>'version')::bigint, payload::jsonb->>'prev_hash', payload
         FROM test.outbox WHERE account_id = $1 ORDER BY (payload::jsonb->>'version')::bigint",
        &[&account_id],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| (r.get(0), r.get(1), r.get(2)))
    .collect()
}

async fn last_hash(c: &Client, account_id: i64) -> Option<String> {
    c.query_one(
        "SELECT last_hash FROM account WHERE id = $1",
        &[&account_id],
    )
    .await
    .unwrap()
    .get(0)
}

/// Check that `events` link from their first, and that the account row holds the last's hash.
async fn assert_linked(c: &Client, account_id: i64) {
    let events = chain(c, account_id).await;
    for w in events.windows(2) {
        assert_eq!(
            w[1].1,
            Some(hash(w[0].2.as_bytes())),
            "account {account_id} version {}",
            w[1].0
        );
    }
    assert_eq!(
        last_hash(c, account_id).await,
        Some(hash(events.last().unwrap().2.as_bytes()))
    );
}

/// Every writer links each event to the account's previous one: opening, posting, cancelling
/// and the day-end roll. Version 1 has `prev_hash` null; the account row keeps the last hash.
#[tokio::test]
async fn each_event_links_to_the_accounts_previous_event() {
    let mut db = support::start().await;
    let rt = support::v2();
    at(&db.client, "2027-01-04T10:00").await;
    let (a, b) = (
        open(&mut db.client, &rt).await,
        open(&mut db.client, &rt).await,
    );
    for amount in [dec!(100), dec!(250)] {
        deposit(&mut db.client, &rt, a, amount).await;
        deposit(&mut db.client, &rt, b, amount).await;
    }
    let tx = db.client.transaction().await.unwrap();
    commands::cancel(&tx, SIM, &deposit_of(a, dec!(5)))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    at(&db.client, "2027-01-06T09:00").await;
    ledger::catch_up::catch_up(&mut db.client, &rt, SIM, a)
        .await
        .unwrap();

    let events = chain(&db.client, a).await;
    let types: Vec<String> = support::event_types(&db.client, a).await;
    assert!(types.contains(&"transaction_rejected".into()), "{types:?}");
    assert!(types.contains(&"day_closed".into()), "{types:?}");
    assert_eq!((events[0].0, events[0].1.as_deref()), (1, None));
    assert_linked(&db.client, a).await;
    assert_linked(&db.client, b).await;
}

/// A write rolled back leaves the account's hash where it was, and the next write links to the
/// last event committed.
#[tokio::test]
async fn a_rolled_back_write_leaves_the_chain_where_it_was() {
    let mut db = support::start().await;
    let rt = support::v2();
    at(&db.client, "2027-01-04T10:00").await;
    let a = open(&mut db.client, &rt).await;
    deposit(&mut db.client, &rt, a, dec!(100)).await;
    let before = last_hash(&db.client, a).await;

    let tx = db.client.transaction().await.unwrap();
    let row = store::lock_account(&tx, &ledger::prepared::Prepared::off(), a)
        .await
        .unwrap()
        .unwrap();
    let mut ev = AccountEvents::new(
        a,
        TRANSIT,
        row.version,
        row.last_hash.clone(),
        "2027-01-04T15:00:00Z".parse().unwrap(),
    );
    ev.day_end_failed(
        d(2027, 1, 4),
        d(2027, 1, 4),
        d(2027, 1, 4),
        "never committed",
    );
    store::update_account(
        &tx,
        &ledger::prepared::Prepared::off(),
        a,
        &store::AccountUpdate {
            open_day: row.open_day,
            engine_state: row.engine_state.clone(),
            pending: row.pending.clone(),
            version: ev.version(),
            day_end_failed: row.day_end_failed,
            failure_announced: row.failure_announced,
            failed_through: row.failed_through,
            last_hash: ev.last_hash(),
        },
    )
    .await
    .unwrap();
    store::insert_outbox(
        &tx,
        &ledger::prepared::Prepared::off(),
        &ev.rows,
        Stamps::NONE,
    )
    .await
    .unwrap();
    tx.rollback().await.unwrap();

    assert_eq!(last_hash(&db.client, a).await, before);
    deposit(&mut db.client, &rt, a, dec!(100)).await;
    assert_eq!(chain(&db.client, a).await.len(), 3);
    assert_linked(&db.client, a).await;
}

/// An account whose row has no hash (its events were written before the chain existed) starts
/// the chain at its next event, with `prev_hash` null, and links from there.
#[tokio::test]
async fn an_account_without_a_hash_starts_the_chain_with_null() {
    let mut db = support::start().await;
    let rt = support::v2();
    at(&db.client, "2027-01-04T10:00").await;
    let a = open(&mut db.client, &rt).await;
    deposit(&mut db.client, &rt, a, dec!(100)).await;
    db.client
        .execute("UPDATE account SET last_hash = NULL WHERE id = $1", &[&a])
        .await
        .unwrap();
    deposit(&mut db.client, &rt, a, dec!(100)).await;
    deposit(&mut db.client, &rt, a, dec!(100)).await;

    let events = chain(&db.client, a).await;
    assert_eq!(events.len(), 4);
    assert_eq!((events[2].0, events[2].1.as_deref()), (3, None));
    assert_eq!(events[3].1, Some(hash(events[2].2.as_bytes())));
}
