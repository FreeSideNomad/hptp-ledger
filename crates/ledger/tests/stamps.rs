mod support;

use jiff::Timestamp;
use ledger::catch_up::catch_up;
use ledger::commands::{self, Cancelled, Kind, Posting};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use rust_decimal_macros::dec;
use support::{SIM, at, v2};
use tokio_postgres::Client;
use uuid::Uuid;

type Row = (String, Option<i64>, Option<i64>);

/// Every `test.outbox` row of the account after `after_id`: the event type and both stamps in
/// microseconds since the epoch.
async fn rows(c: &Client, account_id: i64, after_id: i64) -> Vec<Row> {
    c.query(
        "SELECT payload::jsonb->>'event_type',
                (extract(epoch FROM accepted_at) * 1000000)::bigint,
                (extract(epoch FROM handled_at) * 1000000)::bigint
         FROM test.outbox WHERE account_id = $1 AND id > $2 ORDER BY id",
        &[&account_id, &after_id],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| (r.get(0), r.get(1), r.get(2)))
    .collect()
}

async fn last_id(c: &Client) -> i64 {
    c.query_one("SELECT coalesce(max(id), 0) FROM test.outbox", &[])
        .await
        .unwrap()
        .get(0)
}

fn ts(us: i64) -> Timestamp {
    Timestamp::from_microsecond(us).unwrap()
}

fn deposit(account_id: i64, value_date: &str) -> Posting {
    Posting {
        txn_id: Uuid::now_v7(),
        account_id,
        kind: Kind::Deposit,
        amount: dec!(100.00),
        value_date: value_date.parse().unwrap(),
        accepted_on: None,
    }
}

fn open_cmd() -> OpenAccount {
    OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    }
}

const A: i64 = 1_800_000_000_123_456;
const H: i64 = 1_800_000_000_654_321;

fn stamped() -> Stamps {
    Stamps {
        accepted_at: Some(ts(A)),
        handled_at: Some(ts(H)),
    }
}

#[tokio::test]
async fn a_post_writes_both_stamps_on_every_outbox_row_of_its_transaction() {
    let mut db = support::start().await;
    let rt = v2();
    at(&db.client, "2027-01-01T09:00").await;
    let id = open::open_account(&mut db.client, &rt, SIM, &open_cmd(), Stamps::NONE)
        .await
        .unwrap()
        .account_id;
    // two days later: the posting rolls days first, so its transaction writes several events
    at(&db.client, "2027-01-03T09:00").await;
    let before = last_id(&db.client).await;
    commands::post(
        &mut db.client,
        &rt,
        SIM,
        &deposit(id, "2027-01-03"),
        stamped(),
    )
    .await
    .unwrap();
    let got = rows(&db.client, id, before).await;
    assert!(got.len() >= 3, "rolled days and the posting: {got:?}");
    assert!(
        got.iter().any(|(t, _, _)| t == "day_closed"),
        "a rolled day's event is among them: {got:?}"
    );
    for (t, a, h) in &got {
        assert_eq!((*a, *h), (Some(A), Some(H)), "{t}");
    }
}

#[tokio::test]
async fn open_account_cancel_and_catch_up_with_none_write_nulls() {
    let mut db = support::start().await;
    let rt = v2();
    at(&db.client, "2027-01-01T09:00").await;
    let before = last_id(&db.client).await;
    let id = open::open_account(&mut db.client, &rt, SIM, &open_cmd(), Stamps::NONE)
        .await
        .unwrap()
        .account_id;
    let opened = rows(&db.client, id, before).await;
    assert!(!opened.is_empty());
    assert!(opened.iter().all(|(_, a, h)| a.is_none() && h.is_none()));

    let before = last_id(&db.client).await;
    let cmd = deposit(id, "2027-01-01");
    let tx = db.client.transaction().await.unwrap();
    let done = commands::cancel(&tx, SIM, &cmd).await.unwrap();
    tx.commit().await.unwrap();
    assert!(matches!(done, Cancelled::Rejected { .. }));
    let cancelled = rows(&db.client, id, before).await;
    assert_eq!(cancelled.len(), 1);
    assert!(cancelled.iter().all(|(_, a, h)| a.is_none() && h.is_none()));

    at(&db.client, "2027-01-04T09:00").await;
    let before = last_id(&db.client).await;
    let rolled = catch_up(&mut db.client, &rt, SIM, id).await.unwrap();
    assert!(!rolled.rolled.is_empty());
    let swept = rows(&db.client, id, before).await;
    assert!(!swept.is_empty());
    assert!(swept.iter().all(|(_, a, h)| a.is_none() && h.is_none()));
}

#[tokio::test]
async fn a_posting_with_none_writes_nulls_and_an_open_with_stamps_writes_them() {
    let mut db = support::start().await;
    let rt = v2();
    at(&db.client, "2027-01-01T09:00").await;
    let id = open::open_account(&mut db.client, &rt, SIM, &open_cmd(), stamped())
        .await
        .unwrap()
        .account_id;
    let opened = rows(&db.client, id, 0).await;
    assert!(!opened.is_empty());
    assert!(
        opened
            .iter()
            .all(|(_, a, h)| (*a, *h) == (Some(A), Some(H)))
    );
    let before = last_id(&db.client).await;
    commands::post(
        &mut db.client,
        &rt,
        SIM,
        &deposit(id, "2027-01-01"),
        Stamps::NONE,
    )
    .await
    .unwrap();
    let posted = rows(&db.client, id, before).await;
    assert!(!posted.is_empty());
    assert!(posted.iter().all(|(_, a, h)| a.is_none() && h.is_none()));
}
