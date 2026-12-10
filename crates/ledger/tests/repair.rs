mod support;

use ledger::LedgerError;
use ledger::commands::{self, Kind, Posting};
use ledger::events::hash;
use ledger::open::{self, OpenAccount};
use ledger::repair::{self, AccountSnapshot};
use ledger::store::Stamps;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use support::{SIM, TRANSIT, at, broken_v2, d, v2};
use tokio_postgres::Client;
use transaction_rules::AccountTypeRuntime;
use uuid::Uuid;

/// An account opened at `local` with `amount` deposited.
async fn funded(c: &mut Client, rt: &AccountTypeRuntime, local: &str, amount: Decimal) -> i64 {
    at(c, local).await;
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: TRANSIT,
    };
    let id = open::open_account(c, rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id;
    deposit(c, rt, id, amount, &local[..10]).await;
    id
}

async fn deposit(
    c: &mut Client,
    rt: &AccountTypeRuntime,
    account_id: i64,
    amount: Decimal,
    value_date: &str,
) -> Uuid {
    let txn_id = Uuid::now_v7();
    let cmd = Posting {
        txn_id,
        account_id,
        kind: Kind::Deposit,
        amount,
        value_date: value_date.parse().unwrap(),
        accepted_on: None,
    };
    commands::post(c, rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap();
    txn_id
}

fn position(s: &AccountSnapshot, name: &str) -> Decimal {
    s.positions.iter().find(|(n, _)| n == name).unwrap().1
}

/// The read returns the account as its last event left it: its version and that event's hash,
/// its dates, its positions in the product's order, and its postings booked on or after the
/// date asked for, in sequence order.
#[tokio::test]
async fn the_read_returns_the_account_as_its_last_event_left_it() {
    let mut db = support::start().await;
    let rt = v2();
    let id = funded(&mut db.client, &rt, "2027-01-04T10:00", dec!(100)).await;
    deposit(&mut db.client, &rt, id, dec!(250), "2027-01-04").await;
    at(&db.client, "2027-01-06T09:00").await;
    ledger::catch_up::catch_up(&mut db.client, &rt, SIM, id)
        .await
        .unwrap();
    let late = deposit(&mut db.client, &rt, id, dec!(30), "2027-01-06").await;

    let s = repair::read_account(&mut db.client, rt.product(), id, d(2027, 1, 6))
        .await
        .unwrap()
        .unwrap();
    let last: String = db
        .client
        .query_one(
            "SELECT payload FROM test.outbox WHERE account_id = $1
             ORDER BY (payload::jsonb->>'version')::bigint DESC LIMIT 1",
            &[&id],
        )
        .await
        .unwrap()
        .get(0);
    let last_event: serde_json::Value = serde_json::from_str(&last).unwrap();
    assert_eq!(s.version, last_event["version"].as_i64().unwrap());
    assert_eq!(s.last_hash, Some(hash(last.as_bytes())));
    assert_eq!(
        (
            s.account_id,
            s.transit_id,
            s.product.as_str(),
            s.product_version
        ),
        (id, TRANSIT, "everyday_savings", 2)
    );
    assert_eq!(
        (s.opened_on, s.open_day, s.failed_day),
        (d(2027, 1, 4), d(2027, 1, 6), None)
    );
    assert_eq!(position(&s, "balance"), dec!(380));
    let names: Vec<&str> = s.positions.iter().map(|(n, _)| n.as_str()).collect();
    let expected: Vec<&str> = rt.product().positions.iter().map(String::as_str).collect();
    assert_eq!(names, expected);
    assert!(s.postings.iter().all(|p| p.booking_date >= d(2027, 1, 6)));
    assert!(s.postings.windows(2).all(|w| w[0].sequence < w[1].sequence));
    let deposits: Vec<_> = s
        .postings
        .iter()
        .filter(|p| p.posting_type == "deposit")
        .collect();
    assert_eq!(deposits.len(), 1);
    assert_eq!(
        (deposits[0].amount, deposits[0].txn_id),
        (dec!(30), Some(late))
    );

    let all = repair::read_account(&mut db.client, rt.product(), id, d(2027, 1, 4))
        .await
        .unwrap()
        .unwrap();
    let amounts: Vec<Decimal> = all
        .postings
        .iter()
        .filter(|p| p.posting_type == "deposit")
        .map(|p| p.amount)
        .collect();
    assert_eq!(amounts, [dec!(100), dec!(250), dec!(30)]);
}

/// A failure the ledger has not announced can still be fixed and booked on its own day, so the
/// read does not report it; once announced, it does.
#[tokio::test]
async fn an_unannounced_failure_is_not_reported() {
    let mut db = support::start().await;
    let rt = broken_v2();
    let id = funded(&mut db.client, &rt, "2027-01-01T09:00", dec!(950000)).await;
    let flagged: Option<String> = db
        .client
        .query_one(
            "SELECT day_end_failed::text FROM account WHERE id = $1",
            &[&id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(flagged.as_deref(), Some("2027-01-01"), "the day-end failed");
    let s = repair::read_account(&mut db.client, rt.product(), id, d(2027, 1, 1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s.failed_day, None);

    at(&db.client, "2027-01-02T00:10").await;
    let done = ledger::catch_up::catch_up(&mut db.client, &rt, SIM, id)
        .await
        .unwrap();
    assert!(done.announced);
    let s = repair::read_account(&mut db.client, rt.product(), id, d(2027, 1, 1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s.failed_day, Some(d(2027, 1, 1)));
    assert_eq!(s.failed_through, Some(d(2027, 1, 1)));

    at(&db.client, "2027-01-03T00:10").await;
    ledger::catch_up::catch_up(&mut db.client, &rt, SIM, id)
        .await
        .unwrap();
    let s = repair::read_account(&mut db.client, rt.product(), id, d(2027, 1, 1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (s.failed_day, s.failed_through),
        (Some(d(2027, 1, 1)), Some(d(2027, 1, 2)))
    );
}

/// A consumer reads with a role that may only select from `account` and `ledger_entry` (the
/// deployment's grant), and gets nothing for an unknown account.
#[tokio::test]
async fn a_role_that_selects_two_tables_can_read() {
    let mut db = support::start().await;
    let rt = v2();
    let id = funded(&mut db.client, &rt, "2027-01-04T10:00", dec!(100)).await;
    db.client
        .batch_execute(
            "CREATE ROLE ledger_repair NOLOGIN;
             GRANT SELECT ON account, ledger_entry TO ledger_repair;
             SET ROLE ledger_repair;",
        )
        .await
        .unwrap();
    let s = repair::read_account(&mut db.client, rt.product(), id, d(2027, 1, 4))
        .await
        .unwrap();
    assert_eq!(s.map(|s| s.account_id), Some(id));
    let none = repair::read_account(&mut db.client, rt.product(), id + 1, d(2027, 1, 4))
        .await
        .unwrap();
    assert!(none.is_none());
}

/// Positions and posting types are named by the product, so it must be the account's: another
/// name, another version, or the same name and version with two positions swapped is refused.
#[tokio::test]
async fn the_read_refuses_another_product() {
    let mut db = support::start().await;
    let rt = v2();
    let id = funded(&mut db.client, &rt, "2027-01-04T10:00", dec!(100)).await;
    let mut renamed = rt.product().clone();
    renamed.name = "something_else".into();
    let mut later = rt.product().clone();
    later.version += 1;
    let mut swapped = rt.product().clone();
    swapped.positions.swap(0, 1);
    for (what, product) in [("name", renamed), ("version", later), ("shape", swapped)] {
        let r = repair::read_account(&mut db.client, &product, id, d(2027, 1, 4)).await;
        assert!(matches!(r, Err(LedgerError::Engine(_))), "{what}: {r:?}");
    }
}
