mod support;

use ledger::LedgerError;
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use support::{SIM, at, d, events, v2};
use uuid::Uuid;

#[tokio::test]
async fn an_account_opens_on_the_transits_date_with_its_pending_day_end() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T23:30").await; // 04:30 on 2 January in UTC
    let rt = v2();
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    let opened = open::open_account(&mut db.client, &rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap();
    assert_eq!(opened.opened_on, d(2027, 1, 1));
    let r = db
        .client
        .query_one(
            "SELECT open_day::text, version, pending IS NOT NULL, day_end_failed IS NULL, product_version
             FROM account WHERE id = $1",
            &[&opened.account_id],
        )
        .await
        .unwrap();
    assert_eq!(r.get::<_, String>(0), "2027-01-01");
    assert_eq!(r.get::<_, i64>(1), 1);
    assert!(r.get::<_, bool>(2) && r.get::<_, bool>(3));
    assert_eq!(r.get::<_, i32>(4), 2);
    let ev = events(&db.client, opened.account_id).await;
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0]["event_type"], "account_opened");
    assert_eq!(ev[0]["event_id"], format!("{}:1", opened.account_id));
    assert_eq!(
        (ev[0]["product"].as_str(), ev[0]["opened_on"].as_str()),
        (Some("everyday_savings"), Some("2027-01-01"))
    );
    assert_eq!(ev[0]["recorded_at"], "2027-01-02T04:30:00Z");
    assert_eq!(ev[0]["txn_id"], cmd.txn_id.to_string());
}

#[tokio::test]
async fn opening_is_idempotent_by_command_id() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T10:00").await;
    let rt = v2();
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    let first = open::open_account(&mut db.client, &rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap();
    at(&db.client, "2027-01-02T10:00").await;
    let again = open::open_account(&mut db.client, &rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap();
    assert_eq!(first, again);
    let n: i64 = db
        .client
        .query_one("SELECT count(*) FROM account", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(n, 1);
    let other = OpenAccount {
        transit_id: 2,
        ..cmd
    };
    assert!(matches!(
        open::open_account(&mut db.client, &rt, SIM, &other, Stamps::NONE).await,
        Err(LedgerError::Conflict(_))
    ));
}

#[tokio::test]
async fn an_unknown_transit_is_not_found() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T10:00").await;
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 9,
    };
    assert!(matches!(
        open::open_account(&mut db.client, &v2(), SIM, &cmd, Stamps::NONE).await,
        Err(LedgerError::NotFound(_))
    ));
    assert!(matches!(
        open::create_transit(&db.client, 2, "Mars/Olympus").await,
        Err(LedgerError::TimeZone(_))
    ));
}

#[tokio::test]
async fn opening_twice_at_the_same_time_opens_one_account() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T10:00").await;
    let rt = v2();
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    let mut other = ledger::db::connect(&db.url).await.unwrap();
    let (a, b) = tokio::join!(
        open::open_account(&mut db.client, &rt, SIM, &cmd, Stamps::NONE),
        open::open_account(&mut other, &rt, SIM, &cmd, Stamps::NONE)
    );
    assert_eq!(a.unwrap(), b.unwrap());
    let n: i64 = db
        .client
        .query_one("SELECT count(*) FROM account", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(n, 1);
}
