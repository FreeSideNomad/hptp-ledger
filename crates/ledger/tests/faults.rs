//! The test-only fault points. Built only with `--features test-hooks`.
#![cfg(feature = "test-hooks")]
mod support;

use ledger::commands::{self, Kind, Posting};
use ledger::faults;
use ledger::open::{self, OpenAccount};
use ledger::prepared::Prepared;
use ledger::store::Stamps;
use rust_decimal_macros::dec;
use support::{SIM, at, d, v2};
use uuid::Uuid;

#[tokio::test]
async fn an_armed_point_panics_for_its_key_only_and_as_often_as_armed() {
    let (key, other) = (Uuid::now_v7(), Uuid::now_v7());
    faults::panic_at(key, "p", 2);
    faults::hit(other, "p").await;
    faults::hit(key, "q").await;
    for _ in 0..2 {
        let r = tokio::spawn(async move { faults::hit(key, "p").await }).await;
        assert!(r.unwrap_err().is_panic());
    }
    // disarmed after two
    faults::hit(key, "p").await;
}

#[tokio::test]
async fn a_paused_point_waits_until_released_for_every_hit() {
    let key = Uuid::now_v7();
    let paused = faults::pause_at(key, "p");
    let a = tokio::spawn(async move { faults::hit(key, "p").await });
    let b = tokio::spawn(async move { faults::hit(key, "p").await });
    paused.reached(2).await;
    assert!(!a.is_finished() && !b.is_finished());
    paused.release();
    a.await.unwrap();
    b.await.unwrap();
    // released: no longer armed
    faults::hit(key, "p").await;
}

#[tokio::test]
async fn a_panic_inside_post_in_leaves_nothing_once_its_connection_is_gone() {
    let mut db = support::start().await;
    at(&db.client, "2027-01-01T09:00").await;
    let id = open::open_account(
        &mut db.client,
        &v2(),
        SIM,
        &OpenAccount {
            txn_id: Uuid::now_v7(),
            transit_id: 1,
        },
        Stamps::NONE,
    )
    .await
    .unwrap()
    .account_id;
    let cmd = Posting {
        txn_id: Uuid::now_v7(),
        account_id: id,
        kind: Kind::Deposit,
        amount: dec!(10.00),
        value_date: d(2027, 1, 1),
        accepted_on: None,
    };
    faults::panic_at(cmd.txn_id, "post_in.after_update_account", 1);
    let url = db.url.clone();
    let task = tokio::spawn(async move {
        let mut c = ledger::db::connect(&url).await.unwrap();
        commands::post_with(&mut c, &Prepared::off(), &v2(), SIM, &cmd, Stamps::NONE).await
    });
    assert!(task.await.unwrap_err().is_panic());
    let n: i64 = db
        .client
        .query_one(
            "SELECT count(*) FROM ledger_entry WHERE account_id = $1",
            &[&id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(n, 0);
}
