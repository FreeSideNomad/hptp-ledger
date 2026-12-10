mod support;

use ledger::commands::{self, CANCELLED_BY_OPERATOR, Cancelled, Kind, Outcome, Posting};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use rust_decimal_macros::dec;
use support::{SIM, at, d, event_types, events, v2};
use tokio_postgres::Client;
use transaction_rules::AccountTypeRuntime;
use uuid::Uuid;

async fn account(c: &mut Client, rt: &AccountTypeRuntime) -> i64 {
    at(c, "2027-01-01T09:00").await;
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    open::open_account(c, rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id
}

fn deposit(account_id: i64) -> Posting {
    Posting {
        txn_id: Uuid::now_v7(),
        account_id,
        kind: Kind::Deposit,
        amount: dec!(100.00),
        value_date: d(2027, 1, 1),
        accepted_on: None,
    }
}

async fn cancel(c: &mut Client, cmd: &Posting) -> Cancelled {
    let tx = c.transaction().await.unwrap();
    let done = commands::cancel(&tx, SIM, cmd).await.unwrap();
    tx.commit().await.unwrap();
    done
}

#[tokio::test]
async fn a_cancelled_command_is_rejected_by_event_and_never_runs() {
    let mut db = support::start().await;
    let rt = v2();
    let id = account(&mut db.client, &rt).await;
    let before = events(&db.client, id).await.len();
    let cmd = deposit(id);
    let done = cancel(&mut db.client, &cmd).await;
    let ev = events(&db.client, id).await;
    assert_eq!(ev.len(), before + 1);
    let last = ev.last().unwrap();
    assert_eq!(last["event_type"], "transaction_rejected");
    assert_eq!(last["reason"], CANCELLED_BY_OPERATOR);
    assert_eq!(last["rule"], "operator");
    assert_eq!(last["txn_id"], cmd.txn_id.to_string());
    let version = last["version"].as_i64().unwrap();
    assert_eq!(done, Cancelled::Rejected { version });
    // sent again, the command returns its recorded rejection and books nothing
    let again = commands::post(&mut db.client, &rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap();
    assert_eq!(
        again,
        Outcome::Rejected {
            reason: CANCELLED_BY_OPERATOR.into(),
            rule: "operator".into(),
            version
        }
    );
    assert_eq!(events(&db.client, id).await.len(), before + 1);
}

#[tokio::test]
async fn cancelling_a_command_that_ran_changes_nothing() {
    let mut db = support::start().await;
    let rt = v2();
    let id = account(&mut db.client, &rt).await;
    let cmd = deposit(id);
    let outcome = commands::post(&mut db.client, &rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap();
    let before = event_types(&db.client, id).await;
    assert_eq!(
        cancel(&mut db.client, &cmd).await,
        Cancelled::AlreadyDecided(outcome)
    );
    assert_eq!(event_types(&db.client, id).await, before);
}

#[tokio::test]
async fn cancelling_a_command_whose_id_was_used_elsewhere_rejects_it_on_its_own_account() {
    let mut db = support::start().await;
    let rt = v2();
    let first = account(&mut db.client, &rt).await;
    let second = account(&mut db.client, &rt).await;
    let cmd = deposit(first);
    let outcome = commands::post(&mut db.client, &rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap();
    let reuse = Posting {
        account_id: second,
        ..cmd.clone()
    };
    let done = cancel(&mut db.client, &reuse).await;
    let last = events(&db.client, second).await.pop().unwrap();
    assert_eq!(last["reason"], CANCELLED_BY_OPERATOR);
    assert_eq!(
        done,
        Cancelled::Conflicting {
            version: last["version"].as_i64().unwrap()
        }
    );
    // the first account's outcome stays the txn_id's
    let again = commands::post(&mut db.client, &rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap();
    assert_eq!(again, outcome);
}

#[tokio::test]
async fn a_cancel_after_midnight_is_booked_on_the_day_the_account_has_open() {
    let mut db = support::start().await;
    let rt = v2();
    let id = account(&mut db.client, &rt).await;
    at(&db.client, "2027-01-02T09:00").await;
    cancel(&mut db.client, &deposit(id)).await;
    let last = events(&db.client, id).await.pop().unwrap();
    assert_eq!(last["event_type"], "transaction_rejected");
    assert_eq!(last["booking_date"], "2027-01-01");
}

#[test]
fn the_canonical_form_normalises_the_amount() {
    let a = deposit(1);
    let b = Posting {
        amount: dec!(100.0),
        ..a.clone()
    };
    assert_eq!(commands::canonical(&a), commands::canonical(&b));
}
