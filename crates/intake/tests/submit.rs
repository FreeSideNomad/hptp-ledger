mod support;

use intake::command::Command;
use intake::submit::{self, SubmitError};
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use rust_decimal_macros::dec;
use support::{SIM, at, d, queued, v2};
use uuid::Uuid;

fn deposit(account_id: i64) -> Posting {
    Posting {
        txn_id: Uuid::now_v7(),
        account_id,
        kind: Kind::Deposit,
        amount: dec!(10.00),
        value_date: d(2027, 1, 1),
        accepted_on: None,
    }
}

async fn account(db: &mut support::Db) -> i64 {
    at(&db.client, "2027-01-01T09:00").await;
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    open::open_account(&mut db.client, &v2(), SIM, &cmd)
        .await
        .unwrap()
        .account_id
}

#[tokio::test]
async fn a_valid_command_is_queued_in_its_accounts_group() {
    let mut db = support::start().await;
    let id = account(&mut db).await;
    let cmd = Command::Post(deposit(id));
    submit::submit(&db.client, &cmd).await.unwrap();
    let r = db
        .client
        .query_one(
            "SELECT message, headers->>'x-pgmq-group' FROM pgmq.q_ledger_commands",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        r.get::<_, serde_json::Value>(0),
        serde_json::to_value(&cmd).unwrap()
    );
    assert_eq!(r.get::<_, String>(1), format!("account:{id}"));
}

#[tokio::test]
async fn invalid_or_unknown_commands_are_not_queued() {
    let mut db = support::start().await;
    let id = account(&mut db).await;
    let bad = Command::Post(Posting {
        amount: dec!(0),
        ..deposit(id)
    });
    assert!(matches!(
        submit::submit(&db.client, &bad).await,
        Err(SubmitError::Invalid(p)) if p.len() == 1
    ));
    assert!(matches!(
        submit::submit(&db.client, &Command::Post(deposit(id + 1))).await,
        Err(SubmitError::UnknownAccount(a)) if a == id + 1
    ));
    let open = Command::Open(OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 9,
    });
    assert!(matches!(
        submit::submit(&db.client, &open).await,
        Err(SubmitError::UnknownTransit(9))
    ));
    assert_eq!(queued(&db.client).await, 0);
}

#[tokio::test]
async fn a_txn_id_that_ran_as_another_command_is_a_conflict() {
    let mut db = support::start().await;
    let id = account(&mut db).await;
    let ran = deposit(id);
    commands::post(&mut db.client, &v2(), SIM, &ran)
        .await
        .unwrap();
    let other = Posting {
        amount: dec!(20.00),
        ..ran.clone()
    };
    assert!(matches!(
        submit::submit(&db.client, &Command::Post(other)).await,
        Err(SubmitError::Conflict(t)) if t == ran.txn_id
    ));
    // the same command again (10.0 is 10.00) is queued: running it returns its outcome
    let same = Posting {
        amount: dec!(10.0),
        ..ran.clone()
    };
    submit::submit(&db.client, &Command::Post(same))
        .await
        .unwrap();
    assert_eq!(queued(&db.client).await, 1);
}
