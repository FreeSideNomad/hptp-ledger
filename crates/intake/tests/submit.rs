mod support;

use intake::command::Command;
use intake::submit::{self, SubmitError};
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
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

fn deposit_of(cmd: &Command) -> Posting {
    match cmd {
        Command::Post(p) => p.clone(),
        Command::Open(_) => unreachable!(),
    }
}

async fn account(db: &mut support::Db) -> i64 {
    at(&db.client, "2027-01-01T09:00").await;
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    open::open_account(&mut db.client, &v2(), SIM, &cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id
}

#[tokio::test]
async fn a_valid_command_is_queued_in_its_accounts_group() {
    let mut db = support::start().await;
    let id = account(&mut db).await;
    let cmd = Command::Post(deposit(id));
    submit::submit(&db.client, SIM, &cmd).await.unwrap();
    let r = db
        .client
        .query_one(
            "SELECT message, headers->>'x-pgmq-group' FROM pgmq.q_ledger_commands",
            &[],
        )
        .await
        .unwrap();
    // queued with the day it was accepted, in the transit's time zone
    let stamped = Command::Post(Posting {
        accepted_on: Some(d(2027, 1, 1)),
        ..deposit_of(&cmd)
    });
    // the body is the command plus the instant it was accepted, in microseconds since the epoch
    let mut body = r.get::<_, serde_json::Value>(0);
    let accepted = body.as_object_mut().unwrap().remove("accepted_at");
    assert_eq!(body, serde_json::to_value(&stamped).unwrap());
    let accepted = accepted.and_then(|a| a.as_i64()).expect("accepted_at");
    let now = jiff::Timestamp::now().as_microsecond();
    assert!(
        (now - 60_000_000..=now).contains(&accepted),
        "accepted_at is the wall clock: {accepted} vs {now}"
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
        submit::submit(&db.client, SIM, &bad).await,
        Err(SubmitError::Invalid(p)) if p.len() == 1
    ));
    assert!(matches!(
        submit::submit(&db.client, SIM, &Command::Post(deposit(id + 1))).await,
        Err(SubmitError::UnknownAccount(a)) if a == id + 1
    ));
    let open = Command::Open(OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 9,
    });
    assert!(matches!(
        submit::submit(&db.client, SIM, &open).await,
        Err(SubmitError::UnknownTransit(9))
    ));
    assert_eq!(queued(&db.client).await, 0);
}

#[tokio::test]
async fn a_txn_id_that_ran_as_another_command_is_a_conflict() {
    let mut db = support::start().await;
    let id = account(&mut db).await;
    let ran = deposit(id);
    commands::post(&mut db.client, &v2(), SIM, &ran, Stamps::NONE)
        .await
        .unwrap();
    let other = Posting {
        amount: dec!(20.00),
        ..ran.clone()
    };
    assert!(matches!(
        submit::submit(&db.client, SIM, &Command::Post(other)).await,
        Err(SubmitError::Conflict(t)) if t == ran.txn_id
    ));
    // the same command again (10.0 is 10.00) is queued: running it returns its outcome
    let same = Posting {
        amount: dec!(10.0),
        ..ran.clone()
    };
    submit::submit(&db.client, SIM, &Command::Post(same))
        .await
        .unwrap();
    assert_eq!(queued(&db.client).await, 1);
}

/// The accepted day is the intake's, not the sender's.
#[tokio::test]
async fn a_sent_accepted_day_is_replaced_by_the_day_the_command_is_queued() {
    let mut db = support::start().await;
    let id = account(&mut db).await;
    let cmd = Posting {
        accepted_on: Some(d(2026, 12, 20)),
        ..deposit(id)
    };
    submit::submit(&db.client, SIM, &Command::Post(cmd))
        .await
        .unwrap();
    let accepted: String = db
        .client
        .query_one(
            "SELECT message->>'accepted_on' FROM pgmq.q_ledger_commands",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(accepted, "2027-01-01");
}

/// Sent again on a later day after it ran, the same command is the same command: it is queued
/// (and returns its outcome), not a conflict.
#[tokio::test]
async fn commands_sent_again_on_a_later_day_after_they_ran_are_queued() {
    let mut db = support::start().await;
    let id = account(&mut db).await;
    let h = intake::handler::LedgerHandler {
        rt: v2(),
        clock: SIM,
    };
    let posting = Command::Post(deposit(id));
    let opening = Command::Open(OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    });
    for cmd in [&posting, &opening] {
        submit::submit(&db.client, SIM, cmd).await.unwrap();
        let body: serde_json::Value = db
            .client
            .query_one(
                "SELECT message FROM pgmq.q_ledger_commands ORDER BY msg_id DESC LIMIT 1",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        let queued_cmd: Command = serde_json::from_value(body).unwrap();
        h.execute(&mut db.client, &queued_cmd, Stamps::NONE)
            .await
            .unwrap();
    }
    at(&db.client, "2027-01-03T09:00").await;
    for cmd in [&posting, &opening] {
        submit::submit(&db.client, SIM, cmd).await.unwrap();
    }
    assert_eq!(queued(&db.client).await, 4);
}

/// 21:00 in Toronto is already the next day in UTC: the accepted day is Toronto's.
#[tokio::test]
async fn the_accepted_day_is_the_transits_date() {
    let mut db = support::start().await;
    let id = account(&mut db).await;
    at(&db.client, "2027-01-01T21:00").await;
    submit::submit(&db.client, SIM, &Command::Post(deposit(id)))
        .await
        .unwrap();
    let accepted: String = db
        .client
        .query_one(
            "SELECT message->>'accepted_on' FROM pgmq.q_ledger_commands",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(accepted, "2027-01-01");
}
