mod support;

use intake::answer::Decided;
use intake::command::Command;
use intake::submit::{self, Checked, SubmitError};
use ledger::commands::Outcome;
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use ledger::prepared::Prepared;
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

/// Check, then send: what the base's `QueuePath` does for a command with no stored outcome.
async fn check_and_send(c: &tokio_postgres::Client, cmd: &Command) -> Result<i64, SubmitError> {
    let checked = submit::check_with(c, &Prepared::off(), cmd).await?;
    assert!(matches!(checked, Checked::New), "{checked:?}");
    submit::send_with(c, cmd).await
}

#[tokio::test]
async fn a_valid_command_is_queued_in_its_accounts_group() {
    let mut db = support::start().await;
    let id = account(&mut db).await;
    let cmd = Command::Post(deposit(id));
    check_and_send(&db.client, &cmd).await.unwrap();
    let r = db
        .client
        .query_one(
            "SELECT message, headers->>'x-pgmq-group' FROM pgmq.q_ledger_commands",
            &[],
        )
        .await
        .unwrap();
    // the body is the command plus the instant it was queued, in microseconds since the epoch;
    // the command has no accepted day: the one that decides it sets it
    let mut body = r.get::<_, serde_json::Value>(0);
    let accepted = body.as_object_mut().unwrap().remove("accepted_at");
    assert_eq!(body, serde_json::to_value(&cmd).unwrap());
    assert!(body["accepted_on"].is_null(), "{body}");
    let accepted = accepted.and_then(|a| a.as_i64()).expect("accepted_at");
    let now = jiff::Timestamp::now().as_microsecond();
    assert!(
        (now - 60_000_000..=now).contains(&accepted),
        "accepted_at is the wall clock: {accepted} vs {now}"
    );
    assert_eq!(r.get::<_, String>(1), format!("account:{id}"));
}

#[tokio::test]
async fn a_sent_posting_has_no_accepted_day_whatever_the_sender_put() {
    let mut db = support::start().await;
    let id = account(&mut db).await;
    let cmd = Posting {
        accepted_on: Some(d(2026, 12, 20)),
        ..deposit(id)
    };
    // `send_with` queues the command as it is; the HTTP layer never sets `accepted_on`
    // (its body refuses the field), and the intake never stamps it
    submit::send_with(&db.client, &Command::Post(cmd))
        .await
        .unwrap();
    let accepted: Option<String> = db
        .client
        .query_one(
            "SELECT message->>'accepted_on' FROM pgmq.q_ledger_commands",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(accepted, Some("2026-12-20".into()));
    // and nothing in `check_with` or `send_with` reads the clock: an unset clock changes nothing
    db.client
        .execute("UPDATE platform_clock SET instant = NULL", &[])
        .await
        .unwrap();
    let cmd = Command::Post(deposit(id));
    check_and_send(&db.client, &cmd).await.unwrap();
    let accepted: Option<String> = db
        .client
        .query_one(
            "SELECT message->>'accepted_on' FROM pgmq.q_ledger_commands ORDER BY msg_id DESC LIMIT 1",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(accepted, None);
}

#[tokio::test]
async fn invalid_or_unknown_commands_are_not_queued() {
    let mut db = support::start().await;
    let id = account(&mut db).await;
    let off = Prepared::off();
    let bad = Command::Post(Posting {
        amount: dec!(0),
        ..deposit(id)
    });
    assert!(matches!(
        submit::check_with(&db.client, &off, &bad).await,
        Err(SubmitError::Invalid(p)) if p.len() == 1
    ));
    assert!(matches!(
        submit::check_with(&db.client, &off, &Command::Post(deposit(id + 1))).await,
        Err(SubmitError::UnknownAccount(a)) if a == id + 1
    ));
    let open = Command::Open(OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 9,
    });
    assert!(matches!(
        submit::check_with(&db.client, &off, &open).await,
        Err(SubmitError::UnknownTransit(9))
    ));
    assert_eq!(queued(&db.client).await, 0);
}

/// The ledger's precedence: the stored outcome is checked before the account or the transit.
#[tokio::test]
async fn a_stored_txn_id_for_another_command_is_a_conflict_before_it_is_not_found() {
    let mut db = support::start().await;
    let id = account(&mut db).await;
    let off = Prepared::off();
    let ran = deposit(id);
    commands::post(&mut db.client, &v2(), SIM, &ran, Stamps::NONE)
        .await
        .unwrap();
    // another amount: a conflict, whether the account exists or not
    for account_id in [id, id + 1000] {
        let other = Posting {
            amount: dec!(20.00),
            account_id,
            ..ran.clone()
        };
        assert!(matches!(
            submit::check_with(&db.client, &off, &Command::Post(other)).await,
            Err(SubmitError::Conflict(t)) if t == ran.txn_id
        ));
    }
    // an opening whose transit does not exist
    let opened = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    open::open_account(&mut db.client, &v2(), SIM, &opened, Stamps::NONE)
        .await
        .unwrap();
    let other = Command::Open(OpenAccount {
        transit_id: 9,
        ..opened.clone()
    });
    assert!(matches!(
        submit::check_with(&db.client, &off, &other).await,
        Err(SubmitError::Conflict(t)) if t == opened.txn_id
    ));
    // a posting under an opening's txn_id, and an opening under a posting's
    let post_as_open = Command::Post(Posting {
        txn_id: opened.txn_id,
        ..deposit(id + 1000)
    });
    assert!(matches!(
        submit::check_with(&db.client, &off, &post_as_open).await,
        Err(SubmitError::Conflict(_))
    ));
    let open_as_post = Command::Open(OpenAccount {
        txn_id: ran.txn_id,
        transit_id: 9,
    });
    assert!(matches!(
        submit::check_with(&db.client, &off, &open_as_post).await,
        Err(SubmitError::Conflict(_))
    ));
    assert_eq!(queued(&db.client).await, 0);
}

/// An identical command that ran is answered from its stored outcome, now or on a later day:
/// `Checked::Stored`, and nothing is queued.
#[tokio::test]
async fn an_identical_command_that_ran_is_stored_not_queued() {
    let mut db = support::start().await;
    let id = account(&mut db).await;
    let off = Prepared::off();
    let ran = deposit(id);
    let outcome = commands::post(&mut db.client, &v2(), SIM, &ran, Stamps::NONE)
        .await
        .unwrap();
    // the same command again (10.0 is 10.00), with another accepted day
    let same = Posting {
        amount: dec!(10.0),
        accepted_on: Some(d(2030, 5, 5)),
        ..ran.clone()
    };
    let checked = submit::check_with(&db.client, &off, &Command::Post(same))
        .await
        .unwrap();
    assert!(
        matches!(&checked, Checked::Stored(Decided::Posting(o @ Outcome::Accepted { .. })) if *o == outcome),
        "{checked:?}"
    );
    let opening = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    let opened = open::open_account(&mut db.client, &v2(), SIM, &opening, Stamps::NONE)
        .await
        .unwrap();
    at(&db.client, "2027-01-03T09:00").await;
    for (cmd, decided) in [
        (Command::Post(ran), Decided::Posting(outcome)),
        (Command::Open(opening), Decided::Opened(opened)),
    ] {
        let checked = submit::check_with(&db.client, &off, &cmd).await.unwrap();
        assert!(
            matches!(&checked, Checked::Stored(d) if *d == decided),
            "{checked:?}"
        );
    }
    assert_eq!(queued(&db.client).await, 0);
}

/// A command that has no stored outcome is `New`, and `submit` checks and queues it; one that
/// has is not queued.
#[tokio::test]
async fn submit_queues_a_new_command_and_not_a_stored_one() {
    let mut db = support::start().await;
    let id = account(&mut db).await;
    let ran = deposit(id);
    assert!(
        submit::submit(&db.client, &Command::Post(ran.clone()))
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(queued(&db.client).await, 1);
    commands::post(&mut db.client, &v2(), SIM, &ran, Stamps::NONE)
        .await
        .unwrap();
    assert!(
        submit::submit(&db.client, &Command::Post(ran))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(queued(&db.client).await, 1);
}
