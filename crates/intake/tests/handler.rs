mod support;

use intake::answer::Decided;
use intake::command::Command;
use intake::db;
use intake::handler::{LedgerHandler, classify};
use intake::submit;
use ledger::LedgerError;
use ledger::commands::{CANCELLED_BY_OPERATOR, Kind, Outcome, Posting};
use ledger::open::{self, OpenAccount};
use ledger::prepared::Prepared;
use ledger::store::Stamps;
use reliable_command::tsq;
use reliable_command::worker::{self, Config, Failure, Handler};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::sync::Arc;
use support::{SIM, at, broken_v2, d, events, expire_waits, queued, v2};
use tokio_postgres::Client;
use transaction_rules::AccountTypeRuntime;
use uuid::Uuid;

async fn account(c: &mut Client, rt: &AccountTypeRuntime) -> i64 {
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    open::open_account(c, rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id
}

fn post(account_id: i64, kind: Kind, amount: Decimal) -> Command {
    Command::Post(Posting {
        txn_id: Uuid::now_v7(),
        account_id,
        kind,
        amount,
        value_date: d(2027, 1, 1),
        accepted_on: None,
    })
}

fn handler(rt: AccountTypeRuntime) -> LedgerHandler {
    LedgerHandler { rt, clock: SIM }
}

fn cfg() -> Config {
    Config {
        idle: std::time::Duration::from_millis(10),
        ..Config::default()
    }
}

/// Run until nothing is ready.
async fn drain(c: &mut Client, h: &LedgerHandler) {
    while worker::run_once(c, &db::queue(), h, &cfg()).await.unwrap() {}
}

fn types(ev: &[serde_json::Value]) -> Vec<&str> {
    ev.iter()
        .map(|e| e["event_type"].as_str().unwrap())
        .collect()
}

fn txn_ids(ev: &[serde_json::Value]) -> Vec<String> {
    ev.iter()
        .filter_map(|e| e["txn_id"].as_str().map(str::to_string))
        .collect()
}

#[tokio::test]
async fn results_are_classified_as_done_retried_or_parked() {
    let db = support::start().await;
    let accepted = Outcome::Accepted {
        booking_date: d(2027, 1, 1),
        value_date: d(2027, 1, 1),
        version: 2,
    };
    let rejected = Outcome::Rejected {
        reason: "insufficient_funds".into(),
        rule: "no_overdraft".into(),
        version: 2,
    };
    for done in [Ok(Some(accepted)), Ok(Some(rejected)), Ok(None)] {
        assert_eq!(classify(&done), Ok(()));
    }
    let repair = Ok(Some(Outcome::UnderRepair { day: d(2027, 1, 1) }));
    assert!(matches!(classify(&repair), Err(Failure::Permanent(_))));

    let deterministic = db.client.query_one("SELECT 1/0", &[]).await.unwrap_err();
    assert!(matches!(
        classify(&Err(LedgerError::Db(deterministic))),
        Err(Failure::Permanent(_))
    ));
    let mut holder = ledger::db::connect(&db.url).await.unwrap();
    let hold = holder.transaction().await.unwrap();
    hold.execute("SELECT 1 FROM transit FOR UPDATE", &[])
        .await
        .unwrap();
    db.client
        .batch_execute("SET lock_timeout = '50ms'")
        .await
        .unwrap();
    let timeout = db
        .client
        .query_one("SELECT 1 FROM transit FOR UPDATE", &[])
        .await
        .unwrap_err();
    assert!(matches!(
        classify(&Err(LedgerError::Db(timeout))),
        Err(Failure::Transient(_))
    ));
    hold.rollback().await.unwrap();
    assert!(matches!(
        classify(&Err(LedgerError::Clock("unset".into()))),
        Err(Failure::Transient(_))
    ));
    for permanent in [
        LedgerError::Conflict("x".into()),
        LedgerError::NotFound("x".into()),
        LedgerError::Engine("x".into()),
        LedgerError::TimeZone("x".into()),
    ] {
        assert!(matches!(
            classify(&Err(permanent)),
            Err(Failure::Permanent(_))
        ));
    }
}

#[tokio::test]
async fn a_queued_deposit_and_a_rejected_withdrawal_end_in_their_events() {
    let mut db = support::start().await;
    let h = handler(v2());
    at(&db.client, "2027-01-01T09:00").await;
    let id = account(&mut db.client, &h.rt).await;
    for cmd in [
        post(id, Kind::Deposit, dec!(100.00)),
        post(id, Kind::Withdrawal, dec!(500.00)),
    ] {
        submit::submit(&db.client, &cmd).await.unwrap();
    }
    drain(&mut db.client, &h).await;
    let ev = events(&db.client, id).await;
    assert_eq!(
        types(&ev),
        ["account_opened", "deposited", "transaction_rejected"]
    );
    assert_eq!(queued(&db.client).await, 0);
}

/// `(accepted_at, handled_at)` in microseconds of every outbox row of the account, in id order.
async fn stamps_of_rows(c: &Client, account_id: i64) -> Vec<(Option<i64>, Option<i64>)> {
    c.query(
        "SELECT (extract(epoch FROM accepted_at) * 1000000)::bigint,
                (extract(epoch FROM handled_at) * 1000000)::bigint
         FROM test.outbox WHERE account_id = $1 ORDER BY id",
        &[&account_id],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| (r.get(0), r.get(1)))
    .collect()
}

#[tokio::test]
async fn a_queued_command_stamps_its_events_and_a_body_without_accepted_at_does_not() {
    let mut db = support::start().await;
    let h = handler(v2());
    at(&db.client, "2027-01-01T09:00").await;
    let id = account(&mut db.client, &h.rt).await;
    let before = jiff::Timestamp::now().as_microsecond();
    submit::submit(&db.client, &post(id, Kind::Deposit, dec!(100.00)))
        .await
        .unwrap();
    // a body queued by hand, as an api without stamps would have
    let plain = serde_json::to_value(post(id, Kind::Deposit, dec!(5.00))).unwrap();
    db::queue()
        .send(&db.client, &plain, &format!("account:{id}"))
        .await
        .unwrap();
    drain(&mut db.client, &h).await;
    let after = jiff::Timestamp::now().as_microsecond();
    let rows = stamps_of_rows(&db.client, id).await;
    // account_opened (no stamps: opened directly), then the stamped deposit, then the plain one
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert_eq!(rows[0], (None, None));
    let (a, hd) = (rows[1].0.unwrap(), rows[1].1.unwrap());
    assert!(before <= a && a <= hd && hd <= after, "{rows:?}");
    assert_eq!(rows[2], (None, None));
}

#[tokio::test]
async fn a_queued_opening_announces_its_command_id() {
    let mut db = support::start().await;
    let h = handler(v2());
    at(&db.client, "2027-01-01T09:00").await;
    let txn = Uuid::now_v7();
    let cmd = Command::Open(OpenAccount {
        txn_id: txn,
        transit_id: 1,
    });
    submit::submit(&db.client, &cmd).await.unwrap();
    drain(&mut db.client, &h).await;
    let ev: serde_json::Value = db
        .client
        .query_one(
            "SELECT payload::jsonb FROM test.outbox WHERE payload::jsonb->>'event_type' = 'account_opened'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(ev["txn_id"], txn.to_string());
}

#[tokio::test]
async fn a_malformed_message_is_parked() {
    let mut db = support::start().await;
    let body = serde_json::json!({ "command": "teleport", "txn_id": Uuid::nil() });
    db::queue()
        .send(&db.client, &body, "account:1")
        .await
        .unwrap();
    drain(&mut db.client, &handler(v2())).await;
    let items = tsq::list(&db.client, &db::queue()).await.unwrap();
    assert!(
        items[0].reason.starts_with("malformed command"),
        "{}",
        items[0].reason
    );
    assert_eq!(items[0].message, body);
}

/// An account whose day-end of 2027-01-01 fails (balance over 900,000.00 under `broken_v2`),
/// with the clock on 2027-01-02.
async fn under_repair(db: &mut support::Db, h: &LedgerHandler) -> i64 {
    at(&db.client, "2027-01-01T09:00").await;
    let id = account(&mut db.client, &h.rt).await;
    submit::submit(&db.client, &post(id, Kind::Deposit, dec!(950000.00)))
        .await
        .unwrap();
    drain(&mut db.client, h).await;
    at(&db.client, "2027-01-02T09:00").await;
    id
}

#[tokio::test]
async fn an_account_under_repair_keeps_its_commands_in_order_until_an_operator_retries() {
    let mut db = support::start().await;
    let broken = handler(broken_v2());
    let id = under_repair(&mut db, &broken).await;
    let withdraw = post(id, Kind::Withdrawal, dec!(950000.00));
    let deposit = post(id, Kind::Deposit, dec!(5.00));
    submit::submit(&db.client, &withdraw).await.unwrap();
    submit::submit(&db.client, &deposit).await.unwrap();
    drain(&mut db.client, &broken).await;
    let items = tsq::list(&db.client, &db::queue()).await.unwrap();
    assert_eq!(items.len(), 1);
    assert!(
        items[0].reason.starts_with("account_under_repair"),
        "{}",
        items[0].reason
    );
    assert_eq!(
        items[0].fifo_group.as_deref(),
        Some(format!("account:{id}").as_str())
    );
    // the deposit waits behind the parked withdrawal
    assert_eq!(queued(&db.client).await, 2);

    // the product is fixed; the operator retries: the withdrawal runs, then the deposit
    let fixed = handler(v2());
    assert!(
        tsq::retry(&mut db.client, &db::queue(), items[0].id)
            .await
            .unwrap()
    );
    drain(&mut db.client, &fixed).await;
    let ev = events(&db.client, id).await;
    let postings: Vec<_> = ev
        .iter()
        .filter(|e| e["event_type"] == "withdrawn" || e["event_type"] == "deposited")
        .cloned()
        .collect();
    let expected = [withdraw.txn_id().to_string(), deposit.txn_id().to_string()];
    assert_eq!(txn_ids(&postings)[1..], expected);
    assert_eq!(queued(&db.client).await, 0);
}

#[tokio::test]
async fn a_cancelled_command_ends_in_a_rejection_and_the_account_goes_on() {
    let mut db = support::start().await;
    let broken = handler(broken_v2());
    let id = under_repair(&mut db, &broken).await;
    let withdraw = post(id, Kind::Withdrawal, dec!(10.00));
    submit::submit(&db.client, &withdraw).await.unwrap();
    drain(&mut db.client, &broken).await;
    let item = tsq::list(&db.client, &db::queue()).await.unwrap()[0].clone();
    assert!(
        tsq::cancel(
            &mut db.client,
            &db::queue(),
            item.id,
            "customer withdrew it",
            &broken
        )
        .await
        .unwrap()
    );
    let last = events(&db.client, id).await.pop().unwrap();
    assert_eq!(last["event_type"], "transaction_rejected");
    assert_eq!(last["reason"], CANCELLED_BY_OPERATOR);
    // flagged but not announced: the open day, not yet closed, takes it
    assert_eq!(last["booking_date"], "2027-01-01");
    assert_eq!(last["txn_id"], withdraw.txn_id().to_string());
    assert_eq!(queued(&db.client).await, 0);
}

#[tokio::test]
async fn a_cancelled_opening_changes_nothing_but_the_queue() {
    let mut db = support::start().await;
    let h = handler(v2());
    let body = serde_json::to_value(Command::Open(OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    }))
    .unwrap();
    // the clock is unset: the opening fails 3 times and is parked
    db::queue().send(&db.client, &body, "open:x").await.unwrap();
    for _ in 0..3 {
        drain(&mut db.client, &h).await;
        expire_waits(&db.client).await;
    }
    let item = tsq::list(&db.client, &db::queue()).await.unwrap()[0].clone();
    assert!(item.reason.contains("after 3 attempts"), "{}", item.reason);
    assert!(
        tsq::cancel(&mut db.client, &db::queue(), item.id, "x", &h)
            .await
            .unwrap()
    );
    let accounts: i64 = db
        .client
        .query_one("SELECT count(*) FROM account", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!((accounts, queued(&db.client).await), (0, 0));
}

#[tokio::test]
async fn a_technical_failure_is_retried_then_parked_and_the_order_still_holds() {
    let mut db = support::start().await;
    let h = handler(v2());
    at(&db.client, "2027-01-01T09:00").await;
    let id = account(&mut db.client, &h.rt).await;
    let first = post(id, Kind::Deposit, dec!(1.00));
    let second = post(id, Kind::Deposit, dec!(2.00));
    submit::submit(&db.client, &first).await.unwrap();
    submit::submit(&db.client, &second).await.unwrap();

    // another session holds the account row: the worker's command times out on the lock
    let mut worker_db = ledger::db::connect(&db.url).await.unwrap();
    worker_db
        .batch_execute("SET lock_timeout = '100ms'")
        .await
        .unwrap();
    let mut holder = ledger::db::connect(&db.url).await.unwrap();
    let hold = holder.transaction().await.unwrap();
    hold.query("SELECT 1 FROM account WHERE id = $1 FOR UPDATE", &[&id])
        .await
        .unwrap();
    for _ in 0..3 {
        drain(&mut worker_db, &h).await;
        expire_waits(&db.client).await;
    }
    let items = tsq::list(&db.client, &db::queue()).await.unwrap();
    assert_eq!((items.len(), items[0].attempts), (1, 3));
    // the first deposit, queued as it is: no accepted day, the one that decides it sets it
    let parked = serde_json::to_value(&first).unwrap();
    // the intake adds the instant it accepted the command, outside `Command`
    let mut body = items[0].message.clone();
    let accepted = body.as_object_mut().unwrap().remove("accepted_at");
    assert!(accepted.and_then(|a| a.as_i64()).is_some_and(|a| a > 0));
    assert_eq!(body, parked);

    hold.rollback().await.unwrap();
    // parked: the second deposit does not overtake the first
    drain(&mut worker_db, &h).await;
    assert_eq!(types(&events(&db.client, id).await), ["account_opened"]);
    assert!(
        tsq::retry(&mut db.client, &db::queue(), items[0].id)
            .await
            .unwrap()
    );
    drain(&mut worker_db, &h).await;
    let ev = events(&db.client, id).await;
    assert_eq!(
        txn_ids(&ev[1..]),
        [first.txn_id().to_string(), second.txn_id().to_string()]
    );
}

#[tokio::test]
async fn workers_running_at_once_keep_each_accounts_order() {
    let mut db = support::start().await;
    let h = Arc::new(handler(v2()));
    at(&db.client, "2027-01-01T09:00").await;
    let mut accounts = Vec::new();
    for _ in 0..20 {
        accounts.push(account(&mut db.client, &h.rt).await);
    }
    // per account: deposit 100, withdraw 80, withdraw 30 (rejected only in this order), deposit 5
    let steps = [
        (Kind::Deposit, dec!(100.00)),
        (Kind::Withdrawal, dec!(80.00)),
        (Kind::Withdrawal, dec!(30.00)),
        (Kind::Deposit, dec!(5.00)),
    ];
    let mut sent = std::collections::HashMap::new();
    for (kind, amount) in steps {
        for &id in &accounts {
            let cmd = post(id, kind, amount);
            sent.entry(id)
                .or_insert_with(Vec::new)
                .push(cmd.txn_id().to_string());
            submit::submit(&db.client, &cmd).await.unwrap();
        }
    }
    let (stop_tx, stop) = tokio::sync::watch::channel(false);
    let mut runs = Vec::new();
    for _ in 0..4 {
        let mut c = ledger::db::connect(&db.url).await.unwrap();
        let (h, stop) = (h.clone(), stop.clone());
        runs.push(tokio::spawn(async move {
            worker::run(&mut c, &db::queue(), &*h, &cfg(), stop).await
        }));
    }
    while queued(&db.client).await > 0 {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    stop_tx.send(true).unwrap();
    for run in runs {
        run.await.unwrap().unwrap();
    }
    for id in accounts {
        let ev = events(&db.client, id).await;
        assert_eq!(
            types(&ev),
            [
                "account_opened",
                "deposited",
                "withdrawn",
                "transaction_rejected",
                "deposited"
            ],
            "account {id}"
        );
        assert_eq!(txn_ids(&ev[1..]), sent[&id], "account {id}");
    }
}

fn posting_of(cmd: &Command) -> Posting {
    match cmd {
        Command::Post(p) => p.clone(),
        Command::Open(_) => unreachable!(),
    }
}

fn deposit_on(account_id: i64, amount: Decimal, value_date: jiff::civil::Date) -> Command {
    Command::Post(Posting {
        txn_id: Uuid::now_v7(),
        account_id,
        kind: Kind::Deposit,
        amount,
        value_date,
        accepted_on: None,
    })
}

/// Deposits sent on Jan 2 wait behind a parked command until Jan 9. Their accepted day is the
/// day they are decided, so a value date of Jan 2 is then 7 days back, outside the 5-day request
/// window: both are rejected `invalid_value_date`, booked on Jan 9 (docs/design/sync-posting.md,
/// "The accepted day"). One valued Jan 6 is inside it, and accepted.
#[tokio::test]
async fn deposits_queued_behind_a_repair_are_decided_on_the_day_they_run() {
    let mut db = support::start().await;
    let broken = handler(broken_v2());
    let id = under_repair(&mut db, &broken).await;
    let blocker = deposit_on(id, dec!(1.00), d(2027, 1, 2));
    let waiting = deposit_on(id, dec!(5.00), d(2027, 1, 2));
    let recent = deposit_on(id, dec!(7.00), d(2027, 1, 6));
    for cmd in [&blocker, &waiting, &recent] {
        submit::submit(&db.client, cmd).await.unwrap();
    }
    drain(&mut db.client, &broken).await;
    let item = tsq::list(&db.client, &db::queue()).await.unwrap()[0].clone();
    at(&db.client, "2027-01-09T09:00").await;
    let fixed = handler(v2());
    assert!(
        tsq::retry(&mut db.client, &db::queue(), item.id)
            .await
            .unwrap()
    );
    drain(&mut db.client, &fixed).await;
    let ev = events(&db.client, id).await;
    let of = |cmd: &Command| {
        let e = ev
            .iter()
            .find(|e| e["txn_id"] == cmd.txn_id().to_string())
            .unwrap();
        (
            e["event_type"].as_str().unwrap().to_string(),
            e["booking_date"].as_str().unwrap().to_string(),
            e["reason"].as_str().map(str::to_string),
        )
    };
    for cmd in [&blocker, &waiting] {
        assert_eq!(
            of(cmd),
            (
                "transaction_rejected".into(),
                "2027-01-09".into(),
                Some("invalid_value_date".into())
            )
        );
    }
    assert_eq!(of(&recent), ("deposited".into(), "2027-01-09".into(), None));
}

/// Once `day_end_failed` for Jan 1 is published, a cancel on Jan 5 books its rejection on the
/// repair day (Jan 5), never into the day announced as failed.
#[tokio::test]
async fn a_cancel_after_the_failure_was_announced_books_on_the_repair_day() {
    let mut db = support::start().await;
    let broken = handler(broken_v2());
    let id = under_repair(&mut db, &broken).await;
    ledger::catch_up::catch_up(&mut db.client, &broken.rt, SIM, id)
        .await
        .unwrap();
    let withdraw = post(id, Kind::Withdrawal, dec!(10.00));
    submit::submit(&db.client, &withdraw).await.unwrap();
    drain(&mut db.client, &broken).await;
    at(&db.client, "2027-01-05T09:00").await;
    let item = tsq::list(&db.client, &db::queue()).await.unwrap()[0].clone();
    assert!(
        tsq::cancel(&mut db.client, &db::queue(), item.id, "x", &broken)
            .await
            .unwrap()
    );
    let ev = events(&db.client, id).await;
    assert!(ev.iter().any(|e| e["event_type"] == "day_end_failed"));
    let last = ev.last().unwrap();
    assert_eq!(last["event_type"], "transaction_rejected");
    assert_eq!(last["booking_date"], "2027-01-05");
}

/// A message read again after its command committed (the worker died before deleting it)
/// publishes nothing more.
#[tokio::test]
async fn a_message_run_twice_publishes_one_event() {
    let mut db = support::start().await;
    let h = handler(v2());
    at(&db.client, "2027-01-01T09:00").await;
    let id = account(&mut db.client, &h.rt).await;
    let body = serde_json::to_value(post(id, Kind::Deposit, dec!(10.00))).unwrap();
    h.handle(&mut db.client, &body).await.unwrap();
    h.handle(&mut db.client, &body).await.unwrap();
    assert_eq!(
        types(&events(&db.client, id).await),
        ["account_opened", "deposited"]
    );
}

/// A parked opening is cancelled by deleting it, whatever holds its `txn_id`.
#[tokio::test]
async fn an_opening_parked_for_a_txn_id_of_another_command_can_be_cancelled() {
    let mut db = support::start().await;
    let h = handler(v2());
    at(&db.client, "2027-01-01T09:00").await;
    let id = account(&mut db.client, &h.rt).await;
    let deposit = post(id, Kind::Deposit, dec!(10.00));
    h.execute(&mut db.client, &deposit, Stamps::NONE)
        .await
        .unwrap();
    let first = Command::Open(OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    });
    h.execute(&mut db.client, &first, Stamps::NONE)
        .await
        .unwrap();
    db.client
        .execute(
            "INSERT INTO transit (id, time_zone) VALUES (2, 'Europe/Paris')",
            &[],
        )
        .await
        .unwrap();
    for clash in [
        // the deposit's txn_id
        OpenAccount {
            txn_id: deposit.txn_id(),
            transit_id: 1,
        },
        // the first opening's txn_id, for another transit
        OpenAccount {
            txn_id: first.txn_id(),
            transit_id: 2,
        },
    ] {
        let cmd = Command::Open(clash);
        assert!(matches!(
            h.execute(&mut db.client, &cmd, Stamps::NONE).await,
            Err(LedgerError::Conflict(_))
        ));
        let tx = db.client.transaction().await.unwrap();
        h.cancelled(&tx, &serde_json::to_value(&cmd).unwrap())
            .await
            .unwrap();
        tx.rollback().await.unwrap();
    }
}

/// `decide` returns the ledger's raw result, for the answer function: an opening's `Opened`, a
/// posting's `Outcome`, and the ledger's errors as they are.
#[tokio::test]
async fn decide_returns_the_ledgers_result_as_it_is() {
    let mut db = support::start().await;
    let h = handler(v2());
    at(&db.client, "2027-01-01T09:00").await;
    let off = Prepared::off();
    // an opening
    let opening = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    let Ok(Decided::Opened(opened)) = h
        .decide(
            &mut db.client,
            &off,
            &Command::Open(opening.clone()),
            Stamps::NONE,
        )
        .await
    else {
        panic!("an opening is Opened")
    };
    assert_eq!(opened.opened_on, d(2027, 1, 1));
    // the same opening again is the stored result
    let again = h
        .decide(&mut db.client, &off, &Command::Open(opening), Stamps::NONE)
        .await;
    assert!(
        matches!(again, Ok(Decided::Opened(ref o)) if *o == opened),
        "{again:?}"
    );
    // a posting
    let dep = post(opened.account_id, Kind::Deposit, dec!(100.00));
    let decided = h.decide(&mut db.client, &off, &dep, Stamps::NONE).await;
    assert!(
        matches!(decided, Ok(Decided::Posting(Outcome::Accepted { .. }))),
        "{decided:?}"
    );
    // its txn_id reused for another command: the ledger's conflict
    let Command::Post(p) = &dep else {
        unreachable!()
    };
    let other = Command::Post(Posting {
        amount: dec!(7.00),
        ..p.clone()
    });
    let clash = h.decide(&mut db.client, &off, &other, Stamps::NONE).await;
    assert!(matches!(clash, Err(LedgerError::Conflict(_))), "{clash:?}");
}

#[tokio::test]
async fn decide_ignores_a_commands_accepted_day() {
    let mut db = support::start().await;
    let h = handler(v2());
    at(&db.client, "2027-01-01T09:00").await;
    let id = account(&mut db.client, &h.rt).await;
    at(&db.client, "2027-01-08T09:00").await;
    // value-dated Jan 1, "accepted" on Jan 1: inside the 5-day request window if the sender's
    // accepted day counted; decided on Jan 8 it is 7 days back, outside it
    let cmd = Command::Post(Posting {
        accepted_on: Some(d(2027, 1, 1)),
        ..posting_of(&deposit_on(id, dec!(1.00), d(2027, 1, 1)))
    });
    let decided = h
        .decide(&mut db.client, &Prepared::off(), &cmd, Stamps::NONE)
        .await;
    assert!(
        matches!(&decided, Ok(Decided::Posting(Outcome::Rejected { reason, rule, .. }))
            if reason == "invalid_value_date" && rule == "command"),
        "{decided:?}"
    );
}

#[tokio::test]
async fn decide_returns_an_account_under_repair_as_an_outcome() {
    let mut db = support::start().await;
    let broken = handler(broken_v2());
    let id = under_repair(&mut db, &broken).await;
    let decided = broken
        .decide(
            &mut db.client,
            &Prepared::off(),
            &post(id, Kind::Deposit, dec!(5.00)),
            Stamps::NONE,
        )
        .await;
    assert!(
        matches!(decided, Ok(Decided::Posting(Outcome::UnderRepair { day })) if day == d(2027, 1, 1)),
        "{decided:?}"
    );
}
