mod support;

use intake::command::Command;
use intake::db;
use intake::handler::{LedgerHandler, classify};
use intake::submit;
use ledger::LedgerError;
use ledger::commands::{CANCELLED_BY_OPERATOR, Kind, Outcome, Posting};
use ledger::open::{self, OpenAccount};
use reliable_command::tsq;
use reliable_command::worker::{self, Config, Failure};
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
    open::open_account(c, rt, SIM, &cmd)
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
            "SELECT payload FROM outbox WHERE payload->>'event_type' = 'account_opened'",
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
    assert_eq!(items[0].message, serde_json::to_value(&first).unwrap());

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
