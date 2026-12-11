//! `LedgerHandler::decide`: the ledger's raw result for one command of the command API.
mod support;

use intake::answer::Decided;
use intake::command::Command;
use intake::handler::LedgerHandler;
use ledger::LedgerError;
use ledger::commands::{Kind, Outcome, Posting};
use ledger::open::{self, OpenAccount};
use ledger::prepared::Prepared;
use ledger::store::Stamps;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use support::{SIM, at, broken_v2, d, v2};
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

/// An account whose day-end of 2027-01-01 fails (balance over 900,000.00 under `broken_v2`),
/// with the clock on 2027-01-02.
async fn under_repair(db: &mut support::Db, h: &LedgerHandler) -> i64 {
    at(&db.client, "2027-01-01T09:00").await;
    let id = account(&mut db.client, &h.rt).await;
    h.decide(
        &mut db.client,
        &Prepared::off(),
        &post(id, Kind::Deposit, dec!(950000.00)),
        Stamps::NONE,
    )
    .await
    .unwrap();
    at(&db.client, "2027-01-02T09:00").await;
    id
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
