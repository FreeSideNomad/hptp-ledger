use intake::command::Command;
use ledger::commands::{Kind, Posting};
use ledger::open::OpenAccount;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::json;
use uuid::Uuid;

fn deposit(account_id: i64, amount: Decimal) -> Command {
    Command::Post(Posting {
        txn_id: Uuid::now_v7(),
        account_id,
        kind: Kind::Deposit,
        amount,
        value_date: "2027-01-01".parse().unwrap(),
        accepted_on: None,
    })
}

#[test]
fn an_accounts_commands_share_its_group_and_an_opening_is_alone() {
    let open = Command::Open(OpenAccount {
        txn_id: Uuid::nil(),
        transit_id: 1,
    });
    assert_eq!(open.fifo_group(), format!("open:{}", Uuid::nil()));
    assert_eq!(deposit(7, dec!(1)).fifo_group(), "account:7");
    assert_eq!(
        deposit(7, dec!(2)).fifo_group(),
        deposit(7, dec!(3)).fifo_group()
    );
}

#[test]
fn a_command_is_queued_as_tagged_json() {
    let txn = Uuid::nil();
    let cmd = Command::Post(Posting {
        txn_id: txn,
        account_id: 7,
        kind: Kind::Withdrawal,
        amount: dec!(10.50),
        value_date: "2027-01-01".parse().unwrap(),
        accepted_on: None,
    });
    let body = serde_json::to_value(&cmd).unwrap();
    assert_eq!(
        body,
        json!({
            "command": "post", "txn_id": txn, "account_id": 7, "kind": "withdrawal",
            "amount": "10.50", "value_date": "2027-01-01", "accepted_on": null,
        })
    );
    assert_eq!(serde_json::from_value::<Command>(body).unwrap(), cmd);
}

#[test]
fn syntax_and_value_problems_are_listed() {
    assert!(deposit(7, dec!(10.00)).problems().is_empty());
    assert_eq!(deposit(7, dec!(0.001)).problems().len(), 1);
    assert_eq!(deposit(0, dec!(-1)).problems().len(), 2);
    let nil = Command::Open(OpenAccount {
        txn_id: Uuid::nil(),
        transit_id: 0,
    });
    assert_eq!(
        nil.problems(),
        ["txn_id must not be nil", "transit_id must be positive"]
    );
}
