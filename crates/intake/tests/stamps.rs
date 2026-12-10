//! The stamps in the queued body and how the handler reads them. No container.
use intake::command::Command;
use intake::handler::stamps_of;
use intake::submit::queued_body;
use jiff::Timestamp;
use ledger::commands::{self, Kind, Posting};
use ledger::open::OpenAccount;
use ledger::store::Stamps;
use rust_decimal_macros::dec;
use uuid::Uuid;

const A: i64 = 1_800_000_000_123_456;
const H: i64 = 1_800_000_000_654_321;

fn ts(us: i64) -> Timestamp {
    Timestamp::from_microsecond(us).unwrap()
}

fn posting() -> Posting {
    Posting {
        txn_id: Uuid::now_v7(),
        account_id: 7,
        kind: Kind::Deposit,
        amount: dec!(10.00),
        value_date: "2027-01-01".parse().unwrap(),
        accepted_on: Some("2027-01-01".parse().unwrap()),
    }
}

#[test]
fn the_queued_body_is_the_command_plus_accepted_at_in_microseconds() {
    for cmd in [
        Command::Post(posting()),
        Command::Open(OpenAccount {
            txn_id: Uuid::now_v7(),
            transit_id: 1,
        }),
    ] {
        let mut body = queued_body(&cmd, ts(A));
        assert_eq!(body["accepted_at"], serde_json::json!(A));
        body.as_object_mut().unwrap().remove("accepted_at");
        assert_eq!(body, serde_json::to_value(&cmd).unwrap());
    }
}

#[test]
fn a_body_with_accepted_at_still_decodes_to_the_same_command() {
    let cmd = Command::Post(posting());
    let body = queued_body(&cmd, ts(A));
    assert_eq!(serde_json::from_value::<Command>(body).unwrap(), cmd);
}

#[test]
fn the_handler_reads_accepted_at_and_adds_its_own_handled_at() {
    let body = queued_body(&Command::Post(posting()), ts(A));
    assert_eq!(
        stamps_of(&body, ts(H)),
        Stamps {
            accepted_at: Some(ts(A)),
            handled_at: Some(ts(H)),
        }
    );
}

#[test]
fn a_body_without_accepted_at_or_with_a_bad_one_gives_none() {
    let plain = serde_json::to_value(Command::Post(posting())).unwrap();
    assert_eq!(stamps_of(&plain, ts(H)), Stamps::NONE);
    for bad in [
        serde_json::json!(null),
        serde_json::json!("1800000000123456"),
        serde_json::json!(0),
        serde_json::json!(1.5),
        serde_json::json!(i64::MAX),
    ] {
        let mut body = plain.clone();
        body["accepted_at"] = bad.clone();
        assert_eq!(stamps_of(&body, ts(H)), Stamps::NONE, "{bad}");
    }
}

#[test]
fn canonical_of_a_posting_is_unchanged_by_the_stamps() {
    let p = posting();
    let before = commands::canonical(&p);
    // the stamps are not Posting fields: the canonical form has no trace of them
    assert!(before.get("accepted_at").is_none() && before.get("handled_at").is_none());
    assert_eq!(
        before,
        serde_json::json!({
            "txn_id": p.txn_id,
            "account_id": 7,
            "kind": "deposit",
            "amount": "10",
            "value_date": "2027-01-01",
            "accepted_on": null,
        })
    );
}
