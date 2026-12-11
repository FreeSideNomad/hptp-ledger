//! The answer function: one case per row of the spec's table (docs/design/sync-posting.md,
//! "Answers"). Pure: no database.
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use intake::answer::{Decided, answer, deadline_passed, invalid};
use intake::command::Command;
use jiff::civil::Date;
use ledger::LedgerError;
use ledger::commands::{Kind, Outcome, Posting};
use ledger::open::{OpenAccount, Opened};
use rust_decimal_macros::dec;
use serde_json::json;
use uuid::Uuid;

const TXN: Uuid = Uuid::from_u128(0x018f3e5a_0000_7000_8000_000000000001);

fn d(y: i16, m: i8, day: i8) -> Date {
    Date::new(y, m, day).unwrap()
}

fn deposit() -> Command {
    Command::Post(posting(dec!(10.00), None))
}

fn posting(amount: rust_decimal::Decimal, accepted_on: Option<Date>) -> Posting {
    Posting {
        txn_id: TXN,
        account_id: 7,
        kind: Kind::Deposit,
        amount,
        value_date: d(2027, 1, 1),
        accepted_on,
    }
}

fn open() -> Command {
    Command::Open(OpenAccount {
        txn_id: TXN,
        transit_id: 1,
    })
}

fn accepted() -> Outcome {
    Outcome::Accepted {
        booking_date: d(2027, 1, 1),
        value_date: d(2027, 1, 1),
        version: 3,
    }
}

/// A database error that is transient: the connection is refused.
async fn transient() -> tokio_postgres::Error {
    let e = tokio_postgres::connect("host=127.0.0.1 port=1 user=x", tokio_postgres::NoTls)
        .await
        .err()
        .expect("nothing listens on port 1");
    assert!(reliable_command::is_transient(&e), "{e}");
    e
}

/// A database error that is not: the connection string is wrong.
async fn permanent() -> tokio_postgres::Error {
    let e = tokio_postgres::connect("host=localhost port=nope", tokio_postgres::NoTls)
        .await
        .err()
        .expect("a bad connection string");
    assert!(!reliable_command::is_transient(&e), "{e}");
    e
}

#[test]
fn an_opening_is_201_with_its_location() {
    let a = answer(
        &open(),
        Ok(Decided::Opened(Opened {
            account_id: 42,
            opened_on: d(2027, 1, 1),
        })),
    );
    assert_eq!(a.status, StatusCode::CREATED);
    assert_eq!(a.label, "opened");
    assert_eq!(a.retry_after, None);
    assert_eq!(
        a.body,
        json!({ "txn_id": TXN, "status": "opened", "account_id": 42, "opened_on": "2027-01-01" })
    );
    let r = a.into_response();
    assert_eq!(r.status(), StatusCode::CREATED);
    assert_eq!(r.headers()[header::LOCATION], "/accounts/42");
}

#[test]
fn an_accepted_posting_is_200() {
    let a = answer(&deposit(), Ok(Decided::Posting(accepted())));
    assert_eq!((a.status, a.label), (StatusCode::OK, "accepted"));
    assert_eq!(
        a.body,
        json!({
            "txn_id": TXN, "status": "accepted",
            "booking_date": "2027-01-01", "value_date": "2027-01-01", "version": 3
        })
    );
    assert!(a.into_response().headers().get(header::LOCATION).is_none());
}

#[test]
fn a_rejected_posting_is_422_with_its_reason_and_rule() {
    let rejected = Outcome::Rejected {
        reason: "insufficient_funds".into(),
        rule: "non_negative_balance".into(),
        version: 4,
    };
    let a = answer(&deposit(), Ok(Decided::Posting(rejected)));
    assert_eq!(
        (a.status, a.label),
        (StatusCode::UNPROCESSABLE_ENTITY, "rejected")
    );
    assert_eq!(
        a.body,
        json!({
            "txn_id": TXN, "status": "rejected",
            "reason": "insufficient_funds", "rule": "non_negative_balance", "version": 4
        })
    );
}

#[test]
fn a_posting_cancelled_before_the_upgrade_replays_as_a_rejection() {
    // the outcome `commands::cancel` stored, as `command_outcome` holds it
    let stored = json!({
        "status": "rejected", "reason": "cancelled_by_operator", "rule": "operator", "version": 9
    });
    let outcome: Outcome = serde_json::from_value(stored).unwrap();
    let a = answer(&deposit(), Ok(Decided::Posting(outcome)));
    assert_eq!(a.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(a.body["reason"], "cancelled_by_operator");
    assert_eq!(a.body["rule"], "operator");
}

#[test]
fn a_txn_id_used_for_another_command_is_409() {
    let a = answer(&deposit(), Err(LedgerError::Conflict("x".into())));
    assert_eq!(
        (a.status, a.label),
        (StatusCode::CONFLICT, "txn_id_conflict")
    );
    assert_eq!(a.retry_after, None);
    assert_eq!(a.body["txn_id"], json!(TXN));
    assert_eq!(a.body["status"], "txn_id_conflict");
    assert!(
        a.body["problems"][0]
            .as_str()
            .unwrap()
            .contains(&TXN.to_string())
    );
}

#[test]
fn an_account_under_repair_is_503_retry_after_60() {
    let a = answer(
        &deposit(),
        Ok(Decided::Posting(Outcome::UnderRepair {
            day: d(2027, 1, 1),
        })),
    );
    assert_eq!(
        (a.status, a.label, a.retry_after),
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "account_under_repair",
            Some(60)
        )
    );
    assert_eq!(
        a.body,
        json!({ "txn_id": TXN, "status": "account_under_repair", "day": "2027-01-01" })
    );
    assert_eq!(a.into_response().headers()[header::RETRY_AFTER], "60");
}

#[test]
fn a_missing_account_or_transit_is_404() {
    let a = answer(&deposit(), Err(LedgerError::NotFound("account 7".into())));
    assert_eq!((a.status, a.label), (StatusCode::NOT_FOUND, "not_found"));
    assert_eq!(a.body["status"], "not_found");
    assert_eq!(a.body["txn_id"], json!(TXN));
    assert!(a.body["problems"].as_array().is_some_and(|p| !p.is_empty()));
}

#[tokio::test]
async fn a_transient_database_error_or_a_clock_error_is_503_retry_after_1() {
    for e in [
        LedgerError::Db(transient().await),
        LedgerError::Clock("unset".into()),
    ] {
        let a = answer(&deposit(), Err(e));
        assert_eq!(
            (a.status, a.label, a.retry_after),
            (StatusCode::SERVICE_UNAVAILABLE, "unknown", Some(1))
        );
        assert_eq!(a.body["status"], "unknown");
        assert_eq!(a.body["txn_id"], json!(TXN));
        assert!(a.body["problems"].as_array().is_some_and(|p| !p.is_empty()));
        assert_eq!(a.into_response().headers()[header::RETRY_AFTER], "1");
    }
}

#[tokio::test]
async fn any_other_error_is_500_unknown() {
    for e in [
        LedgerError::TimeZone("Mars/Base".into()),
        LedgerError::Engine("boom".into()),
        LedgerError::Db(permanent().await),
    ] {
        let a = answer(&deposit(), Err(e));
        assert_eq!(
            (a.status, a.label, a.retry_after),
            (StatusCode::INTERNAL_SERVER_ERROR, "unknown", None)
        );
        assert_eq!(a.body["status"], "unknown");
        assert!(a.body["problems"].as_array().is_some_and(|p| !p.is_empty()));
    }
}

#[test]
fn a_deadline_that_passed_is_503_unknown() {
    let a = deadline_passed(&deposit());
    assert_eq!(
        (a.status, a.label, a.retry_after),
        (StatusCode::SERVICE_UNAVAILABLE, "unknown", Some(1))
    );
    assert_eq!(a.body["txn_id"], json!(TXN));
    assert_eq!(a.body["status"], "unknown");
}

#[test]
fn a_command_that_is_not_valid_is_400_and_records_nothing() {
    let a = invalid(Some(TXN), vec!["amount is wrong".into()]);
    assert_eq!((a.status, a.label), (StatusCode::BAD_REQUEST, "invalid"));
    assert_eq!(a.retry_after, None);
    assert_eq!(
        a.body,
        json!({ "txn_id": TXN, "problems": ["amount is wrong"] })
    );
    let a = invalid(None, vec!["not json".into()]);
    assert_eq!(a.body, json!({ "problems": ["not json"] }));
}

/// A resend gets a byte-identical body: the same from the outcome the ledger just decided and
/// from the one `command_outcome` stored (what `serde_json` gives back).
#[test]
fn a_replayed_answer_is_byte_identical() {
    let rejected = Outcome::Rejected {
        reason: "insufficient_funds".into(),
        rule: "non_negative_balance".into(),
        version: 4,
    };
    for outcome in [accepted(), rejected] {
        let stored: Outcome =
            serde_json::from_str(&serde_json::to_string(&outcome).unwrap()).unwrap();
        let (a, b) = (
            answer(&deposit(), Ok(Decided::Posting(outcome))),
            answer(&deposit(), Ok(Decided::Posting(stored))),
        );
        assert_eq!(a, b);
        assert_eq!(a.body.to_string(), b.body.to_string());
    }
    let opened = Opened {
        account_id: 42,
        opened_on: d(2027, 1, 1),
    };
    let stored: Opened = serde_json::from_str(&serde_json::to_string(&opened).unwrap()).unwrap();
    let (a, b) = (
        answer(&open(), Ok(Decided::Opened(opened))),
        answer(&open(), Ok(Decided::Opened(stored))),
    );
    assert_eq!(a.body.to_string(), b.body.to_string());
}
