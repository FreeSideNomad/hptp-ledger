//! Partitions, result shapes and error classes (batch intake spec, "Upload", "The API", "The
//! batch worker"). No database.
use intake::batch::{
    Class, FailReason, LineResult, PARTITIONS, STATUSES, class, class_of_code, fifo_group,
    partition,
};
use jiff::civil::Date;
use ledger::LedgerError;
use ledger::commands::Outcome;
use serde_json::json;

#[test]
fn the_partition_is_crc32c_of_the_account_id_as_8_little_endian_bytes_mod_64() {
    assert_eq!(crc32c::crc32c(b"123456789"), 0xe306_9283);
    for (account, want) in [(1, 45), (2, 4), (7, 14), (1000, 7), (123_456_789, 36)] {
        assert_eq!(partition(account), want, "account {account}");
    }
    assert_eq!(PARTITIONS, 64);
    for a in 1..10_000 {
        assert!((0..64).contains(&partition(a)));
    }
    assert_eq!(fifo_group(45), "batch:45");
}

fn d(y: i16, m: i8, day: i8) -> Date {
    Date::new(y, m, day).unwrap()
}

#[test]
fn results_use_the_online_contracts_words_and_fields() {
    let acc = LineResult::from_outcome(Outcome::Accepted {
        booking_date: d(2027, 1, 2),
        value_date: d(2027, 1, 1),
        version: 7,
    });
    assert_eq!(acc.status(), "accepted");
    assert_eq!(
        acc.result_json(),
        json!({"booking_date": "2027-01-02", "value_date": "2027-01-01", "version": 7})
    );
    let rej = LineResult::from_outcome(Outcome::Rejected {
        reason: "insufficient_funds".into(),
        rule: "non_negative_balance".into(),
        version: 8,
    });
    assert_eq!(rej.status(), "rejected");
    assert_eq!(
        rej.result_json(),
        json!({"reason": "insufficient_funds", "rule": "non_negative_balance", "version": 8})
    );
    let repair = LineResult::from_outcome(Outcome::UnderRepair { day: d(2027, 1, 1) });
    assert_eq!(repair, LineResult::Failed(FailReason::AccountUnderRepair));
    assert_eq!(repair.status(), "failed");
    assert_eq!(
        repair.result_json(),
        json!({"reason": "account_under_repair"})
    );
    assert_eq!(LineResult::TxnIdConflict.status(), "txn_id_conflict");
    assert_eq!(LineResult::TxnIdConflict.result_json(), json!({}));
    assert_eq!(LineResult::NotFound.status(), "not_found");
    assert_eq!(
        STATUSES,
        [
            "accepted",
            "rejected",
            "txn_id_conflict",
            "not_found",
            "failed"
        ]
    );
    let reasons: Vec<&str> = FailReason::ALL.iter().map(|r| r.as_str()).collect();
    assert_eq!(
        reasons,
        [
            "account_under_repair",
            "lock_contention",
            "engine",
            "time_zone",
            "db",
            "earlier_line_failed"
        ]
    );
}

#[test]
fn sqlstates_fall_in_the_specs_classes() {
    for code in ["55P03", "40P01", "40001"] {
        assert_eq!(class_of_code(Some(code)), Class::Lock, "{code}");
    }
    for code in ["22003", "22P02", "23505", "23514", "42P01", "XX000"] {
        assert_eq!(
            class_of_code(Some(code)),
            Class::Line(FailReason::Db),
            "{code}"
        );
    }
    for code in [
        "57014", "08006", "08P01", "53100", "53300", "57P01", "57P03", "58030",
    ] {
        assert_eq!(class_of_code(Some(code)), Class::Global, "{code}");
    }
    // no SQLSTATE on a live connection (a row count, a conversion): "any `Db` error not in
    // another class" is a line error; a lost connection is `is_closed()`, classed by `class`
    assert_eq!(class_of_code(None), Class::Line(FailReason::Db));
    assert_eq!(
        class(&LedgerError::Engine("x".into())),
        Class::Line(FailReason::Engine)
    );
    assert_eq!(
        class(&LedgerError::TimeZone("x".into())),
        Class::Line(FailReason::TimeZone)
    );
    assert_eq!(class(&LedgerError::Clock("x".into())), Class::Global);
}

#[test]
fn the_batch_words_are_the_telemetry_lists() {
    assert_eq!(telemetry::LINE_STATUSES, STATUSES);
    let reasons: Vec<&str> = FailReason::ALL.iter().map(|r| r.as_str()).collect();
    assert_eq!(telemetry::FAIL_REASONS.to_vec(), reasons);
    assert_eq!(telemetry::PASS_CAUSES, ["global", "panic"]);
    assert_eq!(telemetry::BATCH_STATES, ["queued", "finished", "expired"]);
}
