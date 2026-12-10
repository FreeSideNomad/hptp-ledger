mod support;

use jiff::civil::Date;
use ledger::LedgerError;
use ledger::commands::{self, Kind, Outcome, Posting};
use ledger::dayend::StoredPending;
use ledger::open::{self, OpenAccount};
use ledger::prepared::Prepared;
use ledger::store::Stamps;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use support::{Db, SIM, at, broken_v2, d, event_types, events, partly_fixed_v2, v2};
use tokio_postgres::Client;
use transaction_rules::{
    AccountState, AccountTypeRuntime, ExternalTransaction, OpenParams, Pending,
};
use uuid::Uuid;

/// The suite runs with the statement cache on or off (`PREPARED_STATEMENTS`, read by
/// `support::prepared_on`): every helper goes through `db.prepared`, so the results are the
/// same in both modes.
async fn open_at(db: &mut Db, rt: &AccountTypeRuntime, local: &str) -> i64 {
    at(&db.client, local).await;
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    open::open_account_with(&mut db.client, &db.prepared, rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id
}

fn posting(account_id: i64, kind: Kind, amount: Decimal, value_date: Date) -> Posting {
    Posting {
        txn_id: Uuid::now_v7(),
        account_id,
        kind,
        amount,
        value_date,
        accepted_on: None,
    }
}

async fn post(db: &mut Db, rt: &AccountTypeRuntime, cmd: &Posting) -> Outcome {
    commands::post_with(&mut db.client, &db.prepared, rt, SIM, cmd, Stamps::NONE)
        .await
        .unwrap()
}

async fn state(c: &Client, id: i64) -> (AccountState, Option<Pending>, Option<String>, String) {
    let r = c
        .query_one(
            "SELECT engine_state, pending, day_end_failed::text, open_day::text FROM account WHERE id = $1",
            &[&id],
        )
        .await
        .unwrap();
    let pending: Option<serde_json::Value> = r.get(1);
    (
        serde_json::from_value(r.get(0)).unwrap(),
        pending.map(|p| serde_json::from_value::<StoredPending>(p).unwrap().pending),
        r.get(2),
        r.get(3),
    )
}

fn ext(kind: &str, amount: Decimal, value_date: Date) -> ExternalTransaction {
    ExternalTransaction {
        transaction_type: kind.into(),
        amount,
        value_date,
    }
}

#[tokio::test]
async fn a_deposit_is_booked_with_its_event_and_the_pending_day_end_follows_it() {
    let mut db = support::start().await;
    let rt = v2();
    let id = open_at(&mut db, &rt, "2027-01-01T09:00").await;
    at(&db.client, "2027-01-01T10:00").await;
    let cmd = posting(id, Kind::Deposit, dec!(1000.00), d(2027, 1, 1));
    let outcome = post(&mut db, &rt, &cmd).await;
    assert_eq!(
        outcome,
        Outcome::Accepted {
            booking_date: d(2027, 1, 1),
            value_date: d(2027, 1, 1),
            version: 2
        }
    );
    let ev = events(&db.client, id).await;
    assert_eq!(
        event_types(&db.client, id).await,
        ["account_opened", "deposited"]
    );
    assert_eq!(ev[1]["txn_id"], serde_json::json!(cmd.txn_id));
    assert_eq!(
        (ev[1]["amount"].as_str(), ev[1]["booking_date"].as_str()),
        (Some("1000.00"), Some("2027-01-01"))
    );
    let mut reference = rt
        .open_live(OpenParams {
            start_date: Some(d(2027, 1, 1)),
            ..Default::default()
        })
        .unwrap();
    rt.post(
        &mut reference,
        &ext("deposit", dec!(1000.00), d(2027, 1, 1)),
    )
    .unwrap();
    rt.take_postings(&mut reference);
    let (saved, pending, failed, open_day) = state(&db.client, id).await;
    assert_eq!(saved.positions, reference.positions);
    assert_eq!(pending, Some(rt.pending(&reference).unwrap()));
    assert_eq!((failed, open_day.as_str()), (None, "2027-01-01"));
    let entries: i64 = db
        .client
        .query_one(
            "SELECT count(*) FROM ledger_entry WHERE txn_id = $1",
            &[&cmd.txn_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(entries, 1);
}

#[tokio::test]
async fn the_first_command_after_midnight_closes_the_day_first() {
    let mut db = support::start().await;
    let rt = v2();
    let id = open_at(&mut db, &rt, "2027-01-01T09:00").await;
    post(
        &mut db,
        &rt,
        &posting(id, Kind::Deposit, dec!(1000.00), d(2027, 1, 1)),
    )
    .await;
    let (_, pending, _, _) = state(&db.client, id).await;
    let pending = pending.unwrap();
    at(&db.client, "2027-01-02T00:05").await;
    let outcome = post(
        &mut db,
        &rt,
        &posting(id, Kind::Withdrawal, dec!(100.00), d(2027, 1, 2)),
    )
    .await;
    assert!(
        matches!(outcome, Outcome::Accepted { booking_date, version: 5, .. } if booking_date == d(2027, 1, 2))
    );
    assert_eq!(
        event_types(&db.client, id).await,
        [
            "account_opened",
            "deposited",
            "interest_accrued",
            "day_closed",
            "withdrawn"
        ]
    );
    let ev = events(&db.client, id).await;
    assert_eq!(
        (ev[2]["booking_date"].as_str(), ev[2]["value_date"].as_str()),
        (Some("2027-01-01"), Some("2027-01-01"))
    );
    assert_eq!(ev[2]["amount"], pending.postings[0].amount.to_string());
    let closed = &ev[3];
    assert_eq!(
        (closed["day"].as_str(), closed["booking_date"].as_str()),
        (Some("2027-01-01"), Some("2027-01-01"))
    );
    assert_eq!(closed["late"], false);
    assert_eq!(
        closed["positions"]["balance"],
        pending.snapshot[0].to_string()
    );
    assert_eq!(
        closed["positions"]["accrued"],
        pending.snapshot[1].to_string()
    );
    assert_eq!(ev[4]["booking_date"], "2027-01-02");
    let (_, _, _, open_day) = state(&db.client, id).await;
    assert_eq!(open_day, "2027-01-02");
}

#[tokio::test]
async fn a_back_dated_deposit_sees_stored_and_just_rolled_postings() {
    let mut db = support::start().await;
    let rt = v2();
    let id = open_at(&mut db, &rt, "2027-01-01T09:00").await;
    post(
        &mut db,
        &rt,
        &posting(id, Kind::Deposit, dec!(9000.00), d(2027, 1, 1)),
    )
    .await;
    at(&db.client, "2027-01-03T09:00").await; // rolls 1 and 2 January into the ledger
    post(
        &mut db,
        &rt,
        &posting(id, Kind::Deposit, dec!(1.00), d(2027, 1, 3)),
    )
    .await;
    at(&db.client, "2027-01-05T09:00").await; // rolls 3 and 4 January in memory, then back-dates
    let cmd = posting(id, Kind::Deposit, dec!(2000.00), d(2027, 1, 2));
    let outcome = post(&mut db, &rt, &cmd).await;
    assert!(matches!(outcome, Outcome::Accepted { value_date, .. } if value_date == d(2027, 1, 2)));

    // the same history through the engine alone
    let mut r = rt
        .open_live(OpenParams {
            start_date: Some(d(2027, 1, 1)),
            ..Default::default()
        })
        .unwrap();
    rt.post(&mut r, &ext("deposit", dec!(9000.00), d(2027, 1, 1)))
        .unwrap();
    let mut stored = rt.take_postings(&mut r);
    rt.advance(&mut r, d(2027, 1, 3)).unwrap();
    stored.extend(rt.take_postings(&mut r));
    rt.post(&mut r, &ext("deposit", dec!(1.00), d(2027, 1, 3)))
        .unwrap();
    stored.extend(rt.take_postings(&mut r));
    rt.advance(&mut r, d(2027, 1, 5)).unwrap();
    stored.extend(rt.take_postings(&mut r));
    let history: Vec<_> = stored
        .iter()
        .filter(|t| t.value_date >= d(2027, 1, 2))
        .cloned()
        .collect();
    rt.post_back_valued(
        &mut r,
        &ext("deposit", dec!(2000.00), d(2027, 1, 2)),
        &history,
    )
    .unwrap();
    let back = rt.take_postings(&mut r);
    let adjusted: Vec<_> = back
        .iter()
        .filter(|t| t.adjustment)
        .map(|t| t.value_date)
        .collect();
    assert_eq!(adjusted, [d(2027, 1, 2), d(2027, 1, 3), d(2027, 1, 4)]);

    let (saved, pending, _, _) = state(&db.client, id).await;
    assert_eq!(saved.positions, r.positions);
    assert_eq!(pending, Some(rt.pending(&r).unwrap()));
    // the command's events are exactly the engine's postings, booked on 5 January
    let ev = events(&db.client, id).await;
    let booked: Vec<_> = ev
        .iter()
        .filter(|e| e["txn_id"] == serde_json::json!(cmd.txn_id))
        .map(|e| {
            assert_eq!(e["booking_date"], "2027-01-05");
            (
                e["value_date"].as_str().unwrap().to_string(),
                e["posting_type"].as_str().unwrap().to_string(),
                e["amount"].as_str().unwrap().to_string(),
                e["adjustment"].as_bool().unwrap(),
            )
        })
        .collect();
    let expected: Vec<_> = back
        .iter()
        .map(|t| {
            (
                t.value_date.to_string(),
                rt.product()
                    .transaction_type_name(t.transaction_type)
                    .unwrap()
                    .to_string(),
                t.amount.to_string(),
                t.adjustment,
            )
        })
        .collect();
    assert_eq!(booked, expected);
}

#[tokio::test]
async fn rule_breaking_commands_are_rejected_as_events() {
    let mut db = support::start().await;
    let rt = v2();
    let id = open_at(&mut db, &rt, "2027-01-02T09:00").await;
    post(
        &mut db,
        &rt,
        &posting(id, Kind::Deposit, dec!(50.00), d(2027, 1, 2)),
    )
    .await;
    at(&db.client, "2027-01-08T09:00").await;
    let before = state(&db.client, id).await.0.positions;
    let cases = [
        (
            posting(id, Kind::Withdrawal, dec!(60.00), d(2027, 1, 8)),
            "insufficient_funds",
        ),
        (
            posting(id, Kind::Deposit, dec!(0), d(2027, 1, 8)),
            "invalid_amount",
        ),
        (
            posting(id, Kind::Deposit, dec!(1.001), d(2027, 1, 8)),
            "invalid_amount",
        ),
        (
            posting(id, Kind::Withdrawal, dec!(1), d(2027, 1, 2)),
            "invalid_value_date",
        ),
        (
            posting(id, Kind::Deposit, dec!(1), d(2027, 1, 9)),
            "invalid_value_date",
        ),
        (
            posting(id, Kind::Deposit, dec!(1), d(2027, 1, 2)),
            "invalid_value_date",
        ),
        (
            Posting {
                accepted_on: Some(d(2027, 1, 3)),
                ..posting(id, Kind::Deposit, dec!(1), d(2027, 1, 1))
            },
            "invalid_value_date",
        ),
    ];
    for (cmd, reason) in &cases {
        match post(&mut db, &rt, cmd).await {
            Outcome::Rejected {
                reason: r, rule, ..
            } => {
                assert_eq!(&r, reason, "{cmd:?}");
                assert!(!rule.is_empty());
            }
            other => panic!("{cmd:?}: {other:?}"),
        }
    }
    let after = state(&db.client, id).await.0.positions;
    let rolled: Vec<_> = events(&db.client, id).await;
    let rejected: Vec<_> = rolled
        .iter()
        .filter(|e| e["event_type"] == "transaction_rejected")
        .collect();
    assert_eq!(rejected.len(), cases.len());
    assert_eq!(rejected[0]["reason"], "insufficient_funds");
    assert_eq!(
        (
            rejected[0]["posting_type"].as_str(),
            rejected[0]["amount"].as_str()
        ),
        (Some("withdrawal"), Some("60.00"))
    );
    // the rolls up to 8 January changed the positions; the rejections did not
    let (_, pending, _, _) = state(&db.client, id).await;
    assert_eq!(pending.unwrap().base_positions, after);
    assert_ne!(before, after);
}

#[tokio::test]
async fn a_deposit_accepted_earlier_keeps_its_window_up_to_ten_days() {
    let mut db = support::start().await;
    let rt = v2();
    let id = open_at(&mut db, &rt, "2027-01-01T09:00").await;
    at(&db.client, "2027-01-08T09:00").await;
    let ok = Posting {
        accepted_on: Some(d(2027, 1, 5)),
        ..posting(id, Kind::Deposit, dec!(10.00), d(2027, 1, 1))
    };
    assert!(matches!(
        post(&mut db, &rt, &ok).await,
        Outcome::Accepted { .. }
    ));
    at(&db.client, "2027-01-12T09:00").await;
    let late = Posting {
        accepted_on: Some(d(2027, 1, 5)),
        ..posting(id, Kind::Deposit, dec!(10.00), d(2027, 1, 1))
    };
    assert!(
        matches!(post(&mut db, &rt, &late).await, Outcome::Rejected { reason, .. } if reason == "invalid_value_date")
    );
}

#[tokio::test]
async fn a_command_sent_again_returns_its_first_outcome() {
    let mut db = support::start().await;
    let rt = v2();
    let id = open_at(&mut db, &rt, "2027-01-01T09:00").await;
    let cmd = posting(id, Kind::Deposit, dec!(10.00), d(2027, 1, 1));
    let first = post(&mut db, &rt, &cmd).await;
    at(&db.client, "2027-01-02T09:00").await;
    assert_eq!(post(&mut db, &rt, &cmd).await, first);
    assert_eq!(events(&db.client, id).await.len(), 2);
    let other = Posting {
        amount: dec!(11.00),
        ..cmd
    };
    assert!(matches!(
        commands::post_with(&mut db.client, &db.prepared, &rt, SIM, &other, Stamps::NONE).await,
        Err(LedgerError::Conflict(_))
    ));
    let missing = posting(id + 1, Kind::Deposit, dec!(1), d(2027, 1, 1));
    assert!(matches!(
        commands::post_with(
            &mut db.client,
            &db.prepared,
            &rt,
            SIM,
            &missing,
            Stamps::NONE
        )
        .await,
        Err(LedgerError::NotFound(_))
    ));
}

#[tokio::test]
async fn a_transaction_after_which_the_day_end_fails_is_accepted_and_flags_the_account() {
    let mut db = support::start().await;
    let rt = broken_v2();
    let id = open_at(&mut db, &rt, "2027-01-01T09:00").await;
    let outcome = post(
        &mut db,
        &rt,
        &posting(id, Kind::Deposit, dec!(950000.00), d(2027, 1, 1)),
    )
    .await;
    assert!(matches!(outcome, Outcome::Accepted { .. }));
    let (_, pending, failed, _) = state(&db.client, id).await;
    assert_eq!((pending, failed.as_deref()), (None, Some("2027-01-01")));
    post(
        &mut db,
        &rt,
        &posting(id, Kind::Withdrawal, dec!(100000.00), d(2027, 1, 1)),
    )
    .await;
    let (_, pending, failed, _) = state(&db.client, id).await;
    assert!(pending.is_some());
    assert_eq!(failed, None);
}

#[tokio::test]
async fn a_flagged_account_refuses_commands_after_midnight_until_fixed() {
    let mut db = support::start().await;
    let broken = broken_v2();
    let id = open_at(&mut db, &broken, "2027-01-01T09:00").await;
    post(
        &mut db,
        &broken,
        &posting(id, Kind::Deposit, dec!(950000.00), d(2027, 1, 1)),
    )
    .await;
    at(&db.client, "2027-01-02T09:00").await;
    let cmd = posting(id, Kind::Deposit, dec!(10.00), d(2027, 1, 2));
    assert_eq!(
        post(&mut db, &broken, &cmd).await,
        Outcome::UnderRepair { day: d(2027, 1, 1) }
    );
    assert_eq!(events(&db.client, id).await.len(), 2);
    let recorded: i64 = db
        .client
        .query_one("SELECT count(*) FROM command_outcome", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(recorded, 2); // the opening and the first deposit
    let (_, _, failed, open_day) = state(&db.client, id).await;
    assert_eq!(
        (failed.as_deref(), open_day.as_str()),
        (Some("2027-01-01"), "2027-01-01")
    );

    let fixed = v2();
    assert!(matches!(
        post(&mut db, &fixed, &cmd).await,
        Outcome::Accepted { .. }
    ));
    assert_eq!(
        event_types(&db.client, id).await,
        [
            "account_opened",
            "deposited",
            "interest_accrued",
            "day_closed",
            "deposited"
        ]
    );
    let ev = events(&db.client, id).await;
    assert_eq!(
        (ev[3]["booking_date"].as_str(), ev[3]["late"].as_bool()),
        (Some("2027-01-01"), Some(false))
    );
    let (_, pending, failed, _) = state(&db.client, id).await;
    assert!(pending.is_some() && failed.is_none());
}

#[tokio::test]
async fn a_command_queued_before_midnight_keeps_its_value_date() {
    let mut db = support::start().await;
    let rt = v2();
    let id = open_at(&mut db, &rt, "2027-01-01T09:00").await;
    post(
        &mut db,
        &rt,
        &posting(id, Kind::Deposit, dec!(1000.00), d(2027, 1, 1)),
    )
    .await;
    at(&db.client, "2027-01-02T00:05").await;
    let deposit = Posting {
        accepted_on: Some(d(2027, 1, 1)),
        ..posting(id, Kind::Deposit, dec!(10.00), d(2027, 1, 1))
    };
    assert_eq!(
        post(&mut db, &rt, &deposit).await,
        Outcome::Accepted {
            booking_date: d(2027, 1, 2),
            value_date: d(2027, 1, 1),
            version: 6
        }
    );
    let withdrawal = Posting {
        accepted_on: Some(d(2027, 1, 1)),
        ..posting(id, Kind::Withdrawal, dec!(500.00), d(2027, 1, 1))
    };
    assert!(matches!(
        post(&mut db, &rt, &withdrawal).await,
        Outcome::Accepted { value_date, .. } if value_date == d(2027, 1, 1)
    ));
    let ev = events(&db.client, id).await;
    let adjusted: Vec<_> = ev
        .iter()
        .filter(|e| e["event_type"] == "interest_adjusted")
        .map(|e| {
            (
                e["value_date"].as_str().unwrap(),
                e["amount"].as_str().unwrap().starts_with('-'),
            )
        })
        .collect();
    // the deposit raises 1 January's accrual, the withdrawal lowers it
    assert_eq!(adjusted, [("2027-01-01", false), ("2027-01-01", true)]);
}

#[tokio::test]
async fn the_value_date_windows_include_their_last_day() {
    let mut db = support::start().await;
    let rt = v2();
    let id = open_at(&mut db, &rt, "2027-01-01T09:00").await;
    at(&db.client, "2027-01-11T09:00").await;
    let cases = [
        // (value date, accepted on, accepted?)
        (d(2027, 1, 1), d(2027, 1, 6), true), // 5 before accepted, 10 before processing
        (d(2027, 1, 1), d(2027, 1, 7), false), // 6 before accepted
        (d(2027, 1, 2), d(2027, 1, 7), true),
        (d(2027, 1, 7), d(2027, 1, 6), false), // after the accepted day
    ];
    for (value_date, accepted, ok) in cases {
        let cmd = Posting {
            accepted_on: Some(accepted),
            ..posting(id, Kind::Deposit, dec!(10.00), value_date)
        };
        let outcome = post(&mut db, &rt, &cmd).await;
        assert_eq!(
            matches!(outcome, Outcome::Accepted { .. }),
            ok,
            "{value_date} {accepted}: {outcome:?}"
        );
    }
    at(&db.client, "2027-01-12T09:00").await; // 11 before processing
    let cmd = Posting {
        accepted_on: Some(d(2027, 1, 6)),
        ..posting(id, Kind::Deposit, dec!(10.00), d(2027, 1, 1))
    };
    assert!(matches!(
        post(&mut db, &rt, &cmd).await,
        Outcome::Rejected { .. }
    ));
    let trailing_zero = posting(id, Kind::Deposit, dec!(10.000), d(2027, 1, 12));
    assert!(matches!(
        post(&mut db, &rt, &trailing_zero).await,
        Outcome::Accepted { .. }
    ));
}

#[tokio::test]
async fn a_retry_with_another_scale_or_at_the_same_time_gets_the_first_outcome() {
    let mut db = support::start().await;
    let rt = v2();
    let id = open_at(&mut db, &rt, "2027-01-01T09:00").await;
    let first = posting(id, Kind::Deposit, dec!(10.0), d(2027, 1, 1));
    let outcome = post(&mut db, &rt, &first).await;
    let retry = Posting {
        amount: dec!(10.00),
        ..first
    };
    assert_eq!(post(&mut db, &rt, &retry).await, outcome);

    let cmd = posting(id, Kind::Deposit, dec!(20.00), d(2027, 1, 1));
    let mut other = ledger::db::connect(&db.url).await.unwrap();
    let other_prepared = Prepared::new(support::prepared_on());
    let (a, b) = tokio::join!(
        commands::post_with(&mut db.client, &db.prepared, &rt, SIM, &cmd, Stamps::NONE),
        commands::post_with(&mut other, &other_prepared, &rt, SIM, &cmd, Stamps::NONE)
    );
    assert_eq!(a.unwrap(), b.unwrap());
    assert_eq!(
        event_types(&db.client, id).await,
        ["account_opened", "deposited", "deposited"]
    );
}

#[tokio::test]
async fn a_command_after_a_fix_books_late_only_once_the_failure_was_announced() {
    let mut db = support::start().await;
    let broken = broken_v2();
    let quiet = open_at(&mut db, &broken, "2027-01-01T09:00").await;
    let announced = open_at(&mut db, &broken, "2027-01-01T09:00").await;
    for id in [quiet, announced] {
        let cmd = posting(id, Kind::Deposit, dec!(950000.00), d(2027, 1, 1));
        post(&mut db, &broken, &cmd).await;
    }
    // what the sweep does after midnight (Task 9): publish day_end_failed and mark it
    db.client
        .execute(
            "UPDATE account SET failure_announced = true WHERE id = $1",
            &[&announced],
        )
        .await
        .unwrap();
    let fixed = v2();
    at(&db.client, "2027-01-02T10:00").await;
    for id in [quiet, announced] {
        let cmd = posting(id, Kind::Deposit, dec!(10.00), d(2027, 1, 2));
        assert!(matches!(
            post(&mut db, &fixed, &cmd).await,
            Outcome::Accepted { .. }
        ));
    }
    for (id, booked, is_late) in [
        (quiet, "2027-01-01", false),
        (announced, "2027-01-02", true),
    ] {
        let ev = events(&db.client, id).await;
        let closed = ev.iter().find(|e| e["event_type"] == "day_closed").unwrap();
        assert_eq!(
            (closed["booking_date"].as_str(), closed["late"].as_bool()),
            (Some(booked), Some(is_late))
        );
        let accrual = ev
            .iter()
            .find(|e| e["event_type"] == "interest_accrued")
            .unwrap();
        assert_eq!(accrual["booking_date"], booked);
        let r = db
            .client
            .query_one(
                "SELECT day_end_failed IS NULL, failure_announced FROM account WHERE id = $1",
                &[&id],
            )
            .await
            .unwrap();
        assert_eq!((r.get::<_, bool>(0), r.get::<_, bool>(1)), (true, false));
    }
}

#[tokio::test]
async fn a_partial_fix_by_command_announces_the_next_failed_day() {
    let mut db = support::start().await;
    let broken = broken_v2();
    let id = open_at(&mut db, &broken, "2027-01-01T09:00").await;
    let big = posting(id, Kind::Deposit, dec!(950000.00), d(2027, 1, 1));
    post(&mut db, &broken, &big).await;
    // what the sweep does after midnight (Task 9): publish day_end_failed and mark it
    db.client
        .execute(
            "UPDATE account SET failure_announced = true WHERE id = $1",
            &[&id],
        )
        .await
        .unwrap();

    // the partial fix closes 1 January (late) and fails on 2 January
    at(&db.client, "2027-01-04T09:00").await;
    let cmd = posting(id, Kind::Deposit, dec!(1.00), d(2027, 1, 4));
    assert_eq!(
        post(&mut db, &partly_fixed_v2(), &cmd).await,
        Outcome::UnderRepair { day: d(2027, 1, 2) }
    );
    let ev = events(&db.client, id).await;
    let last = ev.last().unwrap();
    assert_eq!(
        (
            last["event_type"].as_str(),
            last["day"].as_str(),
            last["since"].as_str(),
            last["booking_date"].as_str()
        ),
        (
            Some("day_end_failed"),
            Some("2027-01-03"),
            Some("2027-01-02"),
            Some("2027-01-04")
        )
    );
    let r = db
        .client
        .query_one(
            "SELECT day_end_failed::text, failure_announced FROM account WHERE id = $1",
            &[&id],
        )
        .await
        .unwrap();
    assert_eq!(
        (r.get::<_, Option<String>>(0), r.get::<_, bool>(1)),
        (Some("2027-01-02".into()), true)
    );

    // the full fix books 2 and 3 January on the repair day too
    assert!(matches!(
        post(&mut db, &v2(), &cmd).await,
        Outcome::Accepted { .. }
    ));
    let closed: Vec<_> = events(&db.client, id)
        .await
        .into_iter()
        .filter(|e| e["event_type"] == "day_closed")
        .map(|e| {
            (
                e["day"].as_str().unwrap().to_string(),
                e["booking_date"].as_str().unwrap().to_string(),
                e["late"].as_bool().unwrap(),
            )
        })
        .collect();
    let late = |day: &str| (day.to_string(), "2027-01-04".to_string(), true);
    assert_eq!(
        closed,
        [late("2027-01-01"), late("2027-01-02"), late("2027-01-03")]
    );
}

#[tokio::test]
async fn an_amount_too_large_to_store_is_rejected() {
    let mut db = support::start().await;
    let rt = v2();
    let id = open_at(&mut db, &rt, "2027-01-01T09:00").await;
    let huge: Decimal = "10000000000000000000000000000".parse().unwrap(); // 10^28
    let out = post(
        &mut db,
        &rt,
        &posting(id, Kind::Deposit, huge, d(2027, 1, 1)),
    )
    .await;
    assert!(
        matches!(&out, Outcome::Rejected { reason, .. } if reason == "invalid_amount"),
        "{out:?}"
    );
}

#[tokio::test]
async fn a_value_date_after_the_business_date_is_rejected() {
    let mut db = support::start().await;
    let rt = v2();
    let id = open_at(&mut db, &rt, "2027-01-01T09:00").await;
    let cmd = Posting {
        accepted_on: Some(d(2027, 1, 2)),
        ..posting(id, Kind::Deposit, dec!(10.00), d(2027, 1, 2))
    };
    let out = post(&mut db, &rt, &cmd).await;
    assert!(
        matches!(&out, Outcome::Rejected { reason, .. } if reason == "invalid_value_date"),
        "{out:?}"
    );
}

#[tokio::test]
async fn commands_on_one_account_from_eight_connections_all_apply_in_turn() {
    let mut db = support::start().await;
    let rt = std::sync::Arc::new(v2());
    let id = open_at(&mut db, &rt, "2027-01-01T09:00").await;
    at(&db.client, "2027-01-03T09:00").await; // the first of them also rolls two days
    let mut runs = Vec::new();
    for _ in 0..8 {
        let mut c = ledger::db::connect(&db.url).await.unwrap();
        let rt = rt.clone();
        let cmd = posting(id, Kind::Deposit, dec!(10.00), d(2027, 1, 3));
        runs.push(tokio::spawn(async move {
            let p = Prepared::new(support::prepared_on());
            commands::post_with(&mut c, &p, &rt, SIM, &cmd, Stamps::NONE).await
        }));
    }
    for run in runs {
        assert!(matches!(
            run.await.unwrap().unwrap(),
            Outcome::Accepted { .. }
        ));
    }
    let ev = events(&db.client, id).await;
    let versions: Vec<i64> = ev.iter().map(|e| e["version"].as_i64().unwrap()).collect();
    assert_eq!(versions, (1..=ev.len() as i64).collect::<Vec<_>>());
    assert_eq!(
        ev.iter().filter(|e| e["event_type"] == "deposited").count(),
        8
    );
    let (state, _, _, _) = state(&db.client, id).await;
    let acc = rt.load_state(state).unwrap();
    let balance = rt.position(&acc, "balance").unwrap();
    assert_eq!(balance, dec!(80.00));
}

#[test]
fn the_amount_rule_is_shared_with_the_intake() {
    let huge: Decimal = "10000000000000000000000000000".parse().unwrap(); // 10^28
    for (amount, valid) in [
        (dec!(0.01), true),
        (dec!(10.000), true),
        (huge - dec!(1), true),
        (dec!(0), false),
        (dec!(-1), false),
        (dec!(0.001), false),
        (huge, false),
    ] {
        assert_eq!(commands::amount_is_valid(amount), valid, "{amount}");
    }
}

/// Commands run on a multi-threaded server: the future must be `Send`.
#[allow(dead_code)]
fn post_is_send(c: &mut Client, rt: &AccountTypeRuntime, cmd: &Posting) {
    fn send<T: Send>(_: T) {}
    send(commands::post(c, rt, SIM, cmd, Stamps::NONE));
    send(commands::post_with(
        c,
        &Prepared::new(true),
        rt,
        SIM,
        cmd,
        Stamps::NONE,
    ));
    send(open::open_account(
        c,
        rt,
        SIM,
        &OpenAccount {
            txn_id: Uuid::nil(),
            transit_id: 1,
        },
        Stamps::NONE,
    ));
}
