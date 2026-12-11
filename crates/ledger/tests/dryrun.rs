//! The dry-runs (account UI spec, T1–T4): a preview equals its commit and a forecast equals the
//! sweep, and neither writes anything.
mod support;

use jiff::civil::Date;
use ledger::catch_up;
use ledger::commands::{self, Kind, Outcome, Posting};
use ledger::forecast::{self, Forecast};
use ledger::open::{self, OpenAccount};
use ledger::preview::{self, Preview, PreviewOutcome};
use ledger::store::Stamps;
use ledger::view::{Names, ViewError};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use support::{SIM, at, d, events, v2};
use tokio_postgres::{Client, IsolationLevel};
use transaction_rules::{AccountState, AccountTypeRuntime};
use uuid::Uuid;

async fn open_at(c: &mut Client, rt: &AccountTypeRuntime, local: &str) -> i64 {
    at(c, local).await;
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    open::open_account(c, rt, SIM, &cmd, Stamps::NONE)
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

async fn post(c: &mut Client, rt: &AccountTypeRuntime, cmd: &Posting) -> Outcome {
    commands::post(c, rt, SIM, cmd, Stamps::NONE).await.unwrap()
}

/// Everything a dry-run must leave alone: the account row, and the counts of the ledger's
/// other tables and of the captured outbox.
async fn persisted(c: &Client, id: i64) -> (String, i64, i64, i64) {
    let r = c
        .query_one(
            "SELECT (SELECT row_to_json(a)::text FROM account a WHERE a.id = $1),
                    (SELECT count(*) FROM ledger_entry), (SELECT count(*) FROM command_outcome),
                    (SELECT count(*) FROM test.outbox)",
            &[&id],
        )
        .await
        .unwrap();
    (r.get(0), r.get(1), r.get(2), r.get(3))
}

/// A preview in a read-only transaction, rolled back, as the query router runs it.
async fn preview_of(
    c: &mut Client,
    rt: &AccountTypeRuntime,
    cmd: &Posting,
) -> Result<Preview, ViewError> {
    let tx = c
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await
        .unwrap();
    let p = preview::preview(&tx, rt, SIM, cmd).await;
    tx.rollback().await.unwrap();
    p
}

async fn forecast_of(
    c: &mut Client,
    rt: &AccountTypeRuntime,
    id: i64,
    to: Date,
) -> Result<Forecast, ViewError> {
    let tx = c
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await
        .unwrap();
    let f = forecast::forecast(&tx, rt, id, to).await;
    tx.rollback().await.unwrap();
    f
}

/// The ledger entries after `after_sequence`: sequence, booking date, value date, type name,
/// amount, adjustment.
async fn entries_after(
    c: &Client,
    rt: &AccountTypeRuntime,
    id: i64,
    after_sequence: i64,
) -> Vec<(u64, String, String, String, Decimal, bool)> {
    c.query(
        "SELECT sequence, booking_date::text, value_date::text, txn_type, amount, adjustment
         FROM ledger_entry WHERE account_id = $1 AND sequence > $2 ORDER BY sequence",
        &[&id, &after_sequence],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| {
        (
            r.get::<_, i64>(0) as u64,
            r.get(1),
            r.get(2),
            rt.product().transaction_types[r.get::<_, i16>(3) as usize]
                .name
                .clone(),
            r.get::<_, Decimal>(4).normalize(),
            r.get(5),
        )
    })
    .collect()
}

async fn last_sequence(c: &Client, id: i64) -> i64 {
    c.query_one(
        "SELECT coalesce(max(sequence), 0) FROM ledger_entry WHERE account_id = $1",
        &[&id],
    )
    .await
    .unwrap()
    .get(0)
}

/// T1 and T2 for one command: preview it (nothing persisted), commit it, and check the
/// commit booked what the preview showed and left the state it showed.
async fn preview_then_commit(c: &mut Client, rt: &AccountTypeRuntime, cmd: &Posting) -> Preview {
    let id = cmd.account_id;
    let before = persisted(c, id).await;
    let seq = last_sequence(c, id).await;
    let p = preview_of(c, rt, cmd).await.unwrap();
    assert_eq!(
        persisted(c, id).await,
        before,
        "the preview wrote something"
    );

    let outcome = post(c, rt, cmd).await;
    match (&p.outcome, &outcome) {
        (
            PreviewOutcome::Accepted {
                booking_date,
                value_date,
            },
            Outcome::Accepted {
                booking_date: b,
                value_date: v,
                ..
            },
        ) => assert_eq!((booking_date, value_date), (b, v)),
        (
            PreviewOutcome::Rejected { reason, rule },
            Outcome::Rejected {
                reason: r, rule: u, ..
            },
        ) => assert_eq!((reason, rule), (r, u)),
        other => panic!("preview and commit differ: {other:?}"),
    }
    // the rolled days' postings, then the command's, as booked
    let business = p.business_date.unwrap().to_string();
    let mut shown = Vec::new();
    for day in &p.rolled {
        for t in &day.postings {
            shown.push((
                t.sequence,
                day.day.to_string(),
                t.value_date.to_string(),
                t.transaction_type.clone(),
                t.amount,
                t.adjustment,
            ));
        }
    }
    for t in &p.postings {
        shown.push((
            t.sequence,
            business.clone(),
            t.value_date.to_string(),
            t.transaction_type.clone(),
            t.amount,
            t.adjustment,
        ));
    }
    assert_eq!(entries_after(c, rt, id, seq).await, shown);
    // the state the commit left is the preview's "after"
    let r = c
        .query_one("SELECT engine_state FROM account WHERE id = $1", &[&id])
        .await
        .unwrap();
    let state: AccountState = serde_json::from_value(r.get(0)).unwrap();
    let names = Names::of(rt, true);
    let committed = names.state(&state, None);
    let after = p.after.clone().unwrap();
    assert_eq!(
        (&committed.open_day, &committed.positions, &committed.days),
        (&after.open_day, &after.positions, &after.days)
    );
    p
}

#[tokio::test]
async fn a_same_day_deposit_previews_what_it_commits() {
    let mut db = support::start().await;
    let rt = v2();
    let id = open_at(&mut db.client, &rt, "2027-01-01T09:00").await;
    post(
        &mut db.client,
        &rt,
        &posting(id, Kind::Deposit, dec!(1000.00), d(2027, 1, 1)),
    )
    .await;
    let p = preview_then_commit(
        &mut db.client,
        &rt,
        &posting(id, Kind::Deposit, dec!(500.00), d(2027, 1, 1)),
    )
    .await;
    assert!(p.rolled.is_empty());
    let before = p.before.unwrap();
    assert_eq!(before.positions[0].name, "balance");
    assert_eq!(before.positions[0].amount, dec!(1000));
    assert_eq!(p.after.unwrap().positions[0].amount, dec!(1500));
}

#[tokio::test]
async fn a_back_valued_deposit_previews_its_adjustments_and_changed_days() {
    let mut db = support::start().await;
    let rt = v2();
    let id = open_at(&mut db.client, &rt, "2027-01-01T09:00").await;
    post(
        &mut db.client,
        &rt,
        &posting(id, Kind::Deposit, dec!(9000.00), d(2027, 1, 1)),
    )
    .await;
    at(&db.client, "2027-01-04T09:00").await;
    // rolls 1 to 3 January
    post(
        &mut db.client,
        &rt,
        &posting(id, Kind::Deposit, dec!(1.00), d(2027, 1, 4)),
    )
    .await;
    let p = preview_then_commit(
        &mut db.client,
        &rt,
        &posting(id, Kind::Deposit, dec!(2000.00), d(2027, 1, 2)),
    )
    .await;
    assert!(p.rolled.is_empty());
    let adjusted: Vec<_> = p
        .postings
        .iter()
        .filter(|t| t.adjustment)
        .map(|t| t.value_date)
        .collect();
    assert_eq!(adjusted, [d(2027, 1, 2), d(2027, 1, 3)]);
    // the days from the value date start with more balance; the earlier ones do not change
    let (before, after) = (p.before.unwrap(), p.after.unwrap());
    let day = |s: &ledger::view::StateView, day: Date| {
        s.days.iter().find(|x| x.day == day).unwrap().positions[0].amount
    };
    assert_eq!(day(&before, d(2027, 1, 2)), day(&after, d(2027, 1, 2)));
    assert_eq!(
        day(&after, d(2027, 1, 3)) - day(&before, d(2027, 1, 3)),
        dec!(2000)
    );
}

#[tokio::test]
async fn a_command_that_rolls_two_days_first_previews_them_apart() {
    let mut db = support::start().await;
    let rt = v2();
    let id = open_at(&mut db.client, &rt, "2027-01-01T09:00").await;
    post(
        &mut db.client,
        &rt,
        &posting(id, Kind::Deposit, dec!(9000.00), d(2027, 1, 1)),
    )
    .await;
    at(&db.client, "2027-01-03T09:00").await;
    let p = preview_then_commit(
        &mut db.client,
        &rt,
        &posting(id, Kind::Deposit, dec!(100.00), d(2027, 1, 2)),
    )
    .await;
    let rolled: Vec<_> = p.rolled.iter().map(|r| r.day).collect();
    assert_eq!(rolled, [d(2027, 1, 1), d(2027, 1, 2)]);
    // "before" is after the roll: it already holds the two accruals, so before and after
    // differ by the deposit alone
    let (before, after) = (p.before.unwrap(), p.after.unwrap());
    assert_eq!(before.open_day, d(2027, 1, 3));
    assert_eq!(
        after.positions[0].amount - before.positions[0].amount,
        dec!(100)
    );
}

#[tokio::test]
async fn a_rejection_previews_its_reason_and_changes_nothing() {
    let mut db = support::start().await;
    let rt = v2();
    let id = open_at(&mut db.client, &rt, "2027-01-01T09:00").await;
    post(
        &mut db.client,
        &rt,
        &posting(id, Kind::Deposit, dec!(10.00), d(2027, 1, 1)),
    )
    .await;
    let p = preview_then_commit(
        &mut db.client,
        &rt,
        &posting(id, Kind::Withdrawal, dec!(50.00), d(2027, 1, 1)),
    )
    .await;
    assert!(
        matches!(&p.outcome, PreviewOutcome::Rejected { reason, .. } if reason == "insufficient_funds")
    );
    assert!(p.postings.is_empty());
    assert_eq!(p.before, p.after);
}

#[tokio::test]
async fn a_decided_txn_id_previews_its_outcome_and_another_command_conflicts() {
    let mut db = support::start().await;
    let rt = v2();
    let id = open_at(&mut db.client, &rt, "2027-01-01T09:00").await;
    let cmd = posting(id, Kind::Deposit, dec!(10.00), d(2027, 1, 1));
    let outcome = post(&mut db.client, &rt, &cmd).await;
    let p = preview_of(&mut db.client, &rt, &cmd).await.unwrap();
    assert_eq!(p.outcome, PreviewOutcome::AlreadyDecided { outcome });
    let other = Posting {
        amount: dec!(11.00),
        ..cmd
    };
    assert!(matches!(
        preview_of(&mut db.client, &rt, &other).await,
        Err(ViewError::Conflict(_))
    ));
    assert!(matches!(
        preview_of(
            &mut db.client,
            &rt,
            &posting(999_999, Kind::Deposit, dec!(1), d(2027, 1, 1))
        )
        .await,
        Err(ViewError::NotFound(_))
    ));
}

/// A copy of account `id` with another product version, as a deployment that ran v1 leaves.
async fn copy_as_version(c: &Client, id: i64, version: i32) -> i64 {
    c.query_one(
        "INSERT INTO account (transit_id, product, product_version, opened_on, open_day,
                              engine_state, pending, version)
         SELECT transit_id, product, $2, opened_on, open_day, engine_state, pending, version
         FROM account WHERE id = $1 RETURNING id",
        &[&id, &version],
    )
    .await
    .unwrap()
    .get(0)
}

#[tokio::test]
async fn an_account_of_another_version_is_refused_before_the_engine_loads_it() {
    let mut db = support::start().await;
    let rt = v2();
    let id = open_at(&mut db.client, &rt, "2027-01-01T09:00").await;
    let v1 = copy_as_version(&db.client, id, 1).await;
    let p = preview_of(
        &mut db.client,
        &rt,
        &posting(v1, Kind::Deposit, dec!(1), d(2027, 1, 1)),
    )
    .await;
    assert!(matches!(p, Err(ViewError::Conflict(m)) if m.contains("v1")));
    let f = forecast_of(&mut db.client, &rt, v1, d(2027, 1, 5)).await;
    assert!(matches!(f, Err(ViewError::Conflict(_))));
}

#[tokio::test]
async fn a_read_only_transaction_refuses_a_write() {
    let mut db = support::start().await;
    let tx = db
        .client
        .build_transaction()
        .read_only(true)
        .start()
        .await
        .unwrap();
    let e = tx
        .execute(
            "INSERT INTO transit (id, time_zone) VALUES (99, 'UTC')",
            &[],
        )
        .await
        .unwrap_err();
    assert_eq!(
        e.code(),
        Some(&tokio_postgres::error::SqlState::READ_ONLY_SQL_TRANSACTION),
        "{e:?}"
    );
}

/// The `day_closed` events of an account: day and positions by name.
async fn closed_days(c: &Client, id: i64) -> Vec<(String, serde_json::Value)> {
    events(c, id)
        .await
        .into_iter()
        .filter(|e| e["event_type"] == "day_closed")
        .map(|e| {
            (
                e["day"].as_str().unwrap().to_string(),
                e["positions"].clone(),
            )
        })
        .collect()
}

#[tokio::test]
async fn a_forecast_equals_the_sweep_day_by_day_and_writes_nothing() {
    let mut db = support::start().await;
    let rt = v2();
    // across a month end: accrual every day, capitalisation and tax on the last
    let id = open_at(&mut db.client, &rt, "2027-01-25T09:00").await;
    post(
        &mut db.client,
        &rt,
        &posting(id, Kind::Deposit, dec!(25000.00), d(2027, 1, 25)),
    )
    .await;
    let before = persisted(&db.client, id).await;
    let to = d(2027, 2, 4);
    let f = forecast_of(&mut db.client, &rt, id, to).await.unwrap();
    assert_eq!(
        persisted(&db.client, id).await,
        before,
        "the forecast wrote something"
    );
    assert_eq!(f.failed, None);
    assert_eq!(f.days.len(), 10);
    assert!(
        f.days
            .iter()
            .flat_map(|d| &d.postings)
            .any(|t| t.transaction_type == "capitalise")
    );

    // the sweep, one day at a time: the state is saved and loaded between days
    let seq = last_sequence(&db.client, id).await;
    let mut day = d(2027, 1, 26);
    while day <= to {
        at(&db.client, &format!("{day}T00:30")).await;
        catch_up::catch_up(&mut db.client, &rt, SIM, id)
            .await
            .unwrap();
        day = day.tomorrow().unwrap();
    }
    let booked = entries_after(&db.client, &rt, id, seq).await;
    let forecast: Vec<_> = f
        .days
        .iter()
        .flat_map(|day| {
            day.postings.iter().map(|t| {
                (
                    t.sequence,
                    day.day.to_string(),
                    t.value_date.to_string(),
                    t.transaction_type.clone(),
                    t.amount,
                    t.adjustment,
                )
            })
        })
        .collect();
    assert_eq!(booked, forecast);
    let closed = closed_days(&db.client, id).await;
    assert_eq!(closed.len(), f.days.len());
    for ((day, positions), fd) in closed.iter().zip(&f.days) {
        assert_eq!(day, &fd.day.to_string());
        for p in &fd.positions {
            let v: Decimal = positions[&p.name].as_str().unwrap().parse().unwrap();
            assert_eq!(v.normalize(), p.amount, "{day} {}", p.name);
        }
    }
}

#[tokio::test]
async fn a_forecast_refuses_a_date_out_of_range_and_a_failed_account() {
    let mut db = support::start().await;
    let rt = v2();
    let id = open_at(&mut db.client, &rt, "2027-01-01T09:00").await;
    for to in [d(2027, 1, 1), d(2026, 12, 31), d(2028, 1, 3)] {
        assert!(
            matches!(
                forecast_of(&mut db.client, &rt, id, to).await,
                Err(ViewError::Invalid(_))
            ),
            "{to}"
        );
    }
    assert!(
        forecast_of(&mut db.client, &rt, id, d(2028, 1, 2))
            .await
            .is_ok()
    );
    db.client
        .execute(
            "UPDATE account SET day_end_failed = open_day, pending = NULL WHERE id = $1",
            &[&id],
        )
        .await
        .unwrap();
    assert!(matches!(
        forecast_of(&mut db.client, &rt, id, d(2027, 1, 5)).await,
        Err(ViewError::Conflict(_))
    ));
    assert!(matches!(
        forecast_of(&mut db.client, &rt, 999_999, d(2027, 1, 5)).await,
        Err(ViewError::NotFound(_))
    ));
}
