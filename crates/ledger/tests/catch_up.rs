mod support;

use ledger::catch_up::{CatchUp, catch_up};
use ledger::commands::{self, Kind, Outcome, Posting};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use support::{SIM, at, broken_v2, d, event_types, events, v2};
use tokio_postgres::Client;
use transaction_rules::AccountTypeRuntime;
use uuid::Uuid;

/// An account opened at `local` with `amount` deposited.
async fn funded(c: &mut Client, rt: &AccountTypeRuntime, local: &str, amount: Decimal) -> i64 {
    at(c, local).await;
    let cmd = OpenAccount {
        txn_id: Uuid::now_v7(),
        transit_id: 1,
    };
    let id = open::open_account(c, rt, SIM, &cmd, Stamps::NONE)
        .await
        .unwrap()
        .account_id;
    let deposit = Posting {
        txn_id: Uuid::now_v7(),
        account_id: id,
        kind: Kind::Deposit,
        amount,
        value_date: local[..10].parse().unwrap(),
        accepted_on: None,
    };
    commands::post(c, rt, SIM, &deposit, Stamps::NONE)
        .await
        .unwrap();
    id
}

async fn flag(c: &Client, id: i64) -> (Option<String>, bool) {
    let r = c
        .query_one(
            "SELECT day_end_failed::text, failure_announced FROM account WHERE id = $1",
            &[&id],
        )
        .await
        .unwrap();
    (r.get(0), r.get(1))
}

#[tokio::test]
async fn an_idle_account_is_rolled_to_the_clocks_date() {
    let mut db = support::start().await;
    let rt = v2();
    let id = funded(&mut db.client, &rt, "2027-01-01T09:00", dec!(1000)).await;
    at(&db.client, "2027-01-04T00:10").await;
    let done = catch_up(&mut db.client, &rt, SIM, id).await.unwrap();
    assert_eq!(
        done,
        CatchUp {
            rolled: vec![d(2027, 1, 1), d(2027, 1, 2), d(2027, 1, 3)],
            failed: None,
            announced: false
        }
    );
    let closed: Vec<_> = events(&db.client, id)
        .await
        .into_iter()
        .filter(|e| e["event_type"] == "day_closed")
        .map(|e| {
            (
                e["day"].as_str().unwrap().to_string(),
                e["booking_date"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(closed.len(), 3);
    assert!(closed.iter().all(|(day, booked)| day == booked));
    let again = catch_up(&mut db.client, &rt, SIM, id).await.unwrap();
    assert!(again.rolled.is_empty());
    assert_eq!(events(&db.client, id).await.len(), 2 + 3 * 2);
}

async fn flag_through(c: &Client, id: i64) -> Option<String> {
    c.query_one(
        "SELECT failed_through::text FROM account WHERE id = $1",
        &[&id],
    )
    .await
    .unwrap()
    .get(0)
}

/// The account's `day_end_failed` events: (version, day, since, booking date).
async fn announcements(c: &Client, id: i64) -> Vec<(i64, String, String, String)> {
    events(c, id)
        .await
        .into_iter()
        .filter(|e| e["event_type"] == "day_end_failed")
        .map(|e| {
            (
                e["version"].as_i64().unwrap(),
                e["day"].as_str().unwrap().to_string(),
                e["since"].as_str().unwrap().to_string(),
                e["booking_date"].as_str().unwrap().to_string(),
            )
        })
        .collect()
}

fn days(a: &[(i64, String, String, String)]) -> Vec<(&str, &str, &str)> {
    a.iter()
        .map(|(_, day, since, booked)| (day.as_str(), since.as_str(), booked.as_str()))
        .collect()
}

#[tokio::test]
async fn a_failed_account_is_announced_again_after_every_midnight() {
    let mut db = support::start().await;
    let rt = broken_v2();
    let id = funded(&mut db.client, &rt, "2027-01-01T09:00", dec!(950000)).await;
    at(&db.client, "2027-01-02T00:10").await;
    let done = catch_up(&mut db.client, &rt, SIM, id).await.unwrap();
    assert_eq!(
        (done.rolled.len(), done.failed, done.announced),
        (0, Some(d(2027, 1, 1)), true)
    );
    let ev = events(&db.client, id).await;
    let failed = ev.last().unwrap();
    assert_eq!(failed["event_type"], "day_end_failed");
    assert!(
        failed["reason"]
            .as_str()
            .unwrap()
            .contains("division by zero")
    );
    assert_eq!(
        flag(&db.client, id).await,
        (Some("2027-01-01".into()), true)
    );
    assert_eq!(
        flag_through(&db.client, id).await.as_deref(),
        Some("2027-01-01")
    );

    let again = catch_up(&mut db.client, &rt, SIM, id).await.unwrap();
    assert!(!again.announced, "once a day");
    assert_eq!(events(&db.client, id).await.len(), ev.len());

    at(&db.client, "2027-01-03T00:10").await;
    let next = catch_up(&mut db.client, &rt, SIM, id).await.unwrap();
    assert!(next.announced);
    assert_eq!(
        days(&announcements(&db.client, id).await),
        [
            ("2027-01-01", "2027-01-01", "2027-01-02"),
            ("2027-01-02", "2027-01-01", "2027-01-03")
        ]
    );
    assert_eq!(
        flag_through(&db.client, id).await.as_deref(),
        Some("2027-01-02")
    );
    assert_eq!(
        flag(&db.client, id).await,
        (Some("2027-01-01".into()), true)
    );
}

#[tokio::test]
async fn a_sweep_that_comes_late_announces_up_to_yesterday() {
    let mut db = support::start().await;
    let rt = broken_v2();
    let id = funded(&mut db.client, &rt, "2027-01-01T09:00", dec!(950000)).await;
    at(&db.client, "2027-01-04T00:10").await;
    catch_up(&mut db.client, &rt, SIM, id).await.unwrap();
    assert_eq!(
        days(&announcements(&db.client, id).await),
        [("2027-01-03", "2027-01-01", "2027-01-04")]
    );
    assert_eq!(
        flag_through(&db.client, id).await.as_deref(),
        Some("2027-01-03")
    );
}

/// A repair books the account's late days on the repair day, which no announcement covers yet:
/// the account is not done for that day until it closes it.
#[tokio::test]
async fn a_repair_books_on_a_day_no_announcement_covers() {
    let mut db = support::start().await;
    let broken = broken_v2();
    let id = funded(&mut db.client, &broken, "2027-01-01T09:00", dec!(950000)).await;
    at(&db.client, "2027-01-02T00:10").await;
    catch_up(&mut db.client, &broken, SIM, id).await.unwrap();
    at(&db.client, "2027-01-03T00:10").await;
    catch_up(&mut db.client, &broken, SIM, id).await.unwrap();
    at(&db.client, "2027-01-03T10:00").await;
    catch_up(&mut db.client, &v2(), SIM, id).await.unwrap();
    let through = flag_through(&db.client, id).await.unwrap();
    assert_eq!(through, "2027-01-02");
    let late: Vec<String> = events(&db.client, id)
        .await
        .into_iter()
        .filter(|e| e["event_type"] == "day_closed")
        .map(|e| e["booking_date"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(late, ["2027-01-03", "2027-01-03"]);
    assert!(late.iter().all(|b| *b > through));
}

#[tokio::test]
async fn a_repair_after_the_announcement_books_every_rolled_day_on_the_repair_day() {
    let mut db = support::start().await;
    let broken = broken_v2();
    let id = funded(&mut db.client, &broken, "2027-01-01T09:00", dec!(950000)).await;
    at(&db.client, "2027-01-02T00:10").await;
    catch_up(&mut db.client, &broken, SIM, id).await.unwrap(); // announces 1 January
    at(&db.client, "2027-01-03T10:00").await;
    let fixed = v2();
    let done = catch_up(&mut db.client, &fixed, SIM, id).await.unwrap();
    assert_eq!(
        (done.rolled, done.failed),
        (vec![d(2027, 1, 1), d(2027, 1, 2)], None)
    );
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
    assert_eq!(
        closed,
        [
            ("2027-01-01".into(), "2027-01-03".into(), true),
            ("2027-01-02".into(), "2027-01-03".into(), true)
        ]
    );
    let accrual_booked: String = db
        .client
        .query_one(
            "SELECT booking_date::text FROM ledger_entry WHERE account_id = $1 AND value_date = '2027-01-01' AND txn_type = 2",
            &[&id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(accrual_booked, "2027-01-03");
    assert_eq!(flag(&db.client, id).await, (None, false));
    assert_eq!(
        flag_through(&db.client, id).await.as_deref(),
        Some("2027-01-01")
    );
    let ev = events(&db.client, id).await;
    let last_announced = ev
        .iter()
        .rposition(|e| e["event_type"] == "day_end_failed")
        .unwrap();
    let first_late = ev
        .iter()
        .position(|e| e["event_type"] == "day_closed")
        .unwrap();
    assert!(first_late > last_announced);
}

#[tokio::test]
async fn a_fix_before_the_announcement_books_the_day_on_its_day() {
    let mut db = support::start().await;
    let broken = broken_v2();
    let id = funded(&mut db.client, &broken, "2027-01-01T09:00", dec!(950000)).await;
    at(&db.client, "2027-01-02T00:10").await;
    catch_up(&mut db.client, &v2(), SIM, id).await.unwrap(); // the fix reaches it first
    let ev = events(&db.client, id).await;
    let closed = ev.iter().find(|e| e["event_type"] == "day_closed").unwrap();
    assert_eq!(
        (closed["booking_date"].as_str(), closed["late"].as_bool()),
        (Some("2027-01-01"), Some(false))
    );
    assert_eq!(
        event_types(&db.client, id).await,
        [
            "account_opened",
            "deposited",
            "interest_accrued",
            "day_closed"
        ]
    );
}

#[tokio::test]
async fn a_roll_after_a_same_version_product_change_uses_the_new_formulas() {
    let mut db = support::start().await;
    let doubled = support::doubled_v2();
    let id = funded(&mut db.client, &doubled, "2027-01-01T09:00", dec!(36500)).await;
    let rt = v2();
    let mut reference = rt
        .open_live(transaction_rules::OpenParams {
            start_date: Some(d(2027, 1, 1)),
            ..Default::default()
        })
        .unwrap();
    let deposit = transaction_rules::ExternalTransaction {
        transaction_type: "deposit".into(),
        amount: dec!(36500),
        value_date: d(2027, 1, 1),
    };
    rt.post(&mut reference, &deposit).unwrap();
    rt.take_postings(&mut reference);
    let expected = rt.pending(&reference).unwrap().postings[0].amount;
    at(&db.client, "2027-01-02T00:10").await;
    catch_up(&mut db.client, &rt, SIM, id).await.unwrap();
    let ev = events(&db.client, id).await;
    let accrual = ev
        .iter()
        .find(|e| e["event_type"] == "interest_accrued")
        .unwrap();
    assert_eq!(accrual["amount"], expected.to_string());
}

#[tokio::test]
async fn a_day_flagged_by_the_roll_itself_is_announced_only_after_its_midnight() {
    let mut db = support::start().await;
    let rt = broken_v2();
    let id = funded(&mut db.client, &rt, "2027-01-31T09:00", dec!(899999.99)).await;
    at(&db.client, "2027-02-01T00:10").await;
    let done = catch_up(&mut db.client, &rt, SIM, id).await.unwrap();
    assert_eq!(
        (done.rolled, done.failed, done.announced),
        (vec![d(2027, 1, 31)], Some(d(2027, 2, 1)), false)
    );
    assert_eq!(
        flag(&db.client, id).await,
        (Some("2027-02-01".into()), false)
    );
    let cmd = Posting {
        txn_id: Uuid::now_v7(),
        account_id: id,
        kind: Kind::Deposit,
        amount: dec!(1),
        value_date: d(2027, 2, 1),
        accepted_on: None,
    };
    // still 1 February: the account takes commands
    assert!(matches!(
        commands::post(&mut db.client, &rt, SIM, &cmd, Stamps::NONE)
            .await
            .unwrap(),
        Outcome::Accepted { .. }
    ));
    at(&db.client, "2027-02-02T00:10").await;
    let done = catch_up(&mut db.client, &rt, SIM, id).await.unwrap();
    assert_eq!((done.failed, done.announced), (Some(d(2027, 2, 1)), true));
}

/// The sweep runs on a multi-threaded server: the future must be `Send`.
#[allow(dead_code)]
fn catch_up_is_send(c: &mut Client, rt: &AccountTypeRuntime) {
    fn send<T: Send>(_: T) {}
    send(catch_up(c, rt, SIM, 1));
}

#[tokio::test]
async fn a_product_change_the_same_day_flags_an_account_whose_day_end_now_fails() {
    let mut db = support::start().await;
    let id = funded(&mut db.client, &v2(), "2027-01-01T09:00", dec!(950000.00)).await;
    at(&db.client, "2027-01-01T12:00").await;
    let cu = catch_up(&mut db.client, &broken_v2(), SIM, id)
        .await
        .unwrap();
    assert_eq!(cu.failed, Some(d(2027, 1, 1)));
    assert_eq!(
        flag(&db.client, id).await,
        (Some("2027-01-01".into()), false)
    );
}

#[tokio::test]
async fn a_command_on_an_announced_account_still_broken_keeps_it_announced() {
    let mut db = support::start().await;
    let broken = broken_v2();
    let id = funded(&mut db.client, &broken, "2027-01-01T09:00", dec!(950000.00)).await;
    at(&db.client, "2027-01-02T00:10").await;
    assert!(
        catch_up(&mut db.client, &broken, SIM, id)
            .await
            .unwrap()
            .announced
    );
    at(&db.client, "2027-01-02T09:00").await;
    let cmd = Posting {
        txn_id: Uuid::now_v7(),
        account_id: id,
        kind: Kind::Deposit,
        amount: dec!(10.00),
        value_date: d(2027, 1, 2),
        accepted_on: None,
    };
    assert_eq!(
        commands::post(&mut db.client, &broken, SIM, &cmd, Stamps::NONE)
            .await
            .unwrap(),
        Outcome::UnderRepair { day: d(2027, 1, 1) }
    );
    assert_eq!(
        flag(&db.client, id).await,
        (Some("2027-01-01".into()), true)
    );
    assert_eq!(
        announcements(&db.client, id).await.len(),
        1,
        "the command announces nothing"
    );
    at(&db.client, "2027-01-03T00:10").await;
    assert!(
        catch_up(&mut db.client, &broken, SIM, id)
            .await
            .unwrap()
            .announced,
        "the next midnight's sweep announces the 2nd"
    );
    assert_eq!(
        days(&announcements(&db.client, id).await),
        [
            ("2027-01-01", "2027-01-01", "2027-01-02"),
            ("2027-01-02", "2027-01-01", "2027-01-03")
        ]
    );
}

#[tokio::test]
async fn the_roll_books_the_stored_pending_figures() {
    let mut db = support::start().await;
    let id = funded(&mut db.client, &v2(), "2027-01-01T09:00", dec!(1000.00)).await;
    // mark the stored accrual so a roll that recomputed it instead would book another amount
    db.client
        .execute(
            "UPDATE account SET pending = jsonb_set(pending, '{pending,postings,0,amount}', '\"1.23\"')
             WHERE id = $1",
            &[&id],
        )
        .await
        .unwrap();
    at(&db.client, "2027-01-02T00:10").await;
    catch_up(&mut db.client, &v2(), SIM, id).await.unwrap();
    let ev = events(&db.client, id).await;
    let accrual = ev
        .iter()
        .find(|e| e["event_type"] == "interest_accrued")
        .unwrap();
    assert_eq!(accrual["amount"], "1.23");
}

/// The `(txn_type, amount)` of every ledger entry of the account, in sequence order.
async fn entries(c: &Client, id: i64) -> Vec<(i16, Decimal)> {
    c.query(
        "SELECT txn_type, amount FROM ledger_entry WHERE account_id = $1 ORDER BY sequence",
        &[&id],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| (r.get(0), r.get(1)))
    .collect()
}

#[tokio::test]
async fn a_month_end_whose_tax_rounds_to_zero_books_no_tax() {
    let mut db = support::start().await;
    let rt = v2();
    // Funded on the last day of December, 608.33 accrues 0.0249998... in the month: gross 0.02, tax 20% = 0.00.
    let id = funded(&mut db.client, &rt, "2027-12-31T09:00", dec!(608.33)).await;
    at(&db.client, "2028-01-01T00:10").await;
    catch_up(&mut db.client, &rt, SIM, id).await.unwrap();
    let types = event_types(&db.client, id).await;
    assert!(types.contains(&"interest_capitalised".to_string()));
    assert!(!types.contains(&"tax_withheld".to_string()), "{types:?}");
    let stored = entries(&db.client, id).await;
    assert!(stored.iter().all(|(_, a)| !a.is_zero()), "{stored:?}");
}

/// A back-valued deposit raises a month-end's tax from 0.00 (dropped, never stored) to 0.01: the
/// adjustment publishes a `month_end_adjusted` of 0.01 for `tax_withheld`, and every
/// `parent_sequence` it names is a posting the account published.
#[tokio::test]
async fn a_back_valued_deposit_that_raises_a_dropped_tax_publishes_its_adjustment() {
    let mut db = support::start().await;
    let rt = v2();
    // as above: December's gross is 0.02, its tax 0.00 is dropped
    let id = funded(&mut db.client, &rt, "2027-12-31T09:00", dec!(608.33)).await;
    at(&db.client, "2028-01-01T00:10").await;
    catch_up(&mut db.client, &rt, SIM, id).await.unwrap();
    assert!(
        !event_types(&db.client, id)
            .await
            .contains(&"tax_withheld".to_string())
    );

    // 100.00 back-valued to 31 December: 708.33 accrues 0.0291... in the month, gross 0.03, tax
    // 20% = 0.006, rounded 0.01
    at(&db.client, "2028-01-01T09:00").await;
    let deposit = Posting {
        txn_id: Uuid::now_v7(),
        account_id: id,
        kind: Kind::Deposit,
        amount: dec!(100.00),
        value_date: d(2027, 12, 31),
        accepted_on: None,
    };
    commands::post(&mut db.client, &rt, SIM, &deposit, Stamps::NONE)
        .await
        .unwrap();

    let all = events(&db.client, id).await;
    let adjusted: Vec<&serde_json::Value> = all
        .iter()
        .filter(|e| e["event_type"] == "month_end_adjusted")
        .collect();
    let item = |name: &str| {
        adjusted
            .iter()
            .find(|e| e["item"] == name)
            .unwrap_or_else(|| panic!("no month_end_adjusted for {name}: {adjusted:#?}"))
    };
    // amounts as decimals: their scale is not part of the contract (V2 compares decimals)
    let amount = |e: &serde_json::Value| e["amount"].as_str().unwrap().parse::<Decimal>().unwrap();
    let tax = item("tax_withheld");
    assert_eq!(amount(tax), dec!(0.01), "{tax}");
    assert_eq!(tax["posting_type"], "withholding_tax");
    assert_eq!(tax["value_date"], "2027-12-31");
    assert_eq!(tax["month"], "2027-12");
    assert_eq!(tax["adjustment"], true);
    assert_eq!(tax["booking_date"], "2028-01-01");
    assert_eq!(tax["txn_id"], deposit.txn_id.to_string());
    assert_eq!(amount(item("interest_capitalised")), dec!(0.01));

    // every parent named is a posting the account published
    let sequences: Vec<&serde_json::Value> = all
        .iter()
        .filter(|e| !e["sequence"].is_null())
        .map(|e| &e["sequence"])
        .collect();
    for e in all.iter().filter(|e| !e["parent_sequence"].is_null()) {
        assert!(
            sequences.contains(&&e["parent_sequence"]),
            "{} names parent {}, which was never published: {all:#?}",
            e["event_type"],
            e["parent_sequence"]
        );
    }
    let stored = entries(&db.client, id).await;
    assert!(stored.iter().all(|(_, a)| !a.is_zero()), "{stored:?}");
}
