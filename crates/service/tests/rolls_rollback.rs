//! `hptp_rolls_total` counts days whose roll committed: a transaction that rolls back counts
//! nothing. Each test records into its own local recorder.
mod support;

use ::metrics::set_default_local_recorder;
use ledger::catch_up::catch_up;
use ledger::clock::Clock;
use ledger::commands::{self, Kind, Posting};
use ledger::open::{self, OpenAccount};
use ledger::store::Stamps;
use rust_decimal_macros::dec;
use service::metrics;
use support::{at, d, start, v2};
use uuid::Uuid;

const SIM: Clock = Clock::Simulated;

fn rolls(text: &str, by: &str) -> Option<f64> {
    let series = format!("hptp_rolls_total{{by=\"{by}\"}}");
    text.lines()
        .find_map(|l| l.strip_prefix(&series).and_then(|r| r.trim().parse().ok()))
}

#[tokio::test]
async fn a_rolled_back_roll_counts_nothing_and_the_committed_retry_counts_once() {
    let (recorder, handle) = metrics::recorder();
    let _guard = set_default_local_recorder(&recorder);
    let mut db = start().await;
    let rt = v2();
    at(&db.client, "2027-01-01T09:00").await;
    let id = open::open_account(
        &mut db.client,
        &rt,
        SIM,
        &OpenAccount {
            txn_id: Uuid::now_v7(),
            transit_id: 1,
        },
        Stamps::NONE,
    )
    .await
    .unwrap()
    .account_id;
    let deposit = |value_date| Posting {
        txn_id: Uuid::now_v7(),
        account_id: id,
        kind: Kind::Deposit,
        amount: dec!(10),
        value_date,
        accepted_on: None,
    };
    commands::post(
        &mut db.client,
        &rt,
        SIM,
        &deposit(d(2027, 1, 1)),
        Stamps::NONE,
    )
    .await
    .unwrap();

    // every update of the account fails, after the days were booked in the same transaction
    db.client
        .batch_execute(
            "CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS
               $$ BEGIN RAISE EXCEPTION 'refused'; END $$;
             CREATE TRIGGER refuse BEFORE UPDATE ON account
               FOR EACH ROW EXECUTE FUNCTION refuse();",
        )
        .await
        .unwrap();
    at(&db.client, "2027-01-04T00:10").await;
    assert!(
        catch_up(&mut db.client, &rt, SIM, id).await.is_err(),
        "the sweep's transaction rolls back"
    );
    assert!(
        commands::post(
            &mut db.client,
            &rt,
            SIM,
            &deposit(d(2027, 1, 4)),
            Stamps::NONE
        )
        .await
        .is_err(),
        "the command's transaction rolls back"
    );
    let t = handle.render();
    assert_eq!(rolls(&t, "catch_up"), None, "{t}");
    assert_eq!(rolls(&t, "command"), None, "{t}");

    // the retry commits: the three days count once
    db.client
        .batch_execute("DROP TRIGGER refuse ON account")
        .await
        .unwrap();
    let done = catch_up(&mut db.client, &rt, SIM, id).await.unwrap();
    assert_eq!(done.rolled.len(), 3);
    let t = handle.render();
    assert_eq!(rolls(&t, "catch_up"), Some(3.0), "{t}");
    assert_eq!(rolls(&t, "command"), None, "{t}");
}
