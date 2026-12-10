mod support;

use ledger::events::AccountEvents;
use ledger::store::Stamps;
use ledger::store::{self, AccountUpdate};
use rust_decimal_macros::dec;
use serde_json::json;
use support::d;
use transaction_rules::Transaction;
use uuid::Uuid;

async fn bare_account(c: &tokio_postgres::Client) -> i64 {
    c.query_one(
        "INSERT INTO account (transit_id, product, product_version, opened_on, open_day, engine_state, version)
         VALUES (1, 'everyday_savings', 2, '2027-01-01', '2027-01-01', '{\"s\": 1}', 0) RETURNING id",
        &[],
    )
    .await
    .unwrap()
    .get(0)
}

#[tokio::test]
async fn an_account_row_reads_back_with_its_transits_time_zone_and_updates() {
    let mut db = support::start().await;
    let id = bare_account(&db.client).await;
    let tx = db.client.transaction().await.unwrap();
    assert!(
        store::lock_account(&tx, &ledger::prepared::Prepared::off(), id + 1)
            .await
            .unwrap()
            .is_none()
    );
    let row = store::lock_account(&tx, &ledger::prepared::Prepared::off(), id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (row.transit_id, row.time_zone.as_str()),
        (1, "America/Toronto")
    );
    assert_eq!(
        (row.opened_on, row.open_day, row.version),
        (d(2027, 1, 1), d(2027, 1, 1), 0)
    );
    assert_eq!(
        (row.engine_state, row.pending, row.day_end_failed),
        (json!({"s": 1}), None, None)
    );
    let update = AccountUpdate {
        open_day: d(2027, 1, 2),
        engine_state: json!({"s": 2}),
        pending: None,
        version: 3,
        day_end_failed: Some(d(2027, 1, 2)),
        failure_announced: true,
        failed_through: Some(d(2027, 1, 3)),
        last_hash: Some("cd".repeat(32)),
    };
    store::update_account(&tx, &ledger::prepared::Prepared::off(), id, &update)
        .await
        .unwrap();
    let row = store::lock_account(&tx, &ledger::prepared::Prepared::off(), id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (row.open_day, row.version, row.day_end_failed),
        (d(2027, 1, 2), 3, Some(d(2027, 1, 2)))
    );
    assert!(row.failure_announced);
    assert_eq!(row.failed_through, Some(d(2027, 1, 3)));
    assert_eq!(row.engine_state, json!({"s": 2}));
    assert_eq!(row.last_hash, Some("cd".repeat(32)));
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn history_returns_postings_from_a_value_date_in_sequence_order() {
    let db = support::start().await;
    let id = bare_account(&db.client).await;
    let p = |seq: u64, vd, amount, parent| Transaction {
        value_date: vd,
        transaction_type: 2,
        amount,
        system_generated: true,
        sequence: seq,
        parent,
        adjustment: parent.is_some(),
        positions_after: Vec::new(),
    };
    let day1 = [p(1, d(2027, 1, 1), dec!(0.0273972603), None)];
    let day3 = [
        p(3, d(2027, 1, 3), dec!(0.5), None),
        p(2, d(2027, 1, 2), dec!(-0.0000000001), Some(1)),
    ];
    store::insert_ledger(
        &db.client,
        &ledger::prepared::Prepared::off(),
        id,
        d(2027, 1, 1),
        None,
        &day1,
    )
    .await
    .unwrap();
    let txn = Uuid::now_v7();
    store::insert_ledger(
        &db.client,
        &ledger::prepared::Prepared::off(),
        id,
        d(2027, 1, 3),
        Some(txn),
        &day3,
    )
    .await
    .unwrap();
    store::insert_ledger(
        &db.client,
        &ledger::prepared::Prepared::off(),
        id,
        d(2027, 1, 3),
        None,
        &[],
    )
    .await
    .unwrap();
    let h = store::history(
        &db.client,
        &ledger::prepared::Prepared::off(),
        id,
        d(2027, 1, 2),
    )
    .await
    .unwrap();
    assert_eq!(h, vec![day3[1].clone(), day3[0].clone()]);
    assert_eq!(
        store::history(
            &db.client,
            &ledger::prepared::Prepared::off(),
            id,
            d(2027, 1, 1)
        )
        .await
        .unwrap()
        .len(),
        3
    );
    let booked: Vec<(String, Option<Uuid>)> = db
        .client
        .query(
            "SELECT booking_date::text, txn_id FROM ledger_entry ORDER BY sequence",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    assert_eq!(booked[0], ("2027-01-01".to_string(), None));
    assert_eq!(booked[2], ("2027-01-03".to_string(), Some(txn)));
}

/// Debezium reads each outbox row from the WAL as it is inserted, so the ledger deletes the
/// rows in the transaction that writes them: the table stays empty. Tests see the rows through
/// `ledger::testing::capture_outbox`. The payload is stored as the exact bytes given.
#[tokio::test]
async fn outbox_rows_are_written_and_removed_in_the_same_transaction() {
    let db = support::start().await;
    let mut ev = AccountEvents::new(9, 1, 0, None, "2027-01-01T17:00:00Z".parse().unwrap());
    ev.day_end_failed(d(2027, 1, 2), d(2027, 1, 1), d(2027, 1, 1), "x");
    store::insert_outbox(
        &db.client,
        &ledger::prepared::Prepared::off(),
        &ev.rows,
        Stamps::NONE,
    )
    .await
    .unwrap();
    let left: i64 = db
        .client
        .query_one("SELECT count(*) FROM outbox", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(left, 0);
    let (id, payload): (String, String) = {
        let r = db
            .client
            .query_one("SELECT event_id, payload FROM test.outbox", &[])
            .await
            .unwrap();
        (r.get(0), r.get(1))
    };
    assert_eq!((id.as_str(), &payload), ("9:1", &ev.rows[0].payload));
    // one write holds an event id once
    let twice = [ev.rows.clone(), ev.rows.clone()].concat();
    assert!(
        store::insert_outbox(
            &db.client,
            &ledger::prepared::Prepared::off(),
            &twice,
            Stamps::NONE
        )
        .await
        .is_err()
    );
}

/// Debezium reads the outbox through this publication: inserts only, so the deletes that empty
/// the table are not published.
#[tokio::test]
async fn the_outbox_publication_publishes_inserts_only() {
    let db = support::start().await;
    let r = db
        .client
        .query_one(
            "SELECT pubinsert, pubupdate, pubdelete, pubtruncate FROM pg_publication
             WHERE pubname = 'ledger_outbox'",
            &[],
        )
        .await
        .unwrap();
    let flags: (bool, bool, bool, bool) = (r.get(0), r.get(1), r.get(2), r.get(3));
    assert_eq!(flags, (true, false, false, false));
    let tables: Vec<String> = db
        .client
        .query(
            "SELECT schemaname || '.' || tablename FROM pg_publication_tables
             WHERE pubname = 'ledger_outbox'",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(tables, ["public.outbox"]);
}

#[tokio::test]
async fn an_outcome_is_recorded_once_with_its_command() {
    let db = support::start().await;
    let txn = Uuid::now_v7();
    assert!(
        store::outcome(&db.client, &ledger::prepared::Prepared::off(), txn)
            .await
            .unwrap()
            .is_none()
    );
    store::record_outcome(
        &db.client,
        &ledger::prepared::Prepared::off(),
        txn,
        &json!({"a": 1}),
        &json!({"status": "accepted"}),
    )
    .await
    .unwrap();
    assert_eq!(
        store::outcome(&db.client, &ledger::prepared::Prepared::off(), txn)
            .await
            .unwrap(),
        Some((json!({"a": 1}), json!({"status": "accepted"})))
    );
    assert!(
        store::record_outcome(
            &db.client,
            &ledger::prepared::Prepared::off(),
            txn,
            &json!({}),
            &json!({})
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn the_transit_time_zone_is_read() {
    let db = support::start().await;
    let t = store::transit_time_zone(&db.client, &ledger::prepared::Prepared::off(), 1)
        .await
        .unwrap();
    assert_eq!(t, Some("America/Toronto".to_string()));
    assert_eq!(
        store::transit_time_zone(&db.client, &ledger::prepared::Prepared::off(), 2)
            .await
            .unwrap(),
        None
    );
}
