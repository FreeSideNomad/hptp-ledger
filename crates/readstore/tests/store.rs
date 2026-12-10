//! The read store's documents, and applying the ledger's own events to them (Task 3).
mod support;

use ledger::commands::Kind;
use mongodb::bson::{Bson, Document, doc};
use readstore::body::{REPORTABLE_POSITIONS, balance_affecting};
use readstore::handler::{Child, Outcome};
use readstore::store::{self, Error};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::BTreeMap;
use support::*;

fn day(s: &str) -> jiff::civil::Date {
    s.parse().unwrap()
}

/// Open an account on 4 January, deposit 1,000.00, have a 5,000.00 withdrawal rejected, and
/// sweep daily to 1 February.
async fn a_month(env: &mut Env) -> i64 {
    at(&env.client, "2027-01-04T10:00").await;
    let a = open_account(env).await;
    post(env, a, Kind::Deposit, dec!(1000), "2027-01-04").await;
    post(env, a, Kind::Withdrawal, dec!(5000), "2027-01-04").await;
    let mut d = day("2027-01-05");
    while d <= day("2027-02-01") {
        at(&env.client, &format!("{d}T00:10")).await;
        sweep(env, a).await;
        d = d.tomorrow().unwrap();
    }
    a
}

fn json(e: &[u8]) -> serde_json::Value {
    serde_json::from_slice(e).unwrap()
}

fn reportable(e: &serde_json::Value) -> BTreeMap<String, Decimal> {
    REPORTABLE_POSITIONS
        .iter()
        .map(|p| {
            (
                p.to_string(),
                e["positions"][p].as_str().unwrap().parse().unwrap(),
            )
        })
        .collect()
}

fn decimals(d: &Document) -> BTreeMap<String, Decimal> {
    d.iter()
        .map(|(k, v)| match v {
            Bson::Decimal128(x) => (k.clone(), store::from_decimal128(*x).unwrap()),
            other => panic!("{k}: {other:?}"),
        })
        .collect()
}

/// `hptp_readstore_writes_total{collection="c"}` in rendered Prometheus text.
fn write_counter(text: &str, c: &str) -> usize {
    let name = format!("hptp_readstore_writes_total{{collection=\"{c}\"}} ");
    text.lines()
        .find_map(|l| l.strip_prefix(name.as_str())?.parse().ok())
        .unwrap_or(0)
}

#[tokio::test]
async fn a_month_of_ledger_events_lands_in_the_store() {
    // This test's thread only: the handler runs on it (a current-thread runtime).
    let (recorder, metrics) = telemetry::recorder(&[]);
    let _recording = ::metrics::set_default_local_recorder(&recorder);
    let mut env = start().await;
    let a = a_month(&mut env).await;
    let events = outbox(&env.client, a).await;
    let outcomes = hand(&mut env.handler, a, &events).await;
    assert!(
        outcomes.iter().all(|o| *o == Outcome::Applied),
        "{outcomes:?}"
    );

    let doc = env.store.account(a).await.unwrap().unwrap();
    assert_eq!(doc.progress.last, ledger_version(&env.client, a).await);
    assert_eq!(doc.progress.closed_through, Some(day("2027-01-31")));
    assert_eq!(doc.rev, events.len() as i64);
    // contract 5: `rev` is an int64 in the stored document
    let raw = mongodb::Client::with_uri_str(&env.mongo_uri)
        .await
        .unwrap()
        .database("readstore")
        .collection::<Document>("accounts")
        .find_one(doc! { "_id": a })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(raw.get("rev"), Some(&Bson::Int64(doc.rev)));
    assert!(doc.opened_txn_id.is_some());

    // exactly the balance-affecting postings, with the ledger's amounts
    let mut wanted: Vec<(i64, Decimal)> = events
        .iter()
        .map(|e| json(e))
        .filter(|e| balance_affecting(e["event_type"].as_str().unwrap(), e["item"].as_str()))
        .map(|e| {
            (
                e["sequence"].as_i64().unwrap(),
                e["amount"].as_str().unwrap().parse().unwrap(),
            )
        })
        .collect();
    wanted.sort();
    let mut got: Vec<(i64, Decimal)> = env
        .store
        .postings(a)
        .await
        .unwrap()
        .iter()
        .map(|p| {
            let Bson::Decimal128(x) = p.get("amount").unwrap() else {
                panic!("amount not a Decimal128")
            };
            (
                p.get_i64("sequence").unwrap(),
                store::from_decimal128(*x).unwrap(),
            )
        })
        .collect();
    got.sort();
    assert_eq!(got, wanted);
    assert!(got.len() >= 2, "{got:?}");

    let rejections = env.store.rejections(a).await.unwrap();
    assert_eq!(rejections.len(), 1);
    assert_eq!(rejections[0].get_str("posting_type").unwrap(), "withdrawal");

    let closed: Vec<serde_json::Value> = events
        .iter()
        .map(|e| json(e))
        .filter(|e| e["event_type"] == "day_closed")
        .collect();
    let last = closed.last().unwrap();
    assert_eq!(decimals(&doc.positions), reportable(last));
    let as_of = doc.positions_as_of.unwrap();
    assert_eq!(as_of.version, last["version"].as_i64().unwrap());
    assert_eq!(as_of.day.as_deref(), Some("2027-01-31"));

    let mut changed = 0;
    let mut previous = None;
    for c in &closed {
        let r = reportable(c);
        if previous.as_ref() != Some(&r) {
            changed += 1;
        }
        previous = Some(r);
    }
    let history = env.store.history(a).await.unwrap();
    assert_eq!(history.len(), changed);
    assert!(changed < closed.len(), "{changed} of {}", closed.len());

    // every stored document was acknowledged by a counted write (a repeat may count again)
    let text = metrics.render();
    let writes = |c: &str| write_counter(&text, c);
    assert!(writes("postings") >= got.len(), "{text}");
    assert!(writes("rejections") >= rejections.len(), "{text}");
    assert!(writes("position_history") >= history.len(), "{text}");
    assert!(writes("accounts") >= 1, "{text}");
    assert!(
        telemetry::unexpected_label_values(&text).is_empty(),
        "{text}"
    );
    assert!(
        telemetry::unexpected_label_names(&text).is_empty(),
        "{text}"
    );
}

#[tokio::test]
async fn a_duplicate_changes_nothing_but_seen() {
    let mut env = start().await;
    at(&env.client, "2027-01-04T10:00").await;
    let a = open_account(&mut env).await;
    post(&mut env, a, Kind::Deposit, dec!(10), "2027-01-04").await;
    post(&mut env, a, Kind::Deposit, dec!(20), "2027-01-04").await;
    let events = outbox(&env.client, a).await;
    hand(&mut env.handler, a, &events).await;
    let postings = env.store.postings(a).await.unwrap();
    let before = env.store.account(a).await.unwrap().unwrap();
    let later = t0() + jiff::SignedDuration::from_secs(5);
    let outcome = env
        .handler
        .handle(&a.to_string(), &events[1], later, later)
        .await
        .unwrap();
    assert_eq!(outcome, Outcome::Duplicate);
    assert_eq!(env.store.postings(a).await.unwrap(), postings);
    let after = env.store.account(a).await.unwrap().unwrap();
    assert_eq!(after.progress.hashes[&2].seen, later);
    assert_eq!(after.progress.last, before.progress.last);
    assert_eq!(after.positions, before.positions);
}

#[tokio::test]
async fn a_crash_between_a_child_and_the_account_is_repeated_safely() {
    let mut env = start().await;
    at(&env.client, "2027-01-04T10:00").await;
    let a = open_account(&mut env).await;
    post(&mut env, a, Kind::Deposit, dec!(10), "2027-01-04").await;
    let events = outbox(&env.client, a).await;
    hand(&mut env.handler, a, &events[..1]).await;
    let raw = mongodb::Client::with_uri_str(&env.mongo_uri).await.unwrap();
    let accounts = raw.database("readstore").collection::<Document>("accounts");
    let before = accounts.find_one(doc! { "_id": a }).await.unwrap().unwrap();
    hand(&mut env.handler, a, &events[1..]).await;
    // the account document as it was before the deposit: a crash after the child's write
    accounts
        .replace_one(doc! { "_id": a }, before)
        .await
        .unwrap();
    assert_eq!(
        hand(&mut env.handler, a, &events[1..]).await,
        [Outcome::Applied]
    );
    assert_eq!(env.store.postings(a).await.unwrap().len(), 1);
    assert_eq!(
        env.store.account(a).await.unwrap().unwrap().progress.last,
        2
    );
}

#[tokio::test]
async fn a_stale_revision_is_a_conflict() {
    let env = start().await;
    let mut doc = store::AccountDoc::new(42);
    doc.progress.last = 1;
    env.store.commit(&doc, 0).await.unwrap();
    // a second writer that also read nothing
    assert!(matches!(
        env.store.commit(&doc, 0).await,
        Err(Error::Conflict)
    ));
    env.store.commit(&doc, 1).await.unwrap();
    doc.progress.last = 9;
    assert!(matches!(
        env.store.commit(&doc, 1).await,
        Err(Error::Conflict)
    ));
    let held = env.store.account(42).await.unwrap().unwrap();
    assert_eq!((held.rev, held.progress.last), (2, 1));
}

#[tokio::test]
async fn a_day_closed_writes_history_only_when_its_positions_change() {
    let mut env = start().await;
    at(&env.client, "2027-01-04T10:00").await;
    let a = open_account(&mut env).await;
    post(&mut env, a, Kind::Deposit, dec!(10), "2027-01-04").await;
    for d in ["2027-01-05", "2027-01-06"] {
        at(&env.client, &format!("{d}T00:10")).await;
        sweep(&mut env, a).await;
    }
    let events = outbox(&env.client, a).await;
    hand(&mut env.handler, a, &events).await;
    assert_eq!(env.store.history(a).await.unwrap().len(), 1);

    at(&env.client, "2027-01-06T10:00").await;
    post(&mut env, a, Kind::Deposit, dec!(5), "2027-01-06").await;
    at(&env.client, "2027-01-07T00:10").await;
    sweep(&mut env, a).await;
    let more = outbox(&env.client, a).await;
    hand(&mut env.handler, a, &more[events.len()..]).await;
    let history = env.store.history(a).await.unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[1].get_str("day").unwrap(), "2027-01-06");
}

#[tokio::test]
async fn the_indexes_exist_and_children_expire_after_seven_years() {
    let env = start().await;
    let raw = mongodb::Client::with_uri_str(&env.mongo_uri).await.unwrap();
    let db = raw.database("readstore");
    let indexes = async |c: &str| -> BTreeMap<String, Document> {
        let mut out = BTreeMap::new();
        let mut cursor = db.collection::<Document>(c).list_indexes().await.unwrap();
        while cursor.advance().await.unwrap() {
            let i = cursor.deserialize_current().unwrap();
            let mut d = doc! { "keys": i.keys };
            if let Some(o) = i.options {
                if let Some(e) = o.expire_after {
                    d.insert("expire", e.as_secs() as i64);
                }
            }
            out.insert(
                d.get_document("keys")
                    .unwrap()
                    .keys()
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(","),
                d,
            );
        }
        out
    };
    let seven_years = 2557 * 86400;
    for c in ["postings", "rejections", "position_history"] {
        let i = indexes(c).await;
        assert!(i.contains_key("account_id,version"), "{c}: {i:?}");
        assert_eq!(i["booked"].get_i64("expire").unwrap(), seven_years, "{c}");
    }
    assert!(
        indexes("postings")
            .await
            .contains_key("account_id,booking_date")
    );
    assert!(
        indexes("postings")
            .await
            .contains_key("transit_id,booking_date")
    );
    let i = indexes("accounts").await;
    assert!(i.contains_key("progress.transit_id"));
    assert!(i.contains_key("progress.diverged"));
    assert!(i.values().all(|d| !d.contains_key("expire")));
    // creating them again is a no-op
    support::store(&env.mongo_uri).await;
}

#[test]
fn a_tiny_position_reads_back_the_same() {
    for d in [
        dec!(0.0000001),
        dec!(-12345678.123456789),
        dec!(0),
        dec!(100.00),
    ] {
        let x = store::to_decimal128(d).unwrap();
        assert_eq!(store::from_decimal128(x).unwrap(), d);
        assert_eq!(
            store::from_decimal128(x).unwrap().to_string(),
            d.to_string()
        );
    }
}

fn posting(account: i64, sequence: i64) -> store::PostingRow {
    store::PostingRow {
        account_id: account,
        transit_id: TRANSIT,
        event_type: "posted".into(),
        item: None,
        month: None,
        posting_type: "deposit".into(),
        booking_date: day("2027-01-04"),
        value_date: day("2027-01-04"),
        amount: dec!(10.50),
        adjustment: false,
        sequence,
        parent_sequence: None,
        txn_id: None,
        version: Some(sequence),
        event_id: Some(format!("p{account}-{sequence}")),
        recorded_at: None,
    }
}

fn rejection(account: i64, id: &str) -> Document {
    doc! {
        "_id": id,
        "account_id": account,
        "transit_id": TRANSIT,
        "version": 2_i64,
        "booking_date": "2027-01-04",
        "booked": store::booked(day("2027-01-04")).unwrap(),
        "reason": "insufficient funds",
    }
}

fn history(account: i64, id: &str) -> Document {
    doc! {
        "_id": id,
        "account_id": account,
        "transit_id": TRANSIT,
        "version": 3_i64,
        "day": "2027-01-04",
        "booking_date": "2027-01-04",
        "booked": store::booked(day("2027-01-04")).unwrap(),
        "positions": { "balance": store::to_decimal128(dec!(1)).unwrap() },
    }
}

async fn database(uri: &str) -> mongodb::Database {
    mongodb::Client::with_uri_str(uri)
        .await
        .unwrap()
        .database("readstore")
}

/// The server's count of `update` commands (not statements) run so far.
async fn update_commands(db: &mongodb::Database) -> i64 {
    let s = db.run_command(doc! { "serverStatus": 1 }).await.unwrap();
    let n = s
        .get_document("metrics")
        .unwrap()
        .get_document("commands")
        .unwrap()
        .get_document("update")
        .unwrap()
        .get("total")
        .unwrap()
        .clone();
    match n {
        Bson::Int32(n) => n as i64,
        Bson::Int64(n) => n,
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn put_children_writes_every_collection_and_is_idempotent() {
    let (recorder, metrics) = telemetry::recorder(&[]);
    let _recording = ::metrics::set_default_local_recorder(&recorder);
    let env = start().await;
    let children = vec![
        Child::Posting(posting(7, 1)),
        Child::Rejection(rejection(7, "r1")),
        Child::Posting(posting(7, 2)),
        Child::History(history(7, "h1")),
    ];
    env.store.put_children(&children).await.unwrap();
    env.store.put_children(&children).await.unwrap();

    let postings = env.store.postings(7).await.unwrap();
    assert_eq!(
        postings
            .iter()
            .map(|p| p.get_i64("sequence").unwrap())
            .collect::<Vec<_>>(),
        [1, 2]
    );
    assert_eq!(
        postings[0].get("amount"),
        Some(&Bson::Decimal128(
            store::to_decimal128(dec!(10.50)).unwrap()
        ))
    );
    assert_eq!(env.store.rejections(7).await.unwrap().len(), 1);
    assert_eq!(env.store.history(7).await.unwrap().len(), 1);
    // the same children again: the same documents, and the counter counts statements
    let text = metrics.render();
    assert_eq!(write_counter(&text, "postings"), 4);
    assert_eq!(write_counter(&text, "rejections"), 2);
    assert_eq!(write_counter(&text, "position_history"), 2);
    // nothing to write is not a command
    env.store.put_children(&[]).await.unwrap();
}

#[tokio::test]
async fn put_children_splits_at_a_thousand_statements() {
    let (recorder, metrics) = telemetry::recorder(&[]);
    let _recording = ::metrics::set_default_local_recorder(&recorder);
    let env = start().await;
    let db = database(&env.mongo_uri).await;
    let children: Vec<Child> = (1..=2500).map(|s| Child::Posting(posting(9, s))).collect();
    let before = update_commands(&db).await;
    env.store.put_children(&children).await.unwrap();
    assert_eq!(update_commands(&db).await - before, 3);
    assert_eq!(env.store.postings(9).await.unwrap().len(), 2500);
    assert_eq!(write_counter(&metrics.render(), "postings"), 2500);
}

#[tokio::test]
async fn a_failing_statement_is_an_error_and_stops_the_later_collections() {
    let (recorder, metrics) = telemetry::recorder(&[]);
    let _recording = ::metrics::set_default_local_recorder(&recorder);
    let env = start().await;
    let db = database(&env.mongo_uri).await;
    fail_postings(&db).await;
    let children = vec![
        Child::Posting(posting(5, 1)),
        Child::Rejection(rejection(5, "r1")),
        Child::History(history(5, "h1")),
    ];
    let err = env.store.put_children(&children).await.unwrap_err();
    let Error::Data(text) = &err else {
        panic!("{err:?}")
    };
    assert!(text.contains("postings"), "{text}");
    assert!(
        text.contains("121") || text.contains("validation"),
        "{text}"
    );
    assert!(env.store.postings(5).await.unwrap().is_empty());
    assert!(env.store.rejections(5).await.unwrap().is_empty());
    assert!(env.store.history(5).await.unwrap().is_empty());
    let text = metrics.render();
    assert_eq!(write_counter(&text, "postings"), 0);

    // a validator that is lifted lets the same children through
    allow_postings(&db).await;
    env.store.put_children(&children).await.unwrap();
    assert_eq!(env.store.postings(5).await.unwrap().len(), 1);
    assert_eq!(env.store.rejections(5).await.unwrap().len(), 1);
}
