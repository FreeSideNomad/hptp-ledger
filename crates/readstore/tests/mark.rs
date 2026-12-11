//! The read store's side of reconciliation by query (plan 9b, Task 2): `late` in
//! `positions_as_of`, the `transit_id` index, and the operator's repair mark.
mod support;

use completeness::Diverged;
use jiff::civil::Date;
use ledger::commands::Kind;
use mongodb::bson::{Bson, Document, doc};
use readstore::handler::{Outcome, Pause};
use readstore::repair::{self, MarkError};
use readstore::store::{self, AccountDoc, ReadStore};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::process::Command;
use std::sync::Arc;
use support::*;
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::mongo::Mongo;
use tokio::sync::Notify;

fn day(s: &str) -> Date {
    s.parse().unwrap()
}

fn amounts(postings: &[Document]) -> Vec<(i64, Decimal)> {
    postings
        .iter()
        .map(|p| {
            let Bson::Decimal128(x) = p.get("amount").unwrap() else {
                panic!("amount")
            };
            (
                p.get_i64("sequence").unwrap(),
                store::from_decimal128(*x).unwrap(),
            )
        })
        .collect()
}

/// The balance-affecting postings the ledger holds for `account`: (sequence, amount).
async fn ledger_postings(env: &Env, account: i64) -> Vec<(i64, Decimal)> {
    let p = env.rt.product();
    env.client
        .query(
            "SELECT sequence, amount, txn_type, adjustment FROM ledger_entry
             WHERE account_id = $1 ORDER BY sequence",
            &[&account],
        )
        .await
        .unwrap()
        .iter()
        .filter(|r| {
            let name = p.transaction_type_name(r.get::<_, i16>(2) as u16).unwrap();
            let (t, item) = ledger::events::posting_event_type(name, r.get(3)).unwrap();
            readstore::body::balance_affecting(t, item)
        })
        .map(|r| (r.get(0), r.get(1)))
        .collect()
}

async fn doc_of(s: &ReadStore, a: i64) -> AccountDoc {
    s.account(a).await.unwrap().unwrap()
}

/// Delete the store's postings of `a` booked on `d`; returns how many.
async fn lose_postings(env: &Env, a: i64, d: &str) -> u64 {
    db(&env.mongo_uri, "readstore")
        .await
        .collection::<Document>("postings")
        .delete_many(doc! { "account_id": a, "booking_date": d })
        .await
        .unwrap()
        .deleted_count
}

fn booked_on<'a>(postings: &'a [Document], d: &str) -> Vec<&'a Document> {
    postings
        .iter()
        .filter(|p| p.get_str("booking_date").unwrap() == d)
        .collect()
}

/// Hand every outbox event of `a` the handler has not seen yet.
async fn catch_up_store(env: &mut Env, a: i64) {
    let last = env
        .store
        .account(a)
        .await
        .unwrap()
        .map_or(0, |d| d.progress.last);
    let events = outbox(&env.client, a).await;
    let outcomes = hand(&mut env.handler, a, &events[last as usize..]).await;
    assert!(
        outcomes.iter().all(|o| *o == Outcome::Applied),
        "{outcomes:?}"
    );
}

// ---- `late` and the index ----

#[tokio::test]
async fn an_on_time_day_closed_stores_late_false() {
    let mut env = start().await;
    at(&env.client, "2027-01-04T10:00").await;
    let a = open_account(&mut env).await;
    post(&mut env, a, Kind::Deposit, dec!(100), "2027-01-04").await;
    at(&env.client, "2027-01-05T00:10").await;
    sweep(&mut env, a).await;
    catch_up_store(&mut env, a).await;
    let as_of = doc_of(&env.store, a).await.positions_as_of.unwrap();
    assert_eq!(as_of.day.as_deref(), Some("2027-01-04"));
    assert_eq!(as_of.late, Some(false));
}

#[tokio::test]
async fn a_late_roll_stores_late_true() {
    let mut env = start().await;
    let broken = broken_v2();
    at(&env.client, "2027-01-01T09:00").await;
    let a = open_account(&mut env).await;
    post(&mut env, a, Kind::Deposit, dec!(950000), "2027-01-01").await;
    // the day-end of the 1st fails and is announced; the fix rolls the 1st and 2nd late
    at(&env.client, "2027-01-02T00:10").await;
    ledger::catch_up::catch_up(&mut env.client, &broken, SIM, a)
        .await
        .unwrap();
    at(&env.client, "2027-01-03T10:00").await;
    sweep(&mut env, a).await;
    catch_up_store(&mut env, a).await;
    let d = doc_of(&env.store, a).await;
    let as_of = d.positions_as_of.unwrap();
    assert_eq!(as_of.day.as_deref(), Some("2027-01-02"));
    assert_eq!(as_of.late, Some(true));
    assert_eq!(d.progress.closed_through, Some(day("2027-01-02")));
}

#[tokio::test]
async fn the_accounts_have_a_transit_id_index() {
    let (_mongo, uri) = mongo().await;
    let _ = support::store(&uri).await;
    let mut cursor = db(&uri, "readstore")
        .await
        .collection::<Document>("accounts")
        .list_indexes()
        .await
        .unwrap();
    let mut found = None;
    while cursor.advance().await.unwrap() {
        let m = cursor.deserialize_current().unwrap();
        if m.options.as_ref().and_then(|o| o.name.as_deref()) == Some("transit_id") {
            found = Some(m.keys);
        }
    }
    let keys = found.expect("an index named transit_id");
    assert_eq!(keys, doc! { "progress.transit_id": 1, "_id": 1 });
    // the key order is part of the index
    assert_eq!(
        keys.keys().collect::<Vec<_>>(),
        ["progress.transit_id", "_id"]
    );
}

// ---- the mark, on documents written directly ----

async fn mongo() -> (ContainerAsync<Mongo>, String) {
    let m = Mongo::default().with_tag("7.0").start().await.unwrap();
    let uri = format!(
        "mongodb://127.0.0.1:{}",
        m.get_host_port_ipv4(27017).await.unwrap()
    );
    (m, uri)
}

/// An account of `last` versions, opened on `opened_on`, closed through `closed_through`.
async fn put(
    s: &ReadStore,
    id: i64,
    opened_on: &str,
    closed_through: Option<&str>,
    diverged: Option<Diverged>,
) -> AccountDoc {
    let mut d = AccountDoc::new(id);
    d.progress.transit_id = Some(TRANSIT);
    d.progress.opened_on = Some(day(opened_on));
    d.progress.last = 5;
    d.progress.closed_through = closed_through.map(day);
    d.progress.diverged = diverged;
    d.positions = doc! { "balance": store::to_decimal128(dec!(12.50)).unwrap() };
    s.commit(&d, 0).await.unwrap();
    doc_of(s, id).await
}

#[tokio::test]
async fn a_document_without_late_or_with_late_null_reads_late_as_none() {
    let (_mongo, uri) = mongo().await;
    let s = support::store(&uri).await;
    let raw = db(&uri, "readstore")
        .await
        .collection::<Document>("accounts");
    for (id, late) in [(1, None), (2, Some(Bson::Null))] {
        let mut d = AccountDoc::new(id);
        d.progress.transit_id = Some(TRANSIT);
        d.rev = 1;
        let mut as_of = doc! { "version": 4_i64, "day": "2027-01-04" };
        if let Some(l) = late {
            as_of.insert("late", l);
        }
        let mut written = mongodb::bson::to_document(&d).unwrap();
        written.insert("positions_as_of", as_of);
        raw.insert_one(written).await.unwrap();
        let as_of = doc_of(&s, id).await.positions_as_of.unwrap();
        assert_eq!(
            (as_of.version, as_of.day.as_deref(), as_of.late),
            (4, Some("2027-01-04"), None),
            "account {id}"
        );
    }
    // the raw documents are as written: one has no `late`, the other `late: null`
    let one = raw.find_one(doc! { "_id": 1_i64 }).await.unwrap().unwrap();
    assert!(
        !one.get_document("positions_as_of")
            .unwrap()
            .contains_key("late")
    );
    let two = raw.find_one(doc! { "_id": 2_i64 }).await.unwrap().unwrap();
    assert_eq!(
        two.get_document("positions_as_of").unwrap().get("late"),
        Some(&Bson::Null)
    );
}

#[tokio::test]
async fn the_mark_sets_diverged_lowers_closed_through_and_moves_rev() {
    let (_mongo, uri) = mongo().await;
    let s = support::store(&uri).await;
    let before = put(&s, 1, "2027-01-01", Some("2027-01-20"), None).await;
    let written = repair::mark(&s, 1, day("2027-01-10")).await.unwrap();
    let after = doc_of(&s, 1).await;
    assert_eq!(written, after);
    let mut wanted = before.clone();
    wanted.rev = before.rev + 1;
    wanted.progress.diverged = Some(Diverged::due_now(5));
    wanted.progress.closed_through = Some(day("2027-01-09"));
    assert_eq!(after, wanted);
}

#[tokio::test]
async fn the_mark_keeps_a_higher_wanted() {
    let (_mongo, uri) = mongo().await;
    let s = support::store(&uri).await;
    let diverged = Diverged {
        tried: t0(),
        wanted: 9,
    };
    put(&s, 1, "2027-01-01", Some("2027-01-20"), Some(diverged)).await;
    repair::mark(&s, 1, day("2027-01-10")).await.unwrap();
    assert_eq!(
        doc_of(&s, 1).await.progress.diverged,
        Some(Diverged::due_now(9))
    );
    // a lower wanted gives way to last
    let low = Diverged {
        tried: t0(),
        wanted: 3,
    };
    put(&s, 2, "2027-01-01", Some("2027-01-20"), Some(low)).await;
    repair::mark(&s, 2, day("2027-01-10")).await.unwrap();
    assert_eq!(
        doc_of(&s, 2).await.progress.diverged,
        Some(Diverged::due_now(5))
    );
}

#[tokio::test]
async fn the_mark_never_raises_closed_through() {
    let (_mongo, uri) = mongo().await;
    let s = support::store(&uri).await;
    // D − 3 stays D − 3
    put(&s, 1, "2027-01-01", Some("2027-01-07"), None).await;
    repair::mark(&s, 1, day("2027-01-10")).await.unwrap();
    assert_eq!(
        doc_of(&s, 1).await.progress.closed_through,
        Some(day("2027-01-07"))
    );
    // null stays null
    put(&s, 2, "2027-01-01", None, None).await;
    repair::mark(&s, 2, day("2027-01-10")).await.unwrap();
    assert_eq!(doc_of(&s, 2).await.progress.closed_through, None);
    // a value before the opening becomes null
    put(&s, 3, "2027-01-10", Some("2027-01-20"), None).await;
    repair::mark(&s, 3, day("2027-01-10")).await.unwrap();
    let d = doc_of(&s, 3).await;
    assert_eq!(d.progress.closed_through, None);
    assert_eq!(d.progress.diverged, Some(Diverged::due_now(5)));
}

#[tokio::test]
async fn the_mark_of_a_missing_account_is_an_error() {
    let (_mongo, uri) = mongo().await;
    let s = support::store(&uri).await;
    let r = repair::mark(&s, 42, day("2027-01-10")).await;
    assert!(matches!(r, Err(MarkError::Missing(42))), "{r:?}");
    assert_eq!(s.account(42).await.unwrap(), None);
}

#[tokio::test]
async fn the_repair_command_reads_only_the_mongodb_settings() {
    let (_mongo, uri) = mongo().await;
    // not the default database, so the command fails if it ignores MONGODB_DATABASE
    let s = support::store_named(&uri, "other").await;
    put(&s, 7, "2027-01-01", Some("2027-01-20"), None).await;
    let out = Command::new(env!("CARGO_BIN_EXE_hptp-readstore"))
        .env_clear()
        .env("MONGODB_URI", &uri)
        .env("MONGODB_DATABASE", "other")
        .args(["repair", "--account", "7", "--from", "2027-01-10"])
        .output()
        .unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(out.status.code(), Some(0), "{text}");
    let d = doc_of(&s, 7).await;
    assert_eq!(d.progress.closed_through, Some(day("2027-01-09")));
    assert_eq!(d.progress.diverged, Some(Diverged::due_now(5)));

    // a missing account fails
    let out = Command::new(env!("CARGO_BIN_EXE_hptp-readstore"))
        .env_clear()
        .env("MONGODB_URI", &uri)
        .env("MONGODB_DATABASE", "other")
        .args(["repair", "--account", "8", "--from", "2027-01-10"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
}

#[test]
fn the_repair_command_rejects_bad_arguments() {
    for args in [
        &["repair"][..],
        &["repair", "--account", "x", "--from", "2027-01-10"],
        &["repair", "--account", "7", "--from", "2027-13-10"],
        &["repair", "--account", "7"],
        &["repair", "--from", "2027-01-10"],
        &["repair", "--account", "7", "--from", "2027-01-10", "extra"],
        &["serve"],
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_hptp-readstore"))
            .env_clear()
            .env("MONGODB_URI", "mongodb://127.0.0.1:1")
            .args(args)
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{args:?}: {text}");
        assert!(text.contains("usage"), "{args:?}: {text}");
    }
}

// ---- the mark with the handler ----

/// An account opened on 2 January with a deposit every day to the 5th, each day closed through
/// the 5th, and every event handled.
async fn four_days(env: &mut Env) -> i64 {
    at(&env.client, "2027-01-02T10:00").await;
    let a = open_account(env).await;
    for (n, d) in ["2027-01-02", "2027-01-03", "2027-01-04", "2027-01-05"]
        .iter()
        .enumerate()
    {
        post(env, a, Kind::Deposit, Decimal::from(10 + n as i64), d).await;
        let next = day(d).tomorrow().unwrap();
        at(&env.client, &format!("{next}T00:10")).await;
        sweep(env, a).await;
        at(&env.client, &format!("{next}T10:00")).await;
    }
    catch_up_store(env, a).await;
    a
}

#[tokio::test]
async fn a_lost_posting_of_day_d_is_put_back_by_a_mark_from_d() {
    let mut env = start().await;
    let a = four_days(&mut env).await;
    let held = doc_of(&env.store, a).await;
    assert_eq!(held.progress.closed_through, Some(day("2027-01-05")));
    let before = env.store.postings(a).await.unwrap();
    assert_eq!(amounts(&before), ledger_postings(&env, a).await);
    assert_eq!(booked_on(&before, "2027-01-04").len(), 1);

    assert_eq!(lose_postings(&env, a, "2027-01-04").await, 1);
    repair::mark(&env.store, a, day("2027-01-04"))
        .await
        .unwrap();
    let marked = doc_of(&env.store, a).await;
    assert_eq!(marked.rev, held.rev + 1);
    assert_eq!(marked.progress.closed_through, Some(day("2027-01-03")));

    let done = env.handler.retry_due(t0()).await.unwrap();
    assert!(
        matches!(done[..], [(id, Outcome::Repaired { .. })] if id == a),
        "{done:?}"
    );
    let after = env.store.postings(a).await.unwrap();
    // day D is back, and every posting is the ledger's
    assert_eq!(amounts(&after), amounts(&before));
    assert_eq!(amounts(&after), ledger_postings(&env, a).await);
    assert_eq!(booked_on(&after, "2027-01-04").len(), 1);
    // a day before the repair's first day is not touched
    assert_eq!(
        booked_on(&after, "2027-01-02"),
        booked_on(&before, "2027-01-02")
    );
    let d = doc_of(&env.store, a).await;
    assert_eq!(d.progress.diverged, None);
    assert_eq!(d.progress.closed_through, Some(day("2027-01-05")));
    let as_of = d.positions_as_of.unwrap();
    assert_eq!((as_of.day, as_of.late), (None, None));
}

#[tokio::test]
async fn a_mark_while_the_handler_holds_the_account_is_not_lost() {
    let mut env = start().await;
    let a = four_days(&mut env).await;
    let held = doc_of(&env.store, a).await;
    post(&mut env, a, Kind::Deposit, dec!(7), "2027-01-06").await;
    post(&mut env, a, Kind::Deposit, dec!(8), "2027-01-06").await;
    let events = outbox(&env.client, a).await;
    let new = &events[held.progress.last as usize..];
    assert_eq!(new.len(), 2);
    assert_eq!(lose_postings(&env, a, "2027-01-04").await, 1);

    let pause = Pause {
        reached: Arc::new(Notify::new()),
        resume: Arc::new(Notify::new()),
    };
    let mut h = handler_for(&env, env.store.clone()).await;
    h.pause_before_accounts = Some(pause.clone());
    let msgs: Vec<_> = new
        .iter()
        .enumerate()
        .map(|(i, e)| msg(&a.to_string(), e, i))
        .collect();
    let task = tokio::spawn(async move {
        let b = h.handle_batch(&msgs, t0()).await;
        (h, b)
    });
    // the handler holds the account, applied in memory; the operator marks it
    pause.reached.notified().await;
    repair::mark(&env.store, a, day("2027-01-04"))
        .await
        .unwrap();
    assert!(doc_of(&env.store, a).await.progress.diverged.is_some());
    pause.resume.notify_one();
    let (_h, batch) = task.await.unwrap();
    let batch = batch.unwrap();

    // the handler's commit was fenced: it reloaded, saw the mark, and repaired from D
    assert!(
        batch
            .outcomes
            .iter()
            .any(|o| matches!(o, Outcome::Repaired { .. })),
        "{batch:?}"
    );
    let d = doc_of(&env.store, a).await;
    assert_eq!(d.progress.diverged, None);
    assert_eq!(d.progress.last, ledger_version(&env.client, a).await);
    let after = env.store.postings(a).await.unwrap();
    assert_eq!(amounts(&after), ledger_postings(&env, a).await);
    assert_eq!(booked_on(&after, "2027-01-04").len(), 1);
}
