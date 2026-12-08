//! Repairing a diverged account from the ledger (Task 4).
mod support;

use completeness::{Diverged, Event};
use jiff::SignedDuration;
use ledger::commands::Kind;
use mongodb::bson::{Bson, Document};
use readstore::handler::{Handler, Outcome, Pause};
use readstore::store::{self, AccountDoc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::json;
use std::sync::Arc;
use support::*;
use tokio::sync::Notify;

fn version(e: &[u8]) -> i64 {
    Event::parse(e).unwrap().version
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

/// A opened on 4 January with a deposit, its 4th closed, and every event handled.
async fn held(env: &mut Env) -> (i64, Vec<Vec<u8>>) {
    at(&env.client, "2027-01-04T10:00").await;
    let a = open_account(env).await;
    post(env, a, Kind::Deposit, dec!(100), "2027-01-04").await;
    at(&env.client, "2027-01-05T00:10").await;
    sweep(env, a).await;
    let events = outbox(&env.client, a).await;
    hand(&mut env.handler, a, &events).await;
    at(&env.client, "2027-01-05T10:00").await;
    (a, events)
}

async fn doc(env: &Env, a: i64) -> AccountDoc {
    env.store.account(a).await.unwrap().unwrap()
}

#[tokio::test]
async fn a_gap_is_repaired_from_the_ledger() {
    let mut env = start().await;
    let (a, before) = held(&mut env).await;
    post(&mut env, a, Kind::Deposit, dec!(7), "2027-01-05").await;
    post(&mut env, a, Kind::Deposit, dec!(9), "2027-01-05").await;
    let events = outbox(&env.client, a).await;
    let skipped = &events[before.len()..events.len() - 1];
    assert!(!skipped.is_empty());
    let last = &events[events.len() - 1..];
    assert_eq!(
        hand(&mut env.handler, a, last).await,
        [Outcome::Repaired { reads: 1 }]
    );
    let d = doc(&env, a).await;
    assert_eq!(d.progress.last, version(&last[0]));
    assert_eq!(d.positions_as_of.unwrap().day, None);
    assert_eq!(
        amounts(&env.store.postings(a).await.unwrap()),
        ledger_postings(&env, a).await
    );
    let outcomes = hand(&mut env.handler, a, &events[before.len()..]).await;
    assert!(
        outcomes.iter().all(|o| *o == Outcome::Duplicate),
        "{outcomes:?}"
    );
    assert_eq!(env.handler.counts().repairs, 1);
}

#[tokio::test]
async fn an_account_first_seen_mid_stream_gets_its_whole_history() {
    let mut env = start().await;
    at(&env.client, "2027-01-04T10:00").await;
    let a = open_account(&mut env).await;
    post(&mut env, a, Kind::Deposit, dec!(100), "2027-01-04").await;
    for d in ["2027-01-05", "2027-01-06"] {
        at(&env.client, &format!("{d}T00:10")).await;
        sweep(&mut env, a).await;
    }
    post(&mut env, a, Kind::Withdrawal, dec!(30), "2027-01-06").await;
    let events = outbox(&env.client, a).await;
    let outcome = hand(&mut env.handler, a, &events[events.len() - 1..]).await;
    assert_eq!(outcome, [Outcome::Repaired { reads: 1 }]);
    let got = amounts(&env.store.postings(a).await.unwrap());
    assert_eq!(got, ledger_postings(&env, a).await);
    assert_eq!(got.len(), 2);
    let d = doc(&env, a).await;
    assert_eq!(d.opened_txn_id, None);
    assert_eq!(
        d.progress.closed_through,
        Some("2027-01-05".parse().unwrap())
    );
    assert_eq!(
        store::from_decimal128(match d.positions.get("balance").unwrap() {
            Bson::Decimal128(x) => *x,
            _ => panic!(),
        })
        .unwrap(),
        dec!(70)
    );
}

#[tokio::test]
async fn a_repair_day_still_writes_its_history() {
    let mut env = start().await;
    let (a, before) = held(&mut env).await;
    assert_eq!(env.store.history(a).await.unwrap().len(), 1);
    post(&mut env, a, Kind::Deposit, dec!(7), "2027-01-05").await;
    post(&mut env, a, Kind::Deposit, dec!(9), "2027-01-05").await;
    let events = outbox(&env.client, a).await;
    hand(&mut env.handler, a, &events[events.len() - 1..]).await;
    at(&env.client, "2027-01-06T00:10").await;
    sweep(&mut env, a).await;
    let more = outbox(&env.client, a).await;
    let outcomes = hand(&mut env.handler, a, &more[events.len()..]).await;
    assert!(
        outcomes.iter().all(|o| *o == Outcome::Applied),
        "{outcomes:?}"
    );
    let history = env.store.history(a).await.unwrap();
    assert_eq!(history.len(), 2, "{history:?}");
    assert_eq!(history[1].get_str("day").unwrap(), "2027-01-05");
    let _ = before;
}

/// A's deposit forged at version n with another amount and the right link, applied; then the
/// real version n + 1 breaks the link. Returns A, every real event, n, and the forged copy.
async fn rewritten(env: &mut Env) -> (i64, Vec<Vec<u8>>, usize, Vec<u8>) {
    let (a, before) = held(env).await;
    post(env, a, Kind::Deposit, dec!(10), "2027-01-05").await;
    post(env, a, Kind::Deposit, dec!(20), "2027-01-05").await;
    let events = outbox(&env.client, a).await;
    let n = before.len();
    let forged = with(&events[n], "amount", json!("999.00"));
    assert_eq!(
        hand(&mut env.handler, a, std::slice::from_ref(&forged)).await,
        [Outcome::Applied]
    );
    let seq = serde_json::from_slice::<serde_json::Value>(&events[n]).unwrap()["sequence"]
        .as_i64()
        .unwrap();
    assert!(amounts(&env.store.postings(a).await.unwrap()).contains(&(seq, dec!(999))));
    assert_eq!(
        hand(&mut env.handler, a, &events[n + 1..]).await,
        [Outcome::Repaired { reads: 1 }]
    );
    (a, events, n, forged)
}

#[tokio::test]
async fn a_rewritten_version_is_replaced() {
    let mut env = start().await;
    let (a, _, _, _) = rewritten(&mut env).await;
    assert_eq!(
        amounts(&env.store.postings(a).await.unwrap()),
        ledger_postings(&env, a).await
    );
    assert!(doc(&env, a).await.progress.diverged.is_none());
}

#[tokio::test]
async fn a_stale_copy_after_a_repair_is_a_duplicate() {
    let mut env = start().await;
    let (a, events, n, forged) = rewritten(&mut env).await;
    let s = events.last().unwrap();
    let copy = with(s, "recorded_at", json!("2027-01-05T23:59:59Z"));
    assert_eq!(
        hand(&mut env.handler, a, &[copy]).await,
        [Outcome::Repaired { reads: 1 }]
    );
    assert_eq!(doc(&env, a).await.progress.last, version(s));
    assert_eq!(
        hand(&mut env.handler, a, &[forged]).await,
        [Outcome::Duplicate]
    );
    assert_eq!(env.handler.counts().repairs, 2);
    assert_eq!(
        amounts(&env.store.postings(a).await.unwrap()),
        ledger_postings(&env, a).await
    );
    let _ = n;
}

/// plan-7-review-1, C2: a timer repair that read before another handler's repair committed
/// loses the `rev` race, reloads, and does nothing; the other's posting stays.
#[tokio::test]
async fn a_repair_racing_an_apply_loses_no_posting() {
    let mut env = start().await;
    let (a, before) = held(&mut env).await;
    let mut d = doc(&env, a).await;
    d.progress.diverged = Some(Diverged::due_now(d.progress.last));
    env.store.commit(&d, d.rev).await.unwrap();

    let pause = Pause {
        reached: Arc::new(Notify::new()),
        resume: Arc::new(Notify::new()),
    };
    let mut h1 = Handler::new(env.store.clone(), &env.repair_url, env.rt.product().clone())
        .await
        .unwrap();
    h1.pause_after_read = Some(pause.clone());
    let first = tokio::spawn(async move { h1.retry_due(t0()).await.unwrap() });
    pause.reached.notified().await;

    post(&mut env, a, Kind::Deposit, dec!(5), "2027-01-05").await;
    let events = outbox(&env.client, a).await;
    assert_eq!(
        hand(&mut env.handler, a, &events[before.len()..]).await[0],
        Outcome::Repaired { reads: 1 }
    );
    pause.resume.notify_one();
    assert_eq!(first.await.unwrap(), []);

    let d = doc(&env, a).await;
    assert_eq!(d.progress.last, version(events.last().unwrap()));
    assert!(d.progress.diverged.is_none());
    assert_eq!(
        amounts(&env.store.postings(a).await.unwrap()),
        ledger_postings(&env, a).await
    );
    assert_eq!(ledger_postings(&env, a).await.len(), 2);
}

#[tokio::test]
async fn a_closed_ledger_connection_is_reopened() {
    let mut env = start().await;
    let (a, _) = held(&mut env).await;
    let gap = async |env: &mut Env| {
        post(env, a, Kind::Deposit, dec!(1), "2027-01-05").await;
        post(env, a, Kind::Deposit, dec!(1), "2027-01-05").await;
        let events = outbox(&env.client, a).await;
        hand(&mut env.handler, a, &events[events.len() - 1..]).await[0]
    };
    assert_eq!(gap(&mut env).await, Outcome::Repaired { reads: 1 });
    env.client
        .execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = 'ledger_repair'",
            &[],
        )
        .await
        .unwrap();
    assert!(matches!(gap(&mut env).await, Outcome::Failed { .. }));
    assert!(doc(&env, a).await.progress.diverged.is_some());
    let later = t0() + SignedDuration::from_secs(61);
    assert_eq!(
        env.handler.retry_due(later).await.unwrap(),
        [(a, Outcome::Repaired { reads: 1 })]
    );
    assert_eq!(
        doc(&env, a).await.progress.last,
        ledger_version(&env.client, a).await
    );
}

#[tokio::test]
async fn an_event_the_ledger_never_wrote_fails_and_the_timer_retries() {
    let mut env = start().await;
    let (a, events) = held(&mut env).await;
    let n = version(events.last().unwrap());
    let forged = with(events.last().unwrap(), "version", json!(n + 3));
    assert_eq!(
        hand(&mut env.handler, a, &[forged]).await,
        [Outcome::Failed { reads: 10 }]
    );
    assert_eq!(
        doc(&env, a).await.progress.diverged,
        Some(Diverged {
            tried: t0(),
            wanted: n + 3
        })
    );
    assert_eq!(
        hand(&mut env.handler, a, &events[events.len() - 1..]).await,
        [Outcome::Failed { reads: 0 }]
    );
    assert_eq!(doc(&env, a).await.progress.diverged.unwrap().wanted, n + 3);
    assert!(
        env.handler
            .retry_due(t0() + SignedDuration::from_secs(30))
            .await
            .unwrap()
            .is_empty()
    );
    while ledger_version(&env.client, a).await < n + 3 {
        post(&mut env, a, Kind::Deposit, dec!(1), "2027-01-05").await;
    }
    assert_eq!(
        env.handler
            .retry_due(t0() + SignedDuration::from_secs(61))
            .await
            .unwrap(),
        [(a, Outcome::Repaired { reads: 1 })]
    );
    let d = doc(&env, a).await;
    assert!(d.progress.diverged.is_none());
    assert_eq!(d.progress.last, ledger_version(&env.client, a).await);
}

#[tokio::test]
async fn a_malformed_event_is_repaired_at_once() {
    let mut env = start().await;
    let (a, _) = held(&mut env).await;
    let outcome = env
        .handler
        .handle(&a.to_string(), b"not json", t0(), t0())
        .await
        .unwrap();
    assert_eq!(outcome, Outcome::Repaired { reads: 1 });
    assert!(doc(&env, a).await.progress.diverged.is_none());
}

#[tokio::test]
async fn an_event_type_the_store_cannot_read_is_not_applied() {
    let mut env = start().await;
    let (a, events) = held(&mut env).await;
    let last = Event::parse(events.last().unwrap()).unwrap();
    let forged = json!({
        "event_id": format!("{a}:{}", last.version + 1),
        "event_type": "interest_rebated",
        "account_id": a,
        "transit_id": TRANSIT,
        "version": last.version + 1,
        "booking_date": "2027-01-05",
        "recorded_at": "2027-01-05T15:00:00Z",
        "amount": "5.00",
        "prev_hash": last.hash,
    });
    let postings = env.store.postings(a).await.unwrap();
    let outcome = hand(&mut env.handler, a, &[forged.to_string().into_bytes()]).await;
    assert_eq!(outcome, [Outcome::Failed { reads: 10 }]);
    let d = doc(&env, a).await;
    assert_eq!(d.progress.diverged.unwrap().wanted, last.version + 1);
    assert_eq!(d.progress.last, last.version);
    assert_eq!(env.store.postings(a).await.unwrap(), postings);
}

#[tokio::test]
async fn an_account_the_ledger_does_not_have_is_dropped() {
    let mut env = start().await;
    let (a, events) = held(&mut env).await;
    let ghost = 999_999;
    let as_ghost = |e: &[u8]| {
        let mut v: serde_json::Value = serde_json::from_slice(e).unwrap();
        v["account_id"] = json!(ghost);
        v
    };
    let mut opened = as_ghost(&events[0]);
    opened["prev_hash"] = json!(null);
    let opened = opened.to_string().into_bytes();
    let mut deposit = as_ghost(&events[1]);
    deposit["prev_hash"] = json!(Event::parse(&opened).unwrap().hash);
    let deposit = deposit.to_string().into_bytes();
    assert_eq!(
        hand(&mut env.handler, ghost, &[opened, deposit]).await,
        [Outcome::Applied, Outcome::Applied]
    );
    assert_eq!(env.store.postings(ghost).await.unwrap().len(), 1);
    let mut gap = as_ghost(&events[1]);
    gap["version"] = json!(5);
    let gap = gap.to_string().into_bytes();
    assert_eq!(
        hand(&mut env.handler, ghost, &[gap]).await,
        [Outcome::Dropped]
    );
    assert!(env.store.account(ghost).await.unwrap().is_none());
    assert!(env.store.postings(ghost).await.unwrap().is_empty());
    let _ = a;
}

#[tokio::test]
async fn another_identity_replaces_the_account() {
    let mut env = start().await;
    at(&env.client, "2027-01-04T10:00").await;
    let a = open_account(&mut env).await;
    post(&mut env, a, Kind::Deposit, dec!(100), "2027-01-04").await;
    post(&mut env, a, Kind::Deposit, dec!(50), "2027-01-04").await;
    let events = outbox(&env.client, a).await;
    let opened = with(&events[0], "transit_id", json!(2));
    let rejected = json!({
        "event_id": format!("{a}:2"),
        "event_type": "transaction_rejected",
        "account_id": a,
        "transit_id": 2,
        "version": 2,
        "booking_date": "2027-01-04",
        "recorded_at": "2027-01-04T15:00:00Z",
        "txn_id": uuid::Uuid::now_v7(),
        "posting_type": "withdrawal",
        "amount": "5.00",
        "value_date": "2027-01-04",
        "reason": "insufficient funds",
        "rule": "non_negative_balance",
        "prev_hash": Event::parse(&opened).unwrap().hash,
    })
    .to_string()
    .into_bytes();
    assert_eq!(
        hand(&mut env.handler, a, &[opened, rejected]).await,
        [Outcome::Applied, Outcome::Applied]
    );
    assert_eq!(env.store.rejections(a).await.unwrap().len(), 1);
    assert_eq!(
        hand(&mut env.handler, a, &events[2..]).await,
        [Outcome::Repaired { reads: 2 }]
    );
    let d = doc(&env, a).await;
    assert_eq!(d.progress.transit_id, Some(TRANSIT));
    assert!(env.store.rejections(a).await.unwrap().is_empty());
    assert!(env.store.history(a).await.unwrap().is_empty());
    assert_eq!(
        amounts(&env.store.postings(a).await.unwrap()),
        ledger_postings(&env, a).await
    );
    assert_eq!(ledger_postings(&env, a).await.len(), 2);
}

#[tokio::test]
async fn a_ledger_error_leaves_the_account_diverged() {
    let mut env = start().await;
    let (a, _) = held(&mut env).await;
    let mut other = env.rt.product().clone();
    other.version += 1;
    let mut h = Handler::new(env.store.clone(), &env.repair_url, other)
        .await
        .unwrap();
    post(&mut env, a, Kind::Deposit, dec!(1), "2027-01-05").await;
    post(&mut env, a, Kind::Deposit, dec!(1), "2027-01-05").await;
    let events = outbox(&env.client, a).await;
    let outcome = hand(&mut h, a, &events[events.len() - 1..]).await;
    assert!(matches!(outcome[0], Outcome::Failed { .. }), "{outcome:?}");
    assert!(doc(&env, a).await.progress.diverged.is_some());
}

/// A handler of its own that stops after storing the account diverged, before any posting
/// changes.
async fn paused_after_mark(env: &Env) -> (Handler, Pause) {
    let pause = Pause {
        reached: Arc::new(Notify::new()),
        resume: Arc::new(Notify::new()),
    };
    let mut h = Handler::new(env.store.clone(), &env.repair_url, env.rt.product().clone())
        .await
        .unwrap();
    h.pause_after_mark = Some(pause.clone());
    (h, pause)
}

/// Contract 5: a repair deletes the postings from the day it read from, then inserts the
/// snapshot's; a posting the ledger no longer has is gone.
#[tokio::test]
async fn a_repair_removes_a_posting_the_ledger_no_longer_has() {
    let mut env = start().await;
    let (a, _) = held(&mut env).await;
    assert!(!ledger_postings(&env, a).await.iter().any(|(s, _)| *s == 43));
    env.store
        .put_posting(&store::PostingRow {
            account_id: a,
            transit_id: TRANSIT,
            event_type: "deposited".into(),
            item: None,
            month: None,
            posting_type: "deposit".into(),
            booking_date: "2027-01-05".parse().unwrap(),
            value_date: "2027-01-05".parse().unwrap(),
            amount: dec!(43),
            adjustment: false,
            sequence: 43,
            parent_sequence: None,
            txn_id: None,
            version: None,
            event_id: None,
            recorded_at: None,
        })
        .await
        .unwrap();
    post(&mut env, a, Kind::Deposit, dec!(7), "2027-01-05").await;
    post(&mut env, a, Kind::Deposit, dec!(9), "2027-01-05").await;
    let events = outbox(&env.client, a).await;
    assert_eq!(
        hand(&mut env.handler, a, &events[events.len() - 1..]).await,
        [Outcome::Repaired { reads: 1 }]
    );
    assert_eq!(
        amounts(&env.store.postings(a).await.unwrap()),
        ledger_postings(&env, a).await
    );
}

/// Contract 5: the account is stored diverged before a repair changes its postings, and the
/// commit of the repaired progress clears it.
#[tokio::test]
async fn the_account_is_diverged_while_a_repair_changes_its_postings() {
    let mut env = start().await;
    let (a, _) = held(&mut env).await;
    let before = env.store.postings(a).await.unwrap();
    post(&mut env, a, Kind::Deposit, dec!(7), "2027-01-05").await;
    post(&mut env, a, Kind::Deposit, dec!(9), "2027-01-05").await;
    let last = outbox(&env.client, a).await.pop().unwrap();
    let (mut h, pause) = paused_after_mark(&env).await;
    let repair =
        tokio::spawn(async move { h.handle(&a.to_string(), &last, t0(), t0()).await.unwrap() });
    pause.reached.notified().await;
    let d = doc(&env, a).await;
    assert!(d.progress.diverged.is_some());
    assert!(d.progress.is_done_for("2027-01-04".parse().unwrap()));
    assert_eq!(env.store.postings(a).await.unwrap(), before);
    pause.resume.notify_one();
    assert_eq!(repair.await.unwrap(), Outcome::Repaired { reads: 1 });
    assert!(doc(&env, a).await.progress.diverged.is_none());
    assert_eq!(
        amounts(&env.store.postings(a).await.unwrap()),
        ledger_postings(&env, a).await
    );
}

/// Contract 5: a repair that deleted the children of another identity and then failed stores
/// the account diverged, with progress done for no day.
#[tokio::test]
async fn another_identity_that_fails_midway_holds_no_day_done() {
    let mut env = start().await;
    at(&env.client, "2027-01-04T10:00").await;
    let a = open_account(&mut env).await;
    post(&mut env, a, Kind::Deposit, dec!(100), "2027-01-04").await;
    let events = outbox(&env.client, a).await;
    let opened = with(&events[0], "transit_id", json!(2));
    assert_eq!(
        hand(&mut env.handler, a, std::slice::from_ref(&opened)).await,
        [Outcome::Applied]
    );
    let next = events[1].clone();
    let (mut h, pause) = paused_after_mark(&env).await;
    let repair =
        tokio::spawn(async move { h.handle(&a.to_string(), &next, t0(), t0()).await.unwrap() });
    pause.reached.notified().await;
    // the second read, from the first day, finds the connection gone
    env.client
        .execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = 'ledger_repair'",
            &[],
        )
        .await
        .unwrap();
    pause.resume.notify_one();
    assert!(matches!(repair.await.unwrap(), Outcome::Failed { .. }));
    let d = doc(&env, a).await;
    assert!(d.progress.diverged.is_some());
    assert_eq!((d.progress.transit_id, d.progress.last), (None, 0));
    assert!(!d.progress.is_done_for("2027-01-04".parse().unwrap()));
    assert_eq!(
        env.handler
            .retry_due(t0() + SignedDuration::from_secs(61))
            .await
            .unwrap(),
        [(a, Outcome::Repaired { reads: 1 })]
    );
    assert_eq!(doc(&env, a).await.progress.transit_id, Some(TRANSIT));
}
