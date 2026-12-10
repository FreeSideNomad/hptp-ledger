//! `Handler::handle_batch`: a batch of messages applied in memory, each account written once,
//! with exceptions through the per-event path (plan 12, Task 3).
mod support;

use completeness::Event;
use ledger::commands::Kind;
use mongodb::bson::Document;
use readstore::handler::{Counts, Handler, Msg, Outcome, Pause};
use readstore::store::{AccountDoc, Error, ReadStore};
use rust_decimal_macros::dec;
use serde_json::json;
use std::sync::Arc;
use support::*;
use tokio::sync::Notify;

/// The differential test's batch size: batch boundaries fall inside an account's run.
const SLICE: usize = 7;

fn version(e: &[u8]) -> i64 {
    Event::parse(e).unwrap().version
}

fn hash(e: &[u8]) -> String {
    Event::parse(e).unwrap().hash
}

fn day(s: &str) -> jiff::civil::Date {
    s.parse().unwrap()
}

/// `hptp_readstore_writes_total{collection="c"}` in rendered Prometheus text.
fn write_counter(text: &str, c: &str) -> usize {
    let name = format!("hptp_readstore_writes_total{{collection=\"{c}\"}} ");
    text.lines()
        .find_map(|l| l.strip_prefix(name.as_str())?.parse().ok())
        .unwrap_or(0)
}

fn pause() -> Pause {
    Pause {
        reached: Arc::new(Notify::new()),
        resume: Arc::new(Notify::new()),
    }
}

async fn rev(store: &ReadStore, a: i64) -> Option<i64> {
    store.account(a).await.unwrap().map(|d| d.rev)
}

/// What the store holds of `a`: its document (with `rev`, unless `without_rev`) and its
/// postings, rejections and position history.
#[derive(Debug, PartialEq)]
struct Held {
    doc: Option<AccountDoc>,
    postings: Vec<Document>,
    rejections: Vec<Document>,
    history: Vec<Document>,
}

async fn held(store: &ReadStore, a: i64, without_rev: bool) -> Held {
    let mut doc = store.account(a).await.unwrap();
    if without_rev {
        if let Some(d) = &mut doc {
            d.rev = 0;
        }
    }
    Held {
        doc,
        postings: store.postings(a).await.unwrap(),
        rejections: store.rejections(a).await.unwrap(),
        history: store.history(a).await.unwrap(),
    }
}

/// Hand every message to `handler` one at a time, as the per-event path does.
async fn per_event(handler: &mut Handler, msgs: &[Msg]) -> Vec<Outcome> {
    let mut out = Vec::new();
    for m in msgs {
        out.push(
            handler
                .handle(&m.key, &m.value, m.seen, t0())
                .await
                .unwrap(),
        );
    }
    out
}

/// `events` of each account interleaved round-robin, as messages.
fn round_robin(accounts: &[(i64, &[Vec<u8>])]) -> Vec<Msg> {
    let mut out = Vec::new();
    let longest = accounts.iter().map(|(_, e)| e.len()).max().unwrap_or(0);
    for i in 0..longest {
        for (a, events) in accounts {
            if let Some(e) = events.get(i) {
                out.push(msg(&a.to_string(), e, out.len()));
            }
        }
    }
    out
}

/// Three accounts opened on 4 January, each with a deposit and a withdrawal (the first two's
/// rejected), swept daily to 1 February.
async fn a_month_of_three(env: &mut Env) -> [i64; 3] {
    at(&env.client, "2027-01-04T10:00").await;
    let ids = [
        open_account(env).await,
        open_account(env).await,
        open_account(env).await,
    ];
    for a in ids {
        post(env, a, Kind::Deposit, dec!(1000), "2027-01-04").await;
    }
    post(env, ids[0], Kind::Withdrawal, dec!(5000), "2027-01-04").await;
    post(env, ids[1], Kind::Withdrawal, dec!(5000), "2027-01-04").await;
    post(env, ids[2], Kind::Withdrawal, dec!(100), "2027-01-04").await;
    let mut d = day("2027-01-05");
    while d <= day("2027-02-01") {
        at(&env.client, &format!("{d}T00:10")).await;
        for a in ids {
            sweep(env, a).await;
        }
        d = d.tomorrow().unwrap();
    }
    ids
}

/// The differential test's stream, and the indices of its exception messages.
struct Stream {
    msgs: Vec<Msg>,
    exceptions: Vec<usize>,
}

impl Stream {
    fn push(&mut self, key: impl ToString, value: &[u8]) -> usize {
        let i = self.msgs.len();
        self.msgs.push(msg(&key.to_string(), value, i));
        i
    }

    fn exception(&mut self, key: impl ToString, value: &[u8]) -> usize {
        let i = self.push(key, value);
        self.exceptions.push(i);
        i
    }

    /// Pad with copies of `filler` up to the start of a slice.
    fn pad_to_slice(&mut self, key: i64, filler: &[u8]) {
        while self.msgs.len() % SLICE != 0 {
            self.push(key, filler);
        }
    }
}

#[tokio::test]
async fn the_batch_path_ends_where_the_per_event_path_does() {
    let mut env = start().await;
    let [a, b, c] = a_month_of_three(&mut env).await;
    let (ea, eb, ec) = (
        outbox(&env.client, a).await,
        outbox(&env.client, b).await,
        outbox(&env.client, c).await,
    );
    let (na, nb, nc) = (ea.len(), eb.len(), ec.len());
    // c's repair reads a snapshot whose hash is unknown, so a copy of its version learns it
    env.client
        .execute("UPDATE account SET last_hash = NULL WHERE id = $1", &[&c])
        .await
        .unwrap();

    let mut s = Stream {
        msgs: Vec::new(),
        exceptions: Vec::new(),
    };
    // Round-robin, holding back a's and b's last three events and c's last two.
    let limits = [(a, &ea, na - 3), (b, &eb, nb - 3), (c, &ec, nc - 2)];
    let longest = limits.iter().map(|l| l.2).max().unwrap();
    let mut within = None;
    for i in 0..longest {
        for (id, events, limit) in &limits {
            if i < *limit {
                let at = s.push(id, &events[i]);
                if *id == a && i == 1 {
                    // a duplicate of a message in the same batch
                    within = Some((at, s.push(id, &events[i])));
                }
            }
        }
    }
    let (first, copy) = within.unwrap();
    assert_eq!(first / SLICE, copy / SLICE);
    // a's opening, a duplicate of a version written in an earlier batch: the filler
    let filler = &ea[0];

    // malformed JSON, after a pending apply of the same account
    s.pad_to_slice(a, filler);
    s.push(a, &ea[na - 3]);
    s.push(b, &eb[nb - 3]);
    let malformed = s.exception(a, b"{ not json");
    s.push(a, &ea[na - 2]);
    s.push(b, &eb[nb - 2]);

    // an account id that differs from the key; then a day_end_failed applied in memory
    s.pad_to_slice(a, filler);
    s.push(b, &eb[nb - 1]);
    s.push(a, &ea[na - 1]);
    let mismatch = s.exception(b, filler);
    s.push(b, &eb[nb - 1]);
    let closed = ea
        .iter()
        .rfind(|e| {
            serde_json::from_slice::<serde_json::Value>(e).unwrap()["event_type"] == "day_closed"
        })
        .unwrap();
    let mut failed = with(closed, "event_type", json!("day_end_failed"));
    failed = with(&failed, "since", json!("2027-01-31"));
    failed = with(&failed, "reason", json!("forged for the test"));
    failed = with(&failed, "version", json!(na as i64 + 1));
    failed = with(&failed, "event_id", json!(format!("{a}:{}", na + 1)));
    failed = with(&failed, "prev_hash", json!(hash(&ea[na - 1])));
    let day_end_failed = s.push(a, &failed);

    // an unknown event type, found only when the body is read: its repair finds the ledger
    // behind, so a stays diverged and not due
    s.pad_to_slice(a, filler);
    s.push(a, filler);
    s.push(a, filler);
    let mut unknown = with(&failed, "event_type", json!("interest_mystery"));
    unknown = with(&unknown, "version", json!(na as i64 + 2));
    unknown = with(&unknown, "event_id", json!(format!("{a}:{}", na + 2)));
    unknown = with(&unknown, "prev_hash", json!(hash(&failed)));
    let unreadable = s.exception(a, &unknown);
    let a_still_diverged = s.push(a, filler);

    // a version the ledger never wrote: b diverged, then not due
    s.pad_to_slice(a, filler);
    s.push(a, filler);
    s.push(b, &eb[nb - 1]);
    let forged = with(&eb[nb - 1], "version", json!(nb as i64 + 3));
    let b_forged = s.exception(b, &forged);
    let b_still_diverged = s.push(b, &eb[nb - 1]);

    // a gap: c repaired from a snapshot of unknown hash, then the hash learned
    s.pad_to_slice(a, filler);
    s.push(a, filler);
    s.push(c, &ec[nc - 3]);
    let gap = s.exception(c, &ec[nc - 1]);
    let learn = s.push(c, &ec[nc - 1]);
    s.push(c, &ec[nc - 2]);

    // a key that is not an account id
    s.pad_to_slice(a, filler);
    s.push(a, filler);
    s.push(a, filler);
    let bad_key = s.exception("not-an-account", filler);
    s.push(a, filler);

    let msgs = s.msgs;
    for i in &s.exceptions {
        assert!(
            i % SLICE != 0 && i % SLICE != SLICE - 1 && i + 1 < msgs.len(),
            "exception {i} in the middle of a slice"
        );
    }

    // A: the per-event path
    let outcomes_a = per_event(&mut env.handler, &msgs).await;

    // B: the batch path, in slices of SLICE, on its own database of the same server
    let (store_b, sent) = counted_store(&env.mongo_uri, "readstore_b").await;
    let mut hb = handler_for(&env, store_b.clone()).await;
    let (recorder, metrics) = telemetry::recorder(&[]);
    let mut outcomes_b = Vec::new();
    {
        let _recording = ::metrics::set_default_local_recorder(&recorder);
        let mut pos = 0;
        while pos < msgs.len() {
            let end = (pos + SLICE).min(msgs.len());
            let batch = hb.handle_batch(&msgs[pos..end], t0()).await.unwrap();
            // a slice holds at most one repair, so each is handled whole
            assert_eq!(batch.handled, end - pos, "slice at {pos}");
            assert_eq!(batch.outcomes.len(), batch.handled);
            outcomes_b.extend(batch.outcomes);
            pos += batch.handled;
        }
    }

    // the stream does what it was built for
    assert_eq!(outcomes_a[copy], Outcome::Duplicate);
    assert_eq!(outcomes_a[malformed], Outcome::Repaired { reads: 1 });
    assert_eq!(outcomes_a[mismatch], Outcome::Repaired { reads: 1 });
    assert_eq!(outcomes_a[day_end_failed], Outcome::Applied);
    assert_eq!(outcomes_a[unreadable], Outcome::Failed { reads: 10 });
    assert_eq!(outcomes_a[a_still_diverged], Outcome::Failed { reads: 0 });
    assert_eq!(outcomes_a[b_forged], Outcome::Failed { reads: 10 });
    assert_eq!(outcomes_a[b_still_diverged], Outcome::Failed { reads: 0 });
    assert_eq!(outcomes_a[gap], Outcome::Repaired { reads: 1 });
    assert_eq!(outcomes_a[learn], Outcome::Duplicate);
    assert_eq!(outcomes_a[bad_key], Outcome::Skipped);
    let learned = env.store.account(c).await.unwrap().unwrap();
    assert!(
        learned.progress.hashes[&(nc as i64)].hash.is_some(),
        "the snapshot's unknown hash was learned"
    );
    let closes = |e: &[Vec<u8>]| {
        e.iter()
            .filter(|e| {
                serde_json::from_slice::<serde_json::Value>(e).unwrap()["event_type"]
                    == "day_closed"
            })
            .count()
    };
    let history = env.store.history(b).await.unwrap().len();
    assert!(
        history > 0 && history < closes(&eb),
        "a day_closed with equal positions"
    );
    assert_eq!(env.store.rejections(a).await.unwrap().len(), 1);

    // the two paths agree
    assert_eq!(outcomes_b, outcomes_a);
    assert_eq!(hb.counts(), env.handler.counts());
    for id in [a, b, c] {
        assert_eq!(
            held(&store_b, id, true).await,
            held(&env.store, id, true).await,
            "account {id}"
        );
    }
    // every statement B sent was counted once it was written, and nothing else was
    let text = metrics.render();
    let sent = sent.lock().unwrap().clone();
    for c in ["accounts", "postings", "rejections", "position_history"] {
        assert_eq!(
            write_counter(&text, c),
            sent.get(c).copied().unwrap_or(0),
            "{c}: {text}"
        );
    }
    assert!(sent.get("postings").copied().unwrap_or(0) > 0, "{sent:?}");
}

#[tokio::test]
async fn a_repair_in_the_middle_of_a_batch_ends_where_the_per_event_path_does() {
    let mut env = start().await;
    at(&env.client, "2027-01-04T10:00").await;
    let x = open_account(&mut env).await;
    let y = open_account(&mut env).await;
    for _ in 0..4 {
        post(&mut env, x, Kind::Deposit, dec!(10), "2027-01-04").await;
    }
    for _ in 0..3 {
        post(&mut env, y, Kind::Deposit, dec!(7), "2027-01-04").await;
    }
    let (ex, ey) = (outbox(&env.client, x).await, outbox(&env.client, y).await);
    assert_eq!((ex.len(), ey.len()), (5, 4));

    // both stores hold x through version 2
    let reference = store_named(&env.mongo_uri, "per_event").await;
    let mut ha = handler_for(&env, reference.clone()).await;
    hand(&mut ha, x, &ex[..2]).await;
    hand(&mut env.handler, x, &ex[..2]).await;
    let before = ha.counts();

    let (xs, ys) = (x.to_string(), y.to_string());
    let msgs = [
        msg(&ys, &ey[0], 0),
        msg(&xs, &ex[3], 1), // version 4: a gap, repaired
        msg(&ys, &ey[1], 2),
        msg(&xs, &ex[2], 3),
        msg(&ys, &ey[2], 4),
        msg(&xs, &ex[4], 5),
        msg(&ys, &ey[3], 6),
    ];
    let outcomes_a = per_event(&mut ha, &msgs).await;
    assert_eq!(outcomes_a[1], Outcome::Repaired { reads: 1 });

    let mut hb = handler_for(&env, env.store.clone()).await;
    let batch = hb.handle_batch(&msgs, t0()).await.unwrap();
    assert_eq!(batch.handled, msgs.len());
    assert_eq!(batch.outcomes, outcomes_a);
    let after = ha.counts();
    assert_eq!(
        hb.counts(),
        Counts {
            applied: after.applied - before.applied,
            duplicates: after.duplicates - before.duplicates,
            repairs: after.repairs - before.repairs,
        }
    );
    for id in [x, y] {
        assert_eq!(
            held(&env.store, id, true).await,
            held(&reference, id, true).await,
            "account {id}"
        );
    }
    // y's four events, one write
    assert_eq!(rev(&env.store, y).await, Some(1));
    // x: 2 held, the repair's mark and commit (2), then one write for its two later messages.
    // A held document kept stale across the exception would conflict at the end, and its redo
    // commits once per message: 6.
    assert_eq!(rev(&env.store, x).await, Some(5));
}

#[tokio::test]
async fn the_second_repair_ends_the_call() {
    let mut env = start().await;
    at(&env.client, "2027-01-04T10:00").await;
    let x = open_account(&mut env).await;
    let y = open_account(&mut env).await;
    post(&mut env, x, Kind::Deposit, dec!(10), "2027-01-04").await;
    for _ in 0..3 {
        post(&mut env, y, Kind::Deposit, dec!(7), "2027-01-04").await;
    }
    let (ex, ey) = (outbox(&env.client, x).await, outbox(&env.client, y).await);
    hand(&mut env.handler, x, &ex).await;

    let (xs, ys) = (x.to_string(), y.to_string());
    let bad = b"{ not json";
    let msgs = [
        msg(&ys, &ey[0], 0),
        msg(&xs, bad, 1),
        msg(&ys, &ey[1], 2),
        msg(&xs, bad, 3),
        msg(&ys, &ey[2], 4),
        msg(&xs, bad, 5),
        msg(&ys, &ey[3], 6),
    ];
    let mut hb = handler_for(&env, env.store.clone()).await;
    let batch = hb.handle_batch(&msgs, t0()).await.unwrap();
    assert_eq!(batch.handled, 4);
    assert_eq!(
        batch.outcomes,
        [
            Outcome::Applied,
            Outcome::Repaired { reads: 1 },
            Outcome::Applied,
            Outcome::Repaired { reads: 1 },
        ]
    );
    // the prefix's events of y are written, once; the rest are left for the next call
    let d = env.store.account(y).await.unwrap().unwrap();
    assert_eq!((d.progress.last, d.rev), (2, 1));

    let rest = hb.handle_batch(&msgs[4..], t0()).await.unwrap();
    assert_eq!(rest.handled, 3);
    assert_eq!(
        rest.outcomes,
        [
            Outcome::Applied,
            Outcome::Repaired { reads: 1 },
            Outcome::Applied
        ]
    );
    assert_eq!(
        hb.counts(),
        Counts {
            applied: 4,
            duplicates: 0,
            repairs: 3
        }
    );
    assert_eq!(
        env.store.account(y).await.unwrap().unwrap().progress.last,
        4
    );
}

#[tokio::test]
async fn a_conflict_that_changes_content_redoes_only_that_account() {
    let mut env = start().await;
    at(&env.client, "2027-01-04T10:00").await;
    let x = open_account(&mut env).await;
    let y = open_account(&mut env).await;
    let z = open_account(&mut env).await;
    // x: deposits only, so its batch writes no child a repair leaves in place
    for _ in 0..5 {
        post(&mut env, x, Kind::Deposit, dec!(10), "2027-01-04").await;
    }
    for a in [y, z] {
        post(&mut env, a, Kind::Deposit, dec!(100), "2027-01-04").await;
        post(&mut env, a, Kind::Withdrawal, dec!(500), "2027-01-04").await;
    }
    // x's next event, one beyond the batch
    post(&mut env, x, Kind::Deposit, dec!(10), "2027-01-04").await;
    let (ex, ey, ez) = (
        outbox(&env.client, x).await,
        outbox(&env.client, y).await,
        outbox(&env.client, z).await,
    );
    let n = ex.len();
    assert_eq!(n, 7);

    // held before the batch: x through version 2, y through version 1
    hand(&mut env.handler, x, &ex[..2]).await;
    hand(&mut env.handler, y, &ey[..1]).await;
    let y_before = rev(&env.store, y).await.unwrap();
    let in_batch = &ex[2..n - 1];
    let msgs = round_robin(&[(x, in_batch), (y, &ey[1..]), (z, &ez)]);

    let p = pause();
    let mut hb = handler_for(&env, env.store.clone()).await;
    hb.pause_before_accounts = Some(p.clone());
    let task = {
        let msgs = msgs.clone();
        tokio::spawn(async move {
            let b = hb.handle_batch(&msgs, t0()).await;
            (hb, b)
        })
    };
    p.reached.notified().await;
    // a real concurrent writer: x's next event is a gap for the stored x, so it is repaired
    // from the ledger, and both x's rev and its content move
    let mut other = handler_for(&env, env.store.clone()).await;
    assert_eq!(
        other
            .handle(&x.to_string(), &ex[n - 1], t0(), t0())
            .await
            .unwrap(),
        Outcome::Repaired { reads: 1 }
    );
    let interfering = rev(&env.store, x).await.unwrap();
    p.resume.notify_one();
    let (hb, batch) = task.await.unwrap();
    let batch = batch.unwrap();

    assert_eq!(batch.handled, msgs.len());
    let xs = x.to_string();
    for (m, o) in msgs.iter().zip(&batch.outcomes) {
        let wanted = if m.key == xs {
            Outcome::Duplicate
        } else {
            Outcome::Applied
        };
        assert_eq!(*o, wanted, "{}: {}", m.key, version(&m.value));
    }
    // only x was redone, through the per-event path; the others were written once each
    assert_eq!(rev(&env.store, y).await, Some(y_before + 1));
    assert_eq!(rev(&env.store, z).await, Some(1));
    assert_eq!(
        rev(&env.store, x).await,
        Some(interfering + in_batch.len() as i64)
    );
    assert_eq!(
        hb.counts(),
        Counts {
            applied: (ey.len() - 1 + ez.len()) as u64,
            duplicates: in_batch.len() as u64,
            repairs: 0,
        }
    );
    let d = env.store.account(x).await.unwrap().unwrap();
    assert_eq!(d.progress.last, n as i64);

    // a per-event run of the same interleaving: the interfering event, then the batch's
    let reference = store_named(&env.mongo_uri, "reference").await;
    let mut hr = handler_for(&env, reference.clone()).await;
    hand(&mut hr, x, &ex[..2]).await;
    hand(&mut hr, x, &ex[n - 1..]).await;
    hand(&mut hr, x, in_batch).await;
    assert_eq!(
        held(&env.store, x, true).await,
        held(&reference, x, true).await
    );
}

#[tokio::test]
async fn a_conflict_in_an_exceptions_flush_redoes_before_the_exception() {
    let mut env = start().await;
    at(&env.client, "2027-01-04T10:00").await;
    let x = open_account(&mut env).await;
    for _ in 0..6 {
        post(&mut env, x, Kind::Deposit, dec!(10), "2027-01-04").await;
    }
    let ex = outbox(&env.client, x).await;
    assert_eq!(ex.len(), 7);
    hand(&mut env.handler, x, &ex[..2]).await;

    // two applies in memory, then a version far beyond them: an exception for x, whose flush
    // is the commit that conflicts
    let xs = x.to_string();
    let msgs = [
        msg(&xs, &ex[2], 0),
        msg(&xs, &ex[3], 1),
        msg(&xs, &ex[6], 2),
    ];
    let p = pause();
    let mut hb = handler_for(&env, env.store.clone()).await;
    hb.pause_before_flush = Some(p.clone());
    let task = {
        let msgs = msgs.clone();
        tokio::spawn(async move {
            let b = hb.handle_batch(&msgs, t0()).await;
            (hb, b)
        })
    };
    p.reached.notified().await;
    // another writer applies version 3 per event: x is stored at v3, rev and content moved,
    // and the ledger's end is still ahead
    let mut other = handler_for(&env, env.store.clone()).await;
    assert_eq!(
        other.handle(&xs, &ex[2], t0(), t0()).await.unwrap(),
        Outcome::Applied
    );
    let interfering = rev(&env.store, x).await.unwrap();
    assert_eq!(interfering, 3);
    p.resume.notify_one();
    let (hb, batch) = task.await.unwrap();
    let batch = batch.unwrap();

    // The redo of v3 and v4 comes before the exception's `handle`: v3 is a duplicate of what
    // the other writer stored, v4 is applied, then v7 repairs x. Handled the other way round,
    // v7's repair would bring x to v7 first and the redo would make v3 and v4 both duplicates.
    assert_eq!(batch.handled, 3);
    assert_eq!(
        batch.outcomes,
        [
            Outcome::Duplicate,
            Outcome::Applied,
            Outcome::Repaired { reads: 1 }
        ]
    );
    assert_eq!(
        hb.counts(),
        Counts {
            applied: 1,
            duplicates: 1,
            repairs: 1
        }
    );
    // one commit each for v3 and v4, then the repair's mark and its final commit
    assert_eq!(rev(&env.store, x).await, Some(interfering + 4));

    let reference = store_named(&env.mongo_uri, "reference").await;
    let mut hr = handler_for(&env, reference.clone()).await;
    hand(&mut hr, x, &ex[..2]).await;
    hand(&mut hr, x, &ex[2..3]).await;
    let outcomes = per_event(&mut hr, &msgs).await;
    assert_eq!(outcomes, batch.outcomes);
    assert_eq!(
        held(&env.store, x, true).await,
        held(&reference, x, true).await
    );
}

#[tokio::test]
async fn a_failing_child_writes_no_account() {
    let mut env = start().await;
    at(&env.client, "2027-01-04T10:00").await;
    let x = open_account(&mut env).await;
    let y = open_account(&mut env).await;
    for a in [x, y] {
        post(&mut env, a, Kind::Deposit, dec!(100), "2027-01-04").await;
        post(&mut env, a, Kind::Deposit, dec!(5), "2027-01-04").await;
    }
    let (ex, ey) = (outbox(&env.client, x).await, outbox(&env.client, y).await);
    hand(&mut env.handler, x, &ex[..1]).await;
    let x_before = env.store.account(x).await.unwrap().unwrap();
    let msgs = round_robin(&[(x, &ex[1..]), (y, &ey)]);

    let database = db(&env.mongo_uri, "readstore").await;
    fail_postings(&database).await;
    let mut hb = handler_for(&env, env.store.clone()).await;
    let err = hb.handle_batch(&msgs, t0()).await.unwrap_err();
    assert!(matches!(err, Error::Data(_)), "{err:?}");
    assert_eq!(env.store.account(x).await.unwrap(), Some(x_before));
    assert_eq!(env.store.account(y).await.unwrap(), None);
    assert_eq!(hb.counts(), Counts::default());
    allow_postings(&database).await;
}

#[tokio::test]
async fn a_crash_between_children_and_accounts_replays_to_a_clean_runs_state() {
    let mut env = start().await;
    at(&env.client, "2027-01-04T10:00").await;
    let x = open_account(&mut env).await;
    let y = open_account(&mut env).await;
    for a in [x, y] {
        post(&mut env, a, Kind::Deposit, dec!(1000), "2027-01-04").await;
        post(&mut env, a, Kind::Withdrawal, dec!(5000), "2027-01-04").await;
    }
    for d in ["2027-01-05", "2027-01-06", "2027-01-07"] {
        at(&env.client, &format!("{d}T00:10")).await;
        sweep(&mut env, x).await;
        sweep(&mut env, y).await;
    }
    let (ex, ey) = (outbox(&env.client, x).await, outbox(&env.client, y).await);
    let msgs = round_robin(&[(x, &ex), (y, &ey)]);

    // the crash: the future dropped once the children are written, before any account
    let p = pause();
    let mut crashing = handler_for(&env, env.store.clone()).await;
    crashing.pause_before_accounts = Some(p.clone());
    let task = {
        let msgs = msgs.clone();
        tokio::spawn(async move { crashing.handle_batch(&msgs, t0()).await.map(|b| b.handled) })
    };
    p.reached.notified().await;
    assert!(!env.store.postings(x).await.unwrap().is_empty());
    assert_eq!(env.store.rejections(y).await.unwrap().len(), 1);
    assert_eq!(env.store.account(x).await.unwrap(), None);
    assert_eq!(env.store.account(y).await.unwrap(), None);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());

    // the replay, by a fresh handler
    let mut replaying = handler_for(&env, env.store.clone()).await;
    let replay = replaying.handle_batch(&msgs, t0()).await.unwrap();

    // a clean run on a store of its own
    let clean_store = store_named(&env.mongo_uri, "clean").await;
    let mut clean_handler = handler_for(&env, clean_store.clone()).await;
    let clean = clean_handler.handle_batch(&msgs, t0()).await.unwrap();

    assert_eq!(replay, clean);
    assert_eq!(replaying.counts(), clean_handler.counts());
    for id in [x, y] {
        let got = held(&env.store, id, false).await;
        assert!(got.doc.is_some());
        assert_eq!(got, held(&clean_store, id, false).await, "account {id}");
    }
}
