//! The Kafka loop. The read store started before `events` exists (Debezium creates it with
//! the first event) reads the topic once it is created, not at librdkafka's next metadata
//! refresh (5 minutes by default), and a stop while it waits ends it. It reads in batches and
//! commits each partition to its end; a batch cut short by its second repair leaves the rest
//! to the next batch, uncommitted. PostgreSQL, MongoDB and Kafka in containers.
mod support;

use ledger::commands::Kind;
use readstore::config::Config;
use readstore::handler::{Batch, Handler, Msg};
use rust_decimal_macros::dec;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use support::Env;
use tokio::sync::watch;

const TOPIC: &str = "events";
/// Well under librdkafka's 300 s metadata refresh.
const PROMPTLY: Duration = Duration::from_secs(30);
/// How long the topic is missing: past `topic.metadata.propagation.max.ms` (30 s), after which
/// librdkafka marks a subscribed topic missing and looks again only at its next refresh.
const MISSING: Duration = Duration::from_secs(40);
/// The partitions `support::create_topic` makes.
const PARTITIONS: i32 = 3;
/// How long a loop may take to read a few dozen events.
const READ_ALL: Duration = Duration::from_secs(60);

fn config(env: &support::Env, brokers: &str, group: &str, batch: usize) -> Config {
    Config {
        brokers: brokers.into(),
        topic: TOPIC.into(),
        group_id: group.into(),
        mongodb_uri: env.mongo_uri.clone(),
        mongodb_database: "readstore".into(),
        ledger_repair_url: env.repair_url.clone(),
        product_path: String::new(),
        metrics_addr: None,
        batch,
    }
}

#[tokio::test]
async fn the_read_store_waits_for_the_topic() {
    let mut env = support::start().await;
    let (_kafka, brokers) = support::kafka().await;
    support::at(&env.client, "2027-01-04T10:00").await;
    let account = support::open_account(&mut env).await;
    let opened = support::outbox(&env.client, account).await.remove(0);

    // a stop while it waits for the topic ends it
    let config_stopped = config(&env, &brokers, "stopped", readstore::config::DEFAULT_BATCH);
    let mut handler = readstore::handler::Handler::new(
        env.store.clone(),
        &env.repair_url,
        env.rt.product().clone(),
    )
    .await
    .unwrap();
    let (stop, stopped) = watch::channel(false);
    let waiting = tokio::spawn(async move {
        readstore::consumer::run(&mut handler, &config_stopped, stopped).await
    });
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(
        !waiting.is_finished(),
        "it ran out before the topic existed"
    );
    stop.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .expect("a stop while waiting for the topic ends it")
        .unwrap()
        .unwrap();

    // started before the topic exists, it reads the topic's first event promptly
    let config = config(
        &env,
        &brokers,
        "readstore",
        readstore::config::DEFAULT_BATCH,
    );
    let mut handler = env.handler;
    let (stop, stopped) = watch::channel(false);
    let running =
        tokio::spawn(async move { readstore::consumer::run(&mut handler, &config, stopped).await });
    tokio::time::sleep(MISSING).await;
    support::create_topic(&brokers, TOPIC).await;
    support::produce(&brokers, TOPIC, &account.to_string(), &opened).await;
    let produced = Instant::now();
    while env.store.account(account).await.unwrap().is_none() {
        assert!(
            produced.elapsed() < PROMPTLY,
            "the event was not read within {PROMPTLY:?} of the topic's creation"
        );
        assert!(!running.is_finished(), "the read store stopped");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    stop.send(true).unwrap();
    running.await.unwrap().unwrap();
}

/// Each account's last event version.
fn last_version(events: &[Vec<u8>]) -> i64 {
    completeness::Event::parse(events.last().unwrap())
        .unwrap()
        .version
}

/// Wait until every account in `last` is stored at its version, while `running` runs.
async fn until_read<T>(env: &Env, last: &[(i64, i64)], running: &tokio::task::JoinHandle<T>) {
    let started = Instant::now();
    loop {
        let mut all = true;
        for (a, v) in last {
            let stored = env.store.account(*a).await.unwrap();
            all &= stored.is_some_and(|d| d.progress.last == *v);
        }
        if all {
            return;
        }
        assert!(started.elapsed() < READ_ALL, "not read within {READ_ALL:?}");
        assert!(!running.is_finished(), "the read store stopped");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Run the loop on its own task until `stop`, handing the handler back.
fn spawn(
    mut handler: Handler,
    config: Config,
    stopped: watch::Receiver<bool>,
    after_batch: impl FnMut(&[Msg], &Batch) -> bool + Send + 'static,
) -> tokio::task::JoinHandle<Handler> {
    tokio::spawn(async move {
        readstore::consumer::run_with(&mut handler, &config, stopped, after_batch)
            .await
            .unwrap();
        handler
    })
}

#[tokio::test]
async fn the_loop_reads_in_batches_and_commits_each_partition_to_its_end() {
    let mut env = support::start().await;
    let (_kafka, brokers) = support::kafka().await;
    support::at(&env.client, "2027-01-04T10:00").await;
    let ids = [
        support::open_account(&mut env).await,
        support::open_account(&mut env).await,
    ];
    let mut events = [Vec::new(), Vec::new()];
    for turn in 0.. {
        events = [
            support::outbox(&env.client, ids[0]).await,
            support::outbox(&env.client, ids[1]).await,
        ];
        if events[0].len() + events[1].len() >= 30 {
            break;
        }
        support::post(
            &mut env,
            ids[turn % 2],
            Kind::Deposit,
            dec!(5),
            "2027-01-04",
        )
        .await;
    }
    let n = events[0].len() + events[1].len();
    // the accounts' events interleaved, each on its key's partition
    let mut stream = Vec::new();
    for i in 0..events[0].len().max(events[1].len()) {
        for (a, e) in ids.iter().zip(&events) {
            if let Some(e) = e.get(i) {
                stream.push((a.to_string(), e.clone()));
            }
        }
    }
    support::create_topic(&brokers, TOPIC).await;
    support::produce_all(&brokers, TOPIC, None, &stream).await;

    let config = config(&env, &brokers, "batches", 4);
    let lengths = Arc::new(Mutex::new(Vec::new()));
    // every batch's length
    let seen = lengths.clone();
    let (stop, stopped) = watch::channel(false);
    let handler = support::handler_for(&env, env.store.clone()).await;
    let running = spawn(handler, config, stopped, move |msgs, _| {
        seen.lock().unwrap().push(msgs.len());
        false
    });
    let last = [
        (ids[0], last_version(&events[0])),
        (ids[1], last_version(&events[1])),
    ];
    until_read(&env, &last, &running).await;
    stop.send(true).unwrap();
    let handler = running.await.unwrap();

    let lengths = lengths.lock().unwrap().clone();
    assert!(
        lengths.iter().all(|l| *l <= 4),
        "a batch over READSTORE_BATCH: {lengths:?}"
    );
    assert!(
        lengths.iter().any(|l| *l > 1),
        "no batch held more than one message: {lengths:?}"
    );
    assert_eq!(handler.counts().applied, n as u64);
    let (committed, ends) = (
        support::committed(&brokers, "batches", TOPIC, PARTITIONS),
        support::ends(&brokers, TOPIC, PARTITIONS),
    );
    assert_eq!(ends.iter().sum::<i64>(), n as i64);
    for p in 0..PARTITIONS as usize {
        if ends[p] > 0 {
            assert_eq!(committed[p], Some(ends[p]), "partition {p}");
        } else {
            assert_eq!(committed[p], None, "partition {p}");
        }
    }
}

/// The carry-over tests' stream, all on partition 0: two accounts' events, x's then y's, with a
/// malformed event of x (each repaired at once from the ledger) before each of y's first three,
/// so that the second repair ends a batch with y's events after it left over. Returns x, y,
/// their events, and the stream.
async fn carry_stream(env: &mut Env, brokers: &str) -> CarryStream {
    support::at(&env.client, "2027-01-04T10:00").await;
    let x = support::open_account(env).await;
    let y = support::open_account(env).await;
    support::post(env, x, Kind::Deposit, dec!(10), "2027-01-04").await;
    for _ in 0..3 {
        support::post(env, y, Kind::Deposit, dec!(7), "2027-01-04").await;
    }
    let (ex, ey) = (
        support::outbox(&env.client, x).await,
        support::outbox(&env.client, y).await,
    );
    let bad = b"{ not json".to_vec();
    let mut stream: Vec<(String, Vec<u8>)> =
        ex.iter().map(|e| (x.to_string(), e.clone())).collect();
    for (i, e) in ey.iter().enumerate() {
        if i < 3 {
            stream.push((x.to_string(), bad.clone()));
        }
        stream.push((y.to_string(), e.clone()));
    }
    support::create_topic(brokers, TOPIC).await;
    support::produce_all(brokers, TOPIC, Some(0), &stream).await;
    CarryStream {
        x,
        y,
        ex,
        ey,
        stream,
    }
}

struct CarryStream {
    x: i64,
    y: i64,
    ex: Vec<Vec<u8>>,
    ey: Vec<Vec<u8>>,
    stream: Vec<(String, Vec<u8>)>,
}

/// Why a carry-over test saw no batch cut short.
const NOT_CUT: &str = "no batch was cut short by its second repair: the gather probably split \
     the stream, so that no one batch held both repairs";

#[tokio::test]
async fn a_batch_cut_short_by_its_second_repair_leaves_the_rest_uncommitted() {
    let mut env = support::start().await;
    let (_kafka, brokers) = support::kafka().await;
    let CarryStream {
        x,
        y,
        ex,
        ey,
        stream,
    } = carry_stream(&mut env, &brokers).await;

    // the first run stops right after the first batch with a remainder
    let config = config(&env, &brokers, "carry", 50);
    let rest = Arc::new(Mutex::new(None));
    let record = rest.clone();
    let (_stop, stopped) = watch::channel(false);
    tokio::time::timeout(
        READ_ALL,
        readstore::consumer::run_with(&mut env.handler, &config, stopped, move |msgs, b| {
            if b.handled == msgs.len() {
                return false;
            }
            let m = &msgs[b.handled];
            *record.lock().unwrap() = Some((m.partition, m.offset));
            true
        }),
    )
    .await
    .unwrap_or_else(|_| panic!("{NOT_CUT} within {READ_ALL:?}"))
    .unwrap();
    let (p, first) = rest.lock().unwrap().expect(NOT_CUT);
    assert_eq!(p, 0);
    let committed = support::committed(&brokers, "carry", TOPIC, PARTITIONS);
    assert!(
        committed[0].is_some_and(|c| c <= first),
        "committed {committed:?}, the rest from {first}"
    );
    let before = env.handler.counts();
    assert_eq!(before.repairs, 2);

    // a restart reads the rest, once
    let (stop, stopped) = watch::channel(false);
    let handler = support::handler_for(&env, env.store.clone()).await;
    let running = spawn(handler, config, stopped, |_, _| false);
    until_read(
        &env,
        &[(x, last_version(&ex)), (y, last_version(&ey))],
        &running,
    )
    .await;
    stop.send(true).unwrap();
    let after = running.await.unwrap().counts();
    assert_eq!(before.applied + after.applied, (ex.len() + ey.len()) as u64);
    assert_eq!(before.duplicates + after.duplicates, 0, "replayed");
    assert_eq!(before.repairs + after.repairs, 3);
    let (committed, ends) = (
        support::committed(&brokers, "carry", TOPIC, PARTITIONS),
        support::ends(&brokers, TOPIC, PARTITIONS),
    );
    assert_eq!(ends, [stream.len() as i64, 0, 0]);
    assert_eq!(committed, [Some(ends[0]), None, None]);
}

#[tokio::test]
async fn the_loop_drains_a_batch_cut_short_in_the_same_process() {
    let mut env = support::start().await;
    let (_kafka, brokers) = support::kafka().await;
    let CarryStream {
        x,
        y,
        ex,
        ey,
        stream,
    } = carry_stream(&mut env, &brokers).await;

    // each batch's first message, length and handled prefix, in order
    let batches = Arc::new(Mutex::new(Vec::new()));
    let record = batches.clone();
    let config = config(&env, &brokers, "drain", 50);
    let (stop, stopped) = watch::channel(false);
    let handler = support::handler_for(&env, env.store.clone()).await;
    let running = spawn(handler, config, stopped, move |msgs, b| {
        let m = &msgs[0];
        record.lock().unwrap().push((
            (m.partition, m.offset),
            msgs.len(),
            b.handled,
            msgs.get(b.handled).map(|r| (r.partition, r.offset)),
        ));
        false
    });
    until_read(
        &env,
        &[(x, last_version(&ex)), (y, last_version(&ey))],
        &running,
    )
    .await;
    stop.send(true).unwrap();
    let counts = running.await.unwrap().counts();

    let batches = batches.lock().unwrap().clone();
    let cut = batches
        .iter()
        .position(|(_, len, handled, _)| handled < len)
        .unwrap_or_else(|| panic!("{NOT_CUT}: {batches:?}"));
    let rest = batches[cut].3.expect("a cut batch has a rest");
    assert_eq!(rest.0, 0);
    let next = batches
        .get(cut + 1)
        .unwrap_or_else(|| panic!("no batch after the cut: {batches:?}"));
    assert_eq!(
        next.0, rest,
        "the batch after the cut starts at its rest: {batches:?}"
    );
    assert_eq!(counts.applied, (ex.len() + ey.len()) as u64);
    assert_eq!(counts.duplicates, 0, "replayed");
    let (committed, ends) = (
        support::committed(&brokers, "drain", TOPIC, PARTITIONS),
        support::ends(&brokers, TOPIC, PARTITIONS),
    );
    assert_eq!(ends, [stream.len() as i64, 0, 0]);
    assert_eq!(committed, [Some(ends[0]), None, None]);
}
