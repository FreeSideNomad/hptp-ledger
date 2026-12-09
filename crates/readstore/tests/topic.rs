//! The read store started before `events` exists (Debezium creates it with the first event):
//! it reads the topic once it is created, not at librdkafka's next metadata refresh (5 minutes
//! by default), and a stop while it waits ends it. PostgreSQL, MongoDB and Kafka in containers.
mod support;

use readstore::config::Config;
use std::time::{Duration, Instant};
use tokio::sync::watch;

const TOPIC: &str = "events";
/// Well under librdkafka's 300 s metadata refresh.
const PROMPTLY: Duration = Duration::from_secs(30);
/// How long the topic is missing: past `topic.metadata.propagation.max.ms` (30 s), after which
/// librdkafka marks a subscribed topic missing and looks again only at its next refresh.
const MISSING: Duration = Duration::from_secs(40);

fn config(env: &support::Env, brokers: &str, group: &str) -> Config {
    Config {
        brokers: brokers.into(),
        topic: TOPIC.into(),
        group_id: group.into(),
        mongodb_uri: env.mongo_uri.clone(),
        mongodb_database: "readstore".into(),
        ledger_repair_url: env.repair_url.clone(),
        product_path: String::new(),
        metrics_addr: None,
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
    let config_stopped = config(&env, &brokers, "stopped");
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
    let config = config(&env, &brokers, "readstore");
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
