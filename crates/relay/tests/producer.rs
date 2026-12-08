//! On its own test binary: it counts the producers the process makes.
mod support;

use relay::config::Config;
use relay::kafka;
use std::time::Duration;
use support::{eventually, insert, unsent_ids};
use tokio::sync::watch;

/// After a failed batch the relay publishes with a new producer: the old one may have stopped
/// for good (a gap the brokers refused), or may still be delivering part of the batch.
#[tokio::test]
async fn a_failed_batch_goes_again_with_a_new_producer() {
    let pg = support::start_db().await;
    let k = support::start_kafka().await;
    let config = Config {
        database_url: pg.url.clone(),
        kafka_brokers: k.brokers.clone(),
        topic: "events".into(),
        partitions: 3,
        batch: 3,
        delivery_timeout: Duration::from_secs(1),
        retention: Duration::from_secs(24 * 3600),
    };
    let (_stop, rx) = watch::channel(false);
    let _running = tokio::spawn(relay::worker::run(config, rx));
    insert(&pg.client, 7, 1).await;
    eventually("the relay publishes", || async {
        unsent_ids(&pg.client).await.is_empty()
    })
    .await;
    let made = kafka::producers_made();
    k.container.pause().await.unwrap();
    insert(&pg.client, 7, 2).await;
    eventually("a failed batch makes a new producer", || async {
        kafka::producers_made() > made
    })
    .await;
    k.container.unpause().await.unwrap();
    eventually("the new producer publishes", || async {
        unsent_ids(&pg.client).await.is_empty()
    })
    .await;
}
