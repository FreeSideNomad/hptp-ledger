//! The relay's loop: take the relay lock, then publish batch after batch while holding it.
use crate::config::Config;
use crate::kafka::{self, Publisher};
use crate::{db, outbox};
use std::fmt;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio_postgres::Client;

/// The pause after a batch that found nothing to publish.
const POLL: Duration = Duration::from_millis(20);
/// The pause before trying again: the lock, a connection, a failed batch.
const RETRY: Duration = Duration::from_secs(1);
/// Failed batches in a row after which the relay lets go of the lock, so that another relay,
/// perhaps with a working path to Kafka, can take it.
pub const MAX_FAILURES: u32 = 5;
/// How long a relay that let go of the lock waits before competing for it again.
const HANDOVER: Duration = Duration::from_secs(5);
/// How often the lock holder deletes old sent rows and logs the backlog.
const HOUSEKEEPING: Duration = Duration::from_secs(60);
/// Old sent rows deleted per statement.
const CLEANUP_BATCH: i64 = 10_000;

#[derive(Debug)]
pub enum Error {
    Db(tokio_postgres::Error),
    Kafka(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Db(e) => write!(f, "database: {e}"),
            Error::Kafka(e) => write!(f, "kafka: {e}"),
        }
    }
}

impl From<tokio_postgres::Error> for Error {
    fn from(e: tokio_postgres::Error) -> Self {
        Error::Db(e)
    }
}

/// One batch: read up to `batch` unsent rows, publish them, mark them sent once Kafka has
/// acknowledged every one. Returns the rows published. On an error nothing is marked.
pub async fn step(c: &Client, p: &Publisher, batch: i64) -> Result<usize, Error> {
    let rows = outbox::unsent(c, batch).await?;
    if rows.is_empty() {
        return Ok(0);
    }
    p.publish(&rows).await.map_err(Error::Kafka)?;
    outbox::mark_sent(c, &rows).await?;
    Ok(rows.len())
}

/// Run until `stop` turns true or its sender is dropped: wait for the relay lock, then
/// publish while holding it. Whatever ends a tenure (a database error, Kafka failing
/// `MAX_FAILURES` batches in a row) closes the connection, which releases the lock, and the
/// relay competes for it again.
pub async fn run(config: Config, mut stop: watch::Receiver<bool>) {
    while !stopped(&stop) {
        if let Err(e) = tenure(&config, &mut stop).await {
            tracing::warn!("relay: {e}");
        }
        pause(&mut stop, RETRY).await;
    }
}

async fn tenure(config: &Config, stop: &mut watch::Receiver<bool>) -> Result<(), String> {
    let c = db::connect(&config.database_url)
        .await
        .map_err(|e| format!("connecting: {e}"))?;
    loop {
        if stopped(stop) {
            return Ok(());
        }
        if db::try_lock(&c)
            .await
            .map_err(|e| format!("locking: {e}"))?
        {
            break;
        }
        pause(stop, RETRY).await;
    }
    tracing::info!("relay: holding the relay lock");
    let (brokers, topic) = (&config.kafka_brokers, &config.topic);
    if kafka::ensure_topic(brokers, topic, config.partitions, config.delivery_timeout).await? {
        tracing::info!("relay: created topic {topic}");
    }
    let mut publisher = Publisher::new(brokers, topic, config.delivery_timeout)?;
    let (mut failures, mut published) = (0, 0);
    let mut housekeeping: Option<Instant> = None;
    let ended = loop {
        if stopped(stop) {
            break Ok(());
        }
        if housekeeping.is_none_or(|t| t.elapsed() >= HOUSEKEEPING) {
            housekeeping = Some(Instant::now());
            // a failure here is logged and publishing goes on: housekeeping is never a reason
            // to stop publishing
            match housekeep(&c, config, published, stop).await {
                Ok(()) => published = 0,
                Err(e) => tracing::warn!("relay: housekeeping: {e}"),
            }
        }
        match step(&c, &publisher, config.batch).await {
            Ok(0) => {
                failures = 0;
                pause(stop, POLL).await;
            }
            Ok(n) => {
                failures = 0;
                published += n;
            }
            Err(Error::Kafka(e)) => {
                failures += 1;
                tracing::warn!("relay: batch failed ({failures} in a row): {e}");
                // a new producer publishes the batch again; the old one may still deliver part
                // of it: duplicates, never a gap
                let fresh = Publisher::new(brokers, topic, config.delivery_timeout)?;
                std::mem::replace(&mut publisher, fresh).discard();
                if failures >= MAX_FAILURES {
                    publisher.discard();
                    drop(c);
                    pause(stop, HANDOVER).await;
                    return Err(format!(
                        "{MAX_FAILURES} batches failed in a row; let go of the relay lock"
                    ));
                }
                pause(stop, RETRY).await;
            }
            Err(e) => break Err(e.to_string()),
        }
    };
    publisher.discard();
    ended
}

/// Delete old sent rows and log what the relay did since the last time.
async fn housekeep(
    c: &Client,
    config: &Config,
    published: usize,
    stop: &watch::Receiver<bool>,
) -> Result<(), Error> {
    let deleted = outbox::cleanup(c, config.retention, CLEANUP_BATCH, stop).await?;
    let (unsent, oldest) = outbox::backlog(c).await?;
    tracing::info!(
        published,
        deleted,
        unsent, // counted up to outbox::BACKLOG_CAP
        oldest_unsent_secs = oldest.unwrap_or(0.0),
        "relay: housekeeping"
    );
    Ok(())
}

fn stopped(stop: &watch::Receiver<bool>) -> bool {
    *stop.borrow() || stop.has_changed().is_err()
}

async fn pause(stop: &mut watch::Receiver<bool>, d: Duration) {
    let _ = tokio::time::timeout(d, stop.changed()).await;
}
