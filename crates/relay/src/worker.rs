//! The relay's loop: take the relay lock, then publish batch after batch while holding it.
use crate::config::Config;
use crate::kafka::{self, Publisher};
use crate::{db, outbox};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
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
/// How often the lock holder's housekeeping deletes old sent rows and logs the backlog.
const HOUSEKEEPING: Duration = Duration::from_secs(60);
/// Old sent rows deleted per statement.
const CLEANUP_BATCH: i64 = 10_000;

#[derive(Debug)]
pub enum Error {
    Db(tokio_postgres::Error),
    Kafka(String),
    /// The synchronous standby does not have what the relay read, within the timeout.
    Standby(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Db(e) => write!(f, "database: {e}"),
            Error::Kafka(e) => write!(f, "kafka: {e}"),
            Error::Standby(e) => write!(f, "standby: {e}"),
        }
    }
}

impl From<tokio_postgres::Error> for Error {
    fn from(e: tokio_postgres::Error) -> Self {
        Error::Db(e)
    }
}

/// One batch: read up to `batch` unsent rows, wait until the synchronous standby has them (for
/// at most the publisher's timeout), publish them, mark them sent once Kafka has acknowledged
/// every one. Returns the rows published. On an error nothing is marked.
pub async fn step(c: &Client, p: &Publisher, batch: i64) -> Result<usize, Error> {
    let rows = outbox::unsent(c, batch).await?;
    if rows.is_empty() {
        return Ok(0);
    }
    if !db::standby_has(c, p.timeout()).await? {
        return Err(Error::Standby(format!(
            "the synchronous standby does not have outbox rows {} to {} after {:?}",
            rows[0].id,
            rows[rows.len() - 1].id,
            p.timeout()
        )));
    }
    p.publish(&rows).await.map_err(Error::Kafka)?;
    outbox::mark_sent(c, &rows).await?;
    Ok(rows.len())
}

/// Run until `stop` turns true or its sender is dropped: wait for the relay lock, then
/// publish while holding it. Whatever ends a tenure (a database error, Kafka failing
/// `MAX_FAILURES` batches in a row) closes the connection, which releases the lock, and the
/// relay competes for it again. A stop ends the tenure at once, whatever it is waiting for:
/// rows not yet marked sent stay unsent and are published again by the next relay.
pub async fn run(config: Config, mut stop: watch::Receiver<bool>) {
    while !stopped(&stop) {
        let mut tenure_stop = stop.clone();
        tokio::select! {
            ended = tenure(&config, &mut tenure_stop) => {
                if let Err(e) = ended {
                    tracing::warn!("relay: {e}");
                }
            }
            _ = until_stopped(&mut stop) => break,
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
    let published = Arc::new(AtomicUsize::new(0));
    // on its own connection and task: it never holds up publishing, and ends with the tenure
    let _housekeeper = Housekeeper::start(config.clone(), published.clone(), stop.clone());
    let mut failures = 0;
    let ended = loop {
        if stopped(stop) {
            break Ok(());
        }
        match step(&c, &publisher, config.batch).await {
            Ok(0) => {
                failures = 0;
                pause(stop, POLL).await;
            }
            Ok(n) => {
                failures = 0;
                published.fetch_add(n, Ordering::Relaxed);
            }
            Err(Error::Kafka(e)) => {
                failures += 1;
                // a new producer publishes the batch again; the old one may still deliver part
                // of it: duplicates, never a gap
                let fresh = Publisher::new(brokers, topic, config.delivery_timeout)?;
                std::mem::replace(&mut publisher, fresh).discard();
                tracing::warn!(
                    producers_made = kafka::producers_made(),
                    "relay: batch failed ({failures} in a row), a new producer goes again: {e}"
                );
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
            Err(Error::Standby(e)) => {
                // the rows stay unsent; the next batch reads them again
                tracing::warn!("relay: {e}");
                pause(stop, RETRY).await;
            }
            Err(e) => break Err(e.to_string()),
        }
    };
    publisher.discard();
    ended
}

/// The task that deletes old sent rows and logs the backlog, every [`HOUSEKEEPING`], on a
/// connection of its own named `hptp-relay housekeeping`. A failure is logged and it tries again
/// at the next round, connecting again if it must. Dropping it ends the task.
struct Housekeeper(tokio::task::JoinHandle<()>);

impl Housekeeper {
    fn start(config: Config, published: Arc<AtomicUsize>, stop: watch::Receiver<bool>) -> Self {
        Housekeeper(tokio::spawn(async move {
            let mut c: Option<Client> = None;
            loop {
                if c.as_ref().is_none_or(|c| c.is_closed()) {
                    c = db::connect_as(&config.database_url, "hptp-relay housekeeping")
                        .await
                        .inspect_err(|e| tracing::warn!("relay: housekeeping: connecting: {e}"))
                        .ok();
                }
                if let Some(c) = &c
                    && let Err(e) = housekeep(c, &config, &published, &stop).await
                {
                    tracing::warn!("relay: housekeeping: {e}");
                }
                tokio::time::sleep(HOUSEKEEPING).await;
            }
        }))
    }
}

impl Drop for Housekeeper {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Delete old sent rows and log what the relay did since the last time.
async fn housekeep(
    c: &Client,
    config: &Config,
    published: &AtomicUsize,
    stop: &watch::Receiver<bool>,
) -> Result<(), tokio_postgres::Error> {
    let deleted = outbox::cleanup(c, config.retention, CLEANUP_BATCH, stop).await?;
    let (unsent, oldest) = outbox::backlog(c).await?;
    tracing::info!(
        published = published.swap(0, Ordering::Relaxed),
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

/// Returns once `stop` turns true or its sender is dropped.
async fn until_stopped(stop: &mut watch::Receiver<bool>) {
    while !stopped(stop) {
        if stop.changed().await.is_err() {
            return;
        }
    }
}

async fn pause(stop: &mut watch::Receiver<bool>, d: Duration) {
    let _ = tokio::time::timeout(d, stop.changed()).await;
}
