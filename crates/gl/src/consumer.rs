//! The consumer loop (plan 8, "The consumer loop", "The catch-up barrier").
use crate::GlError;
use crate::config::Config;
use crate::held::Held;
use crate::rules::Rules;
use crate::state::{Io, LedgerClient, LedgerRead, Outcome, State};
use crate::store;
use jiff::Timestamp;
use jiff::civil::Date;
use object_store::aws::AmazonS3Builder;
use rdkafka::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer as _, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::topic_partition_list::Offset;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use transaction_rules::AccountType;

/// Contract 2's topic.
pub const TOPIC: &str = "events";
/// How long a batch is gathered for, at most.
const GATHER: Duration = Duration::from_millis(100);
/// How long a metadata or watermark request may take.
const WATERMARK_TIMEOUT: Duration = Duration::from_secs(10);

/// The `application_name` of the GL's connections to PostgreSQL (the profiling spec's list).
pub const APPLICATION_NAME: &str = "gl";

/// The settings of a connection named [`APPLICATION_NAME`] to `url`.
pub fn connection(url: &str) -> Result<tokio_postgres::Config, tokio_postgres::Error> {
    let mut config: tokio_postgres::Config = url.parse()?;
    config.application_name(APPLICATION_NAME);
    Ok(config)
}

impl Io<LedgerClient> {
    /// The binary's connections: the GL's database, the ledger as the repair role with the
    /// deployment's product, and S3 (`AWS_*`, `GL_BUCKET`). Both database connections are named
    /// `gl`.
    pub async fn connect(config: &Config) -> Result<Io<LedgerClient>, GlError> {
        let gl = ledger::db::connect_with(&connection(&config.database_url)?).await?;
        let client = ledger::db::connect_with(&connection(&config.ledger_repair_url)?).await?;
        let product = ledger::product::load(&config.product_path)?
            .product()
            .clone();
        let objects = AmazonS3Builder::from_env()
            .with_bucket_name(&config.bucket)
            .build()?;
        Ok(Io {
            gl,
            ledger: LedgerClient { client, product },
            objects: Arc::new(objects),
        })
    }
}

/// The product's types that reach the GL as postings: those the ledger publishes a posting
/// event for (`ledger::events::posting_event_type`). Memo types never post.
pub fn posting_types(product: &AccountType) -> Vec<&str> {
    product
        .transaction_types
        .iter()
        .map(|t| t.name.as_str())
        .filter(|n| ledger::events::posting_event_type(n, false).is_ok())
        .collect()
}

/// A message gathered into the turn's batch.
struct Gathered {
    key: String,
    value: Vec<u8>,
    seen: Timestamp,
    partition: i32,
    offset: i64,
    /// The event's stamps, kept until its batch is stored.
    stamps: stages::EventStamps,
    /// When the message was received, in microseconds since the epoch.
    received_us: i64,
}

/// One turn's work, for logs and tests.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Turn {
    pub outcomes: Vec<Outcome>,
    pub retries: Vec<(i64, Outcome)>,
    pub written: Vec<(i32, Date)>,
}

pub struct Gl {
    pub state: State,
    kafka: StreamConsumer,
    batch: usize,
    /// Per partition at start: the high watermark, and where reading starts.
    targets: Option<HashMap<i32, (i64, i64)>>,
    /// Per partition: the offset after the last message read.
    read_to: HashMap<i32, i64>,
}

/// Migrate, take the lock, load what the store holds, check the rules against the product
/// (addition 3), wait for the topic, then subscribe. `None` if `stop` is set while waiting.
pub async fn start<L: LedgerRead>(
    config: &Config,
    io: &mut Io<L>,
    product: &AccountType,
    stop: &AtomicBool,
) -> Result<Option<Gl>, GlError> {
    store::migrate(&mut io.gl).await?;
    store::lock(&io.gl).await?;
    let held = Held::new(store::load(&io.gl).await?, config.first_day);
    let rules = Rules::load(&config.rules_path)?;
    let first = held
        .transits
        .keys()
        .filter(|t| held.written_through(**t).is_some())
        .map(|t| held.first_unwritten(*t))
        .min()
        .or(config.first_day);
    rules.check(&product.name, &posting_types(product), first)?;

    let mut client = ClientConfig::new();
    // librdkafka's debug contexts, such as cgrp,topic,metadata; off unless set
    if let Some(d) = std::env::var("KAFKA_DEBUG").ok().filter(|d| !d.is_empty()) {
        client.set("debug", d);
    }
    let kafka: StreamConsumer = client
        .set("bootstrap.servers", &config.brokers)
        .set("group.id", &config.group)
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        // if the subscribe still saw the topic without its partitions, the group would get none
        // until the next metadata refresh: 5 minutes by default
        .set("topic.metadata.refresh.interval.ms", "5000")
        .create()?;
    if !topic_exists(&kafka, stop).await {
        return Ok(None);
    }
    kafka.subscribe(&[TOPIC])?;
    tracing::info!(?config, "the GL started");
    Ok(Some(Gl {
        state: State::new(held, rules),
        kafka,
        batch: config.batch,
        targets: None,
        read_to: HashMap::new(),
    }))
}

/// Wait until `TOPIC` exists with a leader for every partition (Debezium creates it with the
/// first event), as the archiver does: a consumer that subscribes before then may find the
/// topic only at librdkafka's next metadata refresh. False if `stop` is set first.
async fn topic_exists(kafka: &StreamConsumer, stop: &AtomicBool) -> bool {
    while !stop.load(Ordering::Relaxed) {
        // short, as the read store's: a stop is noticed between tries
        match kafka.fetch_metadata(Some(TOPIC), Duration::from_secs(5)) {
            Ok(m) => match m.topics().first() {
                Some(t)
                    if t.error().is_none()
                        && !t.partitions().is_empty()
                        && t.partitions()
                            .iter()
                            .all(|p| p.error().is_none() && p.leader() >= 0) =>
                {
                    return true;
                }
                _ => tracing::info!("waiting for the topic {TOPIC}"),
            },
            Err(e) => tracing::warn!(error = %e, "Kafka metadata"),
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    false
}

/// Record `d` under `stage` in `hptp_gl_stage_seconds`.
fn stage(stage: &'static str, d: Duration) {
    stages::record(stages::GL_STAGE, stage, d);
}

/// Record one `write_days` call that took `d`, only when it wrote a day (`written` is what it
/// returned): a call that wrote nothing is a no-op check, and its near-zero samples would hide
/// the day writes in the stage's count and quantiles (final review A, I2).
fn record_write_days<T>(written: &[T], d: Duration) {
    if !written.is_empty() {
        stage("write_days", d);
    }
}

impl Gl {
    /// Whether every partition assigned at start has been read to its high watermark then.
    fn barrier(&mut self) -> Result<bool, GlError> {
        if self.state.barrier_passed() {
            return Ok(true);
        }
        if self.targets.is_none() {
            let assigned = self.kafka.assignment()?;
            if assigned.count() == 0 {
                return Ok(false);
            }
            let committed = self.kafka.committed(WATERMARK_TIMEOUT)?;
            let mut targets = HashMap::new();
            for e in assigned.elements() {
                let p = e.partition();
                let (low, high) = self.kafka.fetch_watermarks(TOPIC, p, WATERMARK_TIMEOUT)?;
                let start = match committed.find_partition(TOPIC, p).map(|c| c.offset()) {
                    Some(Offset::Offset(o)) => o,
                    _ => low,
                };
                targets.insert(p, (high, start));
            }
            tracing::info!(?targets, "the catch-up barrier");
            self.targets = Some(targets);
        }
        let targets = self.targets.as_ref().expect("set above");
        let passed = targets.iter().all(|(p, (high, start))| {
            (*start).max(self.read_to.get(p).copied().unwrap_or(0)) >= *high
        });
        if passed {
            tracing::info!("the backlog is read: days are written from now on");
            self.state.pass_barrier();
        }
        Ok(passed)
    }

    /// One turn: gather a batch, handle it, store it, commit the offsets, write the days now
    /// complete, then repair the accounts due.
    pub async fn turn<L: LedgerRead>(
        &mut self,
        io: &mut Io<L>,
        now: Timestamp,
    ) -> Result<Turn, GlError> {
        let mut out = Turn::default();
        self.state.new_turn();
        let mut batch = Vec::new();
        let began = Instant::now();
        let mut first: Option<Instant> = None;
        let deadline = tokio::time::Instant::now() + GATHER;
        while batch.len() < self.batch {
            let m = match tokio::time::timeout_at(deadline, self.kafka.recv()).await {
                Err(_) => break,
                Ok(Ok(m)) => m,
                // Kafka Connect creates the topic with the first event
                Ok(Err(rdkafka::error::KafkaError::MessageConsumption(
                    rdkafka::types::RDKafkaErrorCode::UnknownTopicOrPartition,
                ))) => continue,
                Ok(Err(e)) => return Err(e.into()),
            };
            let received_us = stages::now_us();
            if first.is_none() {
                let at = Instant::now();
                first = Some(at);
                stage("wait", at - began);
            }
            let seen = m
                .timestamp()
                .to_millis()
                .and_then(|ms| Timestamp::from_millisecond(ms).ok())
                .unwrap_or(now);
            batch.push(Gathered {
                key: String::from_utf8_lossy(m.key().unwrap_or_default()).into_owned(),
                value: m.payload().unwrap_or_default().to_vec(),
                seen,
                partition: m.partition(),
                offset: m.offset(),
                stamps: crate::stamps::stamps(&m),
                received_us,
            });
        }
        // a turn with no event is left out of the histograms
        if let Some(at) = first {
            stage("gather", at.elapsed());
        }
        let applying = Instant::now();
        for g in &batch {
            out.outcomes.push(
                self.state
                    .handle(&mut io.ledger, &g.key, &g.value, g.seen, now)
                    .await?,
            );
            self.read_to.insert(g.partition, g.offset + 1);
        }
        if !batch.is_empty() {
            stage("apply", applying.elapsed());
        }
        // the batch's database statements (`store`, recorded by `store::commit`) are what makes
        // its events durable here
        self.state.commit(&mut io.gl).await?;
        let durable_us = stages::now_us();
        for g in &batch {
            stages::record_durable(&g.stamps, g.received_us, durable_us);
        }
        metrics::counter!("hptp_gl_events_total").increment(batch.len() as u64);
        if !batch.is_empty() {
            let committing = Instant::now();
            self.kafka.commit_consumer_state(CommitMode::Sync)?;
            stage("commit", committing.elapsed());
        }
        self.barrier()?;
        let writing = Instant::now();
        out.written = self.state.write_days(&mut io.gl, &*io.objects).await?;
        record_write_days(&out.written, writing.elapsed());
        out.retries = self.state.repair_due(&mut io.ledger, now).await;
        self.state.commit(&mut io.gl).await?;
        let writing = Instant::now();
        let written = self.state.write_days(&mut io.gl, &*io.objects).await?;
        record_write_days(&written, writing.elapsed());
        out.written.extend(written);
        Ok(out)
    }
}

/// Start, then turn until `stop` is set. `clock` gives `now` for repair retries.
pub async fn run<L: LedgerRead>(
    config: &Config,
    io: &mut Io<L>,
    product: &AccountType,
    clock: impl Fn() -> Timestamp,
    stop: &AtomicBool,
) -> Result<(), GlError> {
    let Some(mut gl) = start(config, io, product, stop).await? else {
        return Ok(());
    };
    while !stop.load(Ordering::Relaxed) {
        gl.turn(io, clock()).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `_count` of `hptp_gl_stage_seconds{stage="write_days"}` in rendered text (0 when absent).
    fn write_days_count(text: &str) -> f64 {
        let prefix = "hptp_gl_stage_seconds_count{stage=\"write_days\"} ";
        text.lines()
            .find_map(|l| l.strip_prefix(prefix)?.parse().ok())
            .unwrap_or(0.0)
    }

    /// Final review A, I2: a busy turn calls `write_days` twice; only a call that wrote a day
    /// is a sample, so a no-op check does not drag the stage's count and quantiles to zero.
    #[test]
    fn write_days_records_a_sample_only_when_the_call_wrote_days() {
        let (rec, handle) = telemetry::recorder(&[]);
        metrics::with_local_recorder(&rec, || {
            record_write_days::<u8>(&[], Duration::from_millis(1));
            record_write_days::<u8>(&[], Duration::from_millis(1));
        });
        assert_eq!(write_days_count(&handle.render()), 0.0);
        metrics::with_local_recorder(&rec, || {
            record_write_days(&[1u8, 2], Duration::from_secs(2));
            record_write_days::<u8>(&[], Duration::from_millis(1));
        });
        let text = handle.render();
        assert_eq!(write_days_count(&text), 1.0, "{text}");
        assert!(
            text.contains("hptp_gl_stage_seconds_sum{stage=\"write_days\"} 2"),
            "{text}"
        );
    }
}
