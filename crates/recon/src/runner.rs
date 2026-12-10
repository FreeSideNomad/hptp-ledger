//! The runner: every partition of `events` into the core, the ledger reads through the reader,
//! days confirmed against every partition's mark, and the state and outputs to S3.
use crate::check::{Checker, Ours, Source};
use crate::error::ReconError;
use crate::profile::{self, Depth, Pending};
use crate::reader::{self, Answer, Purpose, Read};
use crate::state::{LedgerRead, Recon, Resumed};
use crate::store::{Checkpoint, Store};
use completeness::{REPAIR_PAUSE, REPAIR_READS};
use jiff::Timestamp;
use jiff::civil::Date;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::Message;
use rdkafka::types::RDKafkaErrorCode;
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::sync::watch;
use transaction_rules::AccountType;

const KAFKA_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub struct Config {
    pub brokers: String,
    pub topic: String,
    /// The ledger as the read-only repair role (contract 3).
    pub repair_url: String,
    pub products: Vec<AccountType>,
    /// No day before it is reported: `GL_FIRST_DAY` (see `first_day`).
    pub first_day: Date,
    pub settle_every: Duration,
    /// Plan 6's archive, audited daily (Task 7); `None`: no audit.
    pub archive: Option<std::sync::Arc<dyn object_store::ObjectStore>>,
    /// How long after an arrival day's UTC midnight its audit runs: the archiver's last batch
    /// of the day is written by then.
    pub audit_after: jiff::SignedDuration,
    /// The GL and the read store, each asked on every settle for the reported days it has
    /// not closed (contract 5); none: no checks.
    pub sources: Vec<std::sync::Arc<dyn Source>>,
}

/// `Config::first_day`, read from `GL_FIRST_DAY`, the GL's own setting (contract 5): days
/// before it have no manifest. Required: without it reconciliation would check days the GL
/// never writes.
pub fn first_day(get: impl Fn(&str) -> Option<String>) -> Result<Date, ReconError> {
    let v =
        get("GL_FIRST_DAY").ok_or_else(|| ReconError::Config("GL_FIRST_DAY is not set".into()))?;
    v.parse()
        .map_err(|e| ReconError::Config(format!("GL_FIRST_DAY {v}: {e}")))
}

/// A ready day waiting for its partition marks, then for its reads.
struct DayRead {
    /// Every partition's high watermark when the day became ready.
    marks: BTreeMap<i32, i64>,
    /// The accounts read, once the marks are reached, each with its version applied when its
    /// read was sent.
    requested: Option<BTreeMap<i64, i64>>,
    reads: BTreeMap<i64, LedgerRead>,
    /// When the day became ready (its `day` stage starts here).
    ready_at: Instant,
}

pub struct Runner {
    config: Config,
    store: Store,
    now: Box<dyn Fn() -> Timestamp + Send>,
    pub recon: Recon,
    pub checker: Checker,
    kafka: StreamConsumer,
    partitions: Vec<i32>,
    /// The next offset to read, per partition.
    offsets: BTreeMap<i32, i64>,
    to_reader: UnboundedSender<Read>,
    from_reader: UnboundedReceiver<Answer>,
    repairing: BTreeSet<i64>,
    days: BTreeMap<(i32, Date), DayRead>,
    /// Late arrivals read, each with its version applied when its read was sent.
    late: BTreeMap<(i32, Date, i64), i64>,
    /// After a start with no checkpoint: no late arrival is marked until every partition is
    /// read up to these marks (the accounts read meanwhile were in the reports listed).
    quiet_until: Option<BTreeMap<i32, i64>>,
    /// Reports and late arrivals not saved yet: (path, bytes).
    outbox: Vec<(String, String)>,
    /// The last arrival day whose archive audit is written.
    pub audited: Option<Date>,
    /// Repairs done, messages handled, objects written.
    pub repairs: u64,
    pub handled: u64,
    pub written: Vec<String>,
    /// The reads sent to the reader and not yet taken.
    depth: Depth,
    /// The events and days the next settle makes durable.
    pending: Pending,
}

/// The high watermark librdkafka has cached for `topic`'s `partition` from fetch responses:
/// no broker call, never blocks. `None` while it is unknown (-1001).
fn cached_high(kafka: &StreamConsumer, topic: &str, partition: i32) -> Option<i64> {
    let topic = std::ffi::CString::new(topic).ok()?;
    let (mut low, mut high) = (0i64, -1i64);
    // SAFETY: the consumer owns a live client for the call; `topic` is a NUL-terminated string
    // and `low` and `high` are valid for writes.
    let err = unsafe {
        rdkafka::bindings::rd_kafka_get_watermark_offsets(
            kafka.client().native_ptr(),
            topic.as_ptr(),
            partition,
            &mut low,
            &mut high,
        )
    };
    (err == rdkafka::bindings::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR && high >= 0)
        .then_some(high)
}

fn kafka_err(e: impl std::fmt::Display) -> ReconError {
    ReconError::Kafka(e.to_string())
}

impl Runner {
    /// Load the checkpoint (writing its outbox again), or without one take the reported days
    /// from `reports/`; assign every partition of the topic from the offsets.
    pub async fn start(
        config: Config,
        store: Store,
        now: impl Fn() -> Timestamp + Send + 'static,
    ) -> Result<Runner, ReconError> {
        let kafka: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", &config.brokers)
            .set("group.id", "recon")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "error")
            .create()
            .map_err(kafka_err)?;
        let partitions = partitions(&kafka, &config.topic).await?;
        let mut audited = None;
        let names: Vec<String> = config
            .sources
            .iter()
            .map(|s| s.name().to_string())
            .collect();
        let mut checker = Checker::new(names.clone());
        let (recon, offsets, outbox, quiet) = match store.load().await? {
            Some(cp) => {
                store.write_once(&cp.outbox).await?;
                audited = cp.audited;
                checker = Checker::restore(names, cp.checks);
                let r = Recon::restore(config.products.clone(), config.first_day, cp.state);
                (r, cp.offsets, Vec::new(), false)
            }
            None => {
                let reported = store.reported().await?;
                let quiet = !reported.is_empty();
                let r = Recon::new(config.products.clone(), config.first_day, reported);
                (r, BTreeMap::new(), Vec::new(), quiet)
            }
        };
        let mut tpl = TopicPartitionList::new();
        for p in &partitions {
            let offset = offsets
                .get(p)
                .map_or(Offset::Beginning, |o| Offset::Offset(*o));
            tpl.add_partition_offset(&config.topic, *p, offset)
                .map_err(kafka_err)?;
        }
        kafka.assign(&tpl).map_err(kafka_err)?;
        let depth = Depth::default();
        let (to_reader, from_reader) = reader::spawn(config.repair_url.clone(), depth.clone());
        let mut runner = Runner {
            store,
            now: Box::new(now),
            recon,
            checker,
            kafka,
            partitions,
            offsets,
            to_reader,
            from_reader,
            repairing: BTreeSet::new(),
            days: BTreeMap::new(),
            late: BTreeMap::new(),
            quiet_until: None,
            outbox,
            audited,
            repairs: 0,
            handled: 0,
            written: Vec::new(),
            depth,
            pending: Pending::default(),
            config,
        };
        if quiet {
            runner.quiet_until = Some(runner.marks()?);
            runner.recon.quiet = true;
        }
        Ok(runner)
    }

    /// Every partition's high watermark.
    fn marks(&self) -> Result<BTreeMap<i32, i64>, ReconError> {
        self.partitions
            .iter()
            .map(|p| {
                self.kafka
                    .fetch_watermarks(&self.config.topic, *p, KAFKA_TIMEOUT)
                    .map(|(_, high)| (*p, high))
                    .map_err(kafka_err)
            })
            .collect()
    }

    /// The high watermarks the consumer has cached from fetch responses (no broker call); a
    /// partition whose watermark is not known yet is left out.
    fn cached_marks(&self) -> BTreeMap<i32, i64> {
        self.partitions
            .iter()
            .filter_map(|p| cached_high(&self.kafka, &self.config.topic, *p).map(|h| (*p, h)))
            .collect()
    }

    /// Every partition read up to `marks`.
    fn reached(&self, marks: &BTreeMap<i32, i64>) -> bool {
        marks
            .iter()
            .all(|(p, m)| *m == 0 || self.offsets.get(p).is_some_and(|o| o >= m))
    }

    /// Each partition's next offset to read.
    pub fn offsets(&self) -> &BTreeMap<i32, i64> {
        &self.offsets
    }

    /// The reports and late arrivals built and not saved yet, by path.
    pub fn outbox(&self) -> &[(String, String)] {
        &self.outbox
    }

    /// Read and handle messages, sending reads and taking answers between them, until `until`
    /// holds.
    pub async fn step(&mut self, until: impl Fn(&Runner) -> bool) -> Result<(), ReconError> {
        loop {
            self.service()?;
            if until(self) {
                return Ok(());
            }
            self.poll().await?;
        }
    }

    async fn poll(&mut self) -> Result<(), ReconError> {
        let got = tokio::time::timeout(Duration::from_millis(50), self.kafka.recv()).await;
        let m = match got {
            Err(_) => return Ok(()),
            Ok(Ok(m)) => m,
            Ok(Err(KafkaError::MessageConsumption(
                RDKafkaErrorCode::UnknownTopicOrPartition | RDKafkaErrorCode::AllBrokersDown,
            ))) => return Ok(()),
            Ok(Err(KafkaError::PartitionEOF(_))) => return Ok(()),
            Ok(Err(e)) => return Err(kafka_err(e)),
        };
        let received_us = stages::now_us();
        let stamps = crate::stamps::stamps(&m);
        let key = String::from_utf8_lossy(m.key().unwrap_or_default()).into_owned();
        let seen = m
            .timestamp()
            .to_millis()
            .and_then(|ms| Timestamp::from_millisecond(ms).ok())
            .unwrap_or_else(|| (self.now)());
        let (partition, offset) = (m.partition(), m.offset());
        let value = m.payload().unwrap_or_default().to_vec();
        drop(m);
        let started = Instant::now();
        self.recon.handle(&key, &value, seen);
        profile::stage("handle", started.elapsed());
        metrics::counter!("hptp_recon_events_total").increment(1);
        self.pending.event(stamps, received_us);
        self.handled += 1;
        self.offsets.insert(partition, offset + 1);
        Ok(())
    }

    /// Answers in, repairs and reads out, ready days confirmed and reported.
    fn service(&mut self) -> Result<(), ReconError> {
        let done = self.serve();
        metrics::gauge!("hptp_recon_days_waiting").set(self.days.len() as f64);
        done
    }

    fn serve(&mut self) -> Result<(), ReconError> {
        while let Ok(a) = self.from_reader.try_recv() {
            self.answer(a);
        }
        if let Some(marks) = &self.quiet_until
            && self.reached(marks)
        {
            self.quiet_until = None;
            self.recon.quiet = false;
        }
        let now = (self.now)();
        for id in self.recon.repairs_due(now) {
            if self.repairing.insert(id) {
                let from = self.recon.repair_from();
                self.send(id, from, Purpose::Repair, None, 1);
            }
        }
        let ready: BTreeSet<(i32, Date)> = self.recon.ready().into_iter().collect();
        self.days.retain(|k, _| ready.contains(k));
        for k in &ready {
            if !self.days.contains_key(k) {
                let marks = self.marks()?;
                self.days.insert(
                    *k,
                    DayRead {
                        marks,
                        requested: None,
                        reads: BTreeMap::new(),
                        ready_at: Instant::now(),
                    },
                );
            }
        }
        let keys: Vec<(i32, Date)> = self.days.keys().copied().collect();
        for (t, d) in keys {
            let day = &self.days[&(t, d)];
            if day.requested.is_none() && self.reached(&day.marks) {
                let counted: BTreeMap<i64, i64> = self
                    .recon
                    .counted(t, d)
                    .into_iter()
                    .map(|id| (id, self.recon.applied(id)))
                    .collect();
                for id in counted.keys() {
                    self.send(*id, d, Purpose::Day { transit: t, day: d }, None, 1);
                }
                self.days.get_mut(&(t, d)).expect("held").requested = Some(counted);
            }
            let day = &self.days[&(t, d)];
            if let Some(req) = &day.requested
                && req.keys().all(|id| day.reads.contains_key(id))
            {
                let day = self.days.remove(&(t, d)).expect("held");
                let counted = self.recon.counted(t, d);
                if let Some(report) = self.recon.report(t, d, &day.reads) {
                    let text = String::from_utf8(report.to_bytes()).expect("JSON is UTF-8");
                    self.outbox.push((report.path(), text));
                    self.checker.reported(Ours::of(&report, counted), now);
                    self.pending.day(day.ready_at);
                }
            }
        }
        for (t, d, id) in self.recon.late_due() {
            if let std::collections::btree_map::Entry::Vacant(e) = self.late.entry((t, d, id)) {
                e.insert(self.recon.applied(id));
                self.send(id, d, Purpose::Late { transit: t, day: d }, None, 1);
            }
        }
        Ok(())
    }

    fn send(
        &self,
        account_id: i64,
        from: Date,
        purpose: Purpose,
        not_before: Option<tokio::time::Instant>,
        reads: u32,
    ) {
        let products = self
            .recon
            .products_for(account_id)
            .into_iter()
            .cloned()
            .collect();
        self.depth.up();
        if self
            .to_reader
            .send(Read {
                account_id,
                from,
                products,
                purpose,
                not_before,
                reads,
            })
            .is_err()
        {
            self.depth.down();
        }
    }

    fn answer(&mut self, a: Answer) {
        let Answer { read, result } = a;
        let id = read.account_id;
        let now = (self.now)();
        match read.purpose {
            Purpose::Repair => {
                let resumed = match &result {
                    Ok(s) => self.recon.resumed(id, read.from, s.as_ref(), now),
                    Err(e) => {
                        tracing::error!(account_id = id, "repair read failed: {e}");
                        self.recon.failed_repair(id, now);
                        self.repairing.remove(&id);
                        return;
                    }
                };
                match resumed {
                    Resumed::Done => {
                        self.repairs += 1;
                        self.repairing.remove(&id);
                    }
                    Resumed::Gone => {
                        self.repairing.remove(&id);
                    }
                    Resumed::ReadAgain { from } => {
                        self.send(id, from, Purpose::Repair, None, read.reads + 1);
                    }
                    Resumed::Lagging if read.reads < REPAIR_READS => {
                        let at = tokio::time::Instant::now() + REPAIR_PAUSE;
                        self.send(id, read.from, Purpose::Repair, Some(at), read.reads + 1);
                    }
                    Resumed::Lagging => {
                        tracing::error!(account_id = id, "the ledger never reached the version");
                        self.recon.failed_repair(id, now);
                        self.repairing.remove(&id);
                    }
                }
            }
            Purpose::Day { transit, day } => {
                let Some(d) = self.days.get_mut(&(transit, day)) else {
                    return;
                };
                let Some(sent) = d.requested.as_ref().and_then(|r| r.get(&id)).copied() else {
                    return;
                };
                match result {
                    Ok(snapshot) => {
                        d.reads.insert(id, LedgerRead { sent, snapshot });
                    }
                    Err(e) => {
                        tracing::error!(account_id = id, "day read failed: {e}");
                        self.recon.diverge(id);
                        self.days.remove(&(transit, day));
                    }
                }
            }
            Purpose::Late { transit, day } => {
                let Some(sent) = self.late.remove(&(transit, day, id)) else {
                    return;
                };
                match result {
                    Ok(snapshot) => {
                        let read = LedgerRead { sent, snapshot };
                        let mut arrival = self.recon.late(transit, day, id, &read);
                        arrival.kind = self.checker.late_kind(transit, day).map(str::to_string);
                        let text = String::from_utf8(arrival.to_bytes()).expect("JSON is UTF-8");
                        self.outbox.push((arrival.path(), text));
                    }
                    Err(e) => tracing::error!(account_id = id, "late read failed: {e}"),
                }
            }
        }
    }

    /// Ask each source about the reported days it has not closed, and add a check to the
    /// outbox for each it has; log a source still waiting a day after the report, once a day.
    /// A source that fails is asked again on the next settle.
    async fn check(&mut self) {
        for (t, d, name, counted) in self.checker.waiting() {
            let Some(source) = self.config.sources.iter().find(|s| s.name() == name) else {
                continue;
            };
            let started = Instant::now();
            let answer = source.day(t, d, &counted).await;
            profile::stage("check", started.elapsed());
            match answer {
                Ok(Some(answer)) => self.checker.answered(t, d, &name, answer),
                Ok(None) => {}
                Err(e) => {
                    tracing::error!(transit_id = t, day = %d, source = name, "check read failed: {e}")
                }
            }
        }
        for c in self.checker.due() {
            let text = String::from_utf8(c.to_bytes()).expect("JSON is UTF-8");
            self.outbox.push((c.path(), text));
        }
        for (t, d, name) in self.checker.overdue((self.now)()) {
            tracing::warn!(transit_id = t, day = %d, source = name, "the source has not closed a reported day");
        }
    }

    /// Check the reported days against the sources (Task 6) and audit every arrival day due
    /// (Task 7), then save the checkpoint with the outbox, then write the outbox once and empty
    /// it. An audit is written once: after a crash it is written again with the same bytes.
    pub async fn settle(&mut self) -> Result<(), ReconError> {
        let started = Instant::now();
        self.check().await;
        if let Some(archive) = &self.config.archive {
            let now = (self.now)();
            for d in crate::audit::due(
                self.audited,
                self.config.first_day,
                now,
                self.config.audit_after,
            ) {
                let audit = Instant::now();
                crate::audit::day(archive.as_ref(), &self.store, d).await?;
                profile::stage("audit", audit.elapsed());
                self.audited = Some(d);
            }
        }
        let cp = Checkpoint {
            offsets: self.offsets.clone(),
            state: self.recon.save(),
            outbox: self.outbox.clone(),
            audited: self.audited,
            checks: self.checker.save(),
        };
        let saving = Instant::now();
        self.store.save(&cp).await?;
        profile::stage("checkpoint", saving.elapsed());
        self.store.write_once(&self.outbox).await?;
        self.written
            .extend(self.outbox.drain(..).map(|(path, _)| path));
        profile::stage("settle", started.elapsed());
        // the events' effects are durable now: their legs, and the days' stage
        self.pending.durable(stages::now_us());
        let marks = self.cached_marks();
        if !marks.is_empty() {
            profile::set_lag(&marks, &self.offsets);
        }
        Ok(())
    }

    /// For a deployment: `step`, and `settle` every `settle_every`, settling once more on stop.
    pub async fn run(
        config: Config,
        store: Store,
        mut stop: watch::Receiver<bool>,
    ) -> Result<(), ReconError> {
        let every = config.settle_every;
        let mut r = Runner::start(config, store, Timestamp::now).await?;
        loop {
            let due = tokio::time::Instant::now() + every;
            let stopping = *stop.borrow();
            if !stopping {
                let changed = stop.clone();
                r.step(|_| tokio::time::Instant::now() >= due || *changed.borrow())
                    .await?;
            }
            r.settle().await?;
            if stopping || *stop.borrow_and_update() {
                return Ok(());
            }
        }
    }
}

async fn partitions(kafka: &StreamConsumer, topic: &str) -> Result<Vec<i32>, ReconError> {
    for _ in 0..300 {
        if let Ok(m) = kafka.fetch_metadata(Some(topic), KAFKA_TIMEOUT)
            && let Some(t) = m.topics().first()
            && t.error().is_none()
            && !t.partitions().is_empty()
        {
            return Ok(t.partitions().iter().map(|p| p.id()).collect());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    Err(ReconError::Kafka(format!(
        "topic {topic} has no partitions"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_day_is_the_gls_and_is_required() {
        let set = |v: &'static str| move |k: &str| (k == "GL_FIRST_DAY").then(|| v.to_string());
        assert_eq!(
            first_day(set("2027-01-04")),
            Ok(jiff::civil::date(2027, 1, 4))
        );
        assert!(matches!(first_day(|_| None), Err(ReconError::Config(_))));
        assert!(matches!(
            first_day(set("2027-13-01")),
            Err(ReconError::Config(_))
        ));
    }
}
