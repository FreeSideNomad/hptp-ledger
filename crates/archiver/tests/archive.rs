//! The archiver against Kafka and MinIO in containers. Each test has its own Kafka and MinIO;
//! at most two tests run at once, to spare Docker.
use archiver::archive::{self, ArchiveError, TOPIC};
use archiver::config::Config;
use archiver::event::Row;
use archiver::testing::{self, Minio, minio};
use archiver::{connect, file};
use futures::TryStreamExt;
use jiff::Timestamp;
use object_store::ObjectStore;
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::sync::{Semaphore, SemaphorePermit, oneshot};
use tokio::task::JoinHandle;

const PARTITIONS: i32 = 3;
static SLOTS: Semaphore = Semaphore::const_new(2);

struct Env {
    brokers: String,
    store: Arc<dyn ObjectStore>,
    minio: Minio,
    _kafka: ContainerAsync<GenericImage>,
    _slot: SemaphorePermit<'static>,
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Kafka in KRaft mode, advertising the host port, which is chosen before it starts.
async fn kafka() -> (ContainerAsync<GenericImage>, String) {
    for attempt in 1..=3 {
        let port = free_port();
        let k = GenericImage::new("apache/kafka-native", "3.8.0")
            .with_wait_for(WaitFor::message_on_stdout("Kafka Server started"))
            .with_env_var("KAFKA_NODE_ID", "1")
            .with_env_var("KAFKA_PROCESS_ROLES", "broker,controller")
            .with_env_var(
                "KAFKA_LISTENERS",
                "HOST://0.0.0.0:9092,CONTROLLER://0.0.0.0:9094",
            )
            .with_env_var(
                "KAFKA_ADVERTISED_LISTENERS",
                format!("HOST://127.0.0.1:{port}"),
            )
            .with_env_var(
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                "HOST:PLAINTEXT,CONTROLLER:PLAINTEXT",
            )
            .with_env_var("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
            .with_env_var("KAFKA_INTER_BROKER_LISTENER_NAME", "HOST")
            .with_env_var("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9094")
            .with_env_var("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
            .with_mapped_port(port, 9092.tcp())
            .start()
            .await;
        match k {
            Ok(k) => return (k, format!("127.0.0.1:{port}")),
            Err(e) if attempt < 3 => eprintln!("Kafka did not start ({e}); trying again"),
            Err(e) => panic!("Kafka did not start: {e}"),
        }
    }
    unreachable!()
}

/// Kafka with `events` (3 partitions, timestamps set by the producer and never deleted, so
/// the tests' fixed instants stay whatever day they run), and MinIO with a bucket.
async fn env() -> Env {
    let slot = SLOTS.acquire().await.unwrap();
    let ((kafka, brokers), minio) = tokio::join!(kafka(), minio("archive"));
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .unwrap();
    let topic = NewTopic::new(TOPIC, PARTITIONS, TopicReplication::Fixed(1))
        .set("message.timestamp.type", "CreateTime")
        .set("retention.ms", "-1");
    for r in admin
        .create_topics(&[topic], &AdminOptions::new())
        .await
        .unwrap()
    {
        r.unwrap();
    }
    let config = config(&brokers, &minio, "archiver", 1, 1);
    let store = connect::store(&config, minio.builder()).unwrap();
    Env {
        brokers,
        store,
        minio,
        _kafka: kafka,
        _slot: slot,
    }
}

fn config(brokers: &str, minio: &Minio, group: &str, max_events: usize, max_age: u64) -> Config {
    Config {
        brokers: brokers.into(),
        group: group.into(),
        bucket: minio.bucket.clone(),
        endpoint: Some(minio.endpoint.clone()),
        max_events,
        max_age: Duration::from_secs(max_age),
        metrics_addr: None,
    }
}

impl Env {
    fn config(&self, group: &str, max_events: usize, max_age: u64) -> Config {
        config(&self.brokers, &self.minio, group, max_events, max_age)
    }

    /// `n` events of the account `100 + partition` on `partition`, the first at `at` and each
    /// a millisecond later; returns their bytes.
    async fn produce(&self, partition: i32, n: usize, at: &str) -> Vec<String> {
        let at: Timestamp = at.parse().unwrap();
        let account = 100 + i64::from(partition);
        let mut e = ledger::events::AccountEvents::new(account, 1, 0, None, at);
        for _ in 0..n {
            e.account_opened(
                "savings",
                1,
                "2027-01-04".parse().unwrap(),
                uuid::Uuid::nil(),
            );
        }
        let values: Vec<String> = e.rows.into_iter().map(|r| r.payload).collect();
        for (i, v) in values.iter().enumerate() {
            self.send(partition, v, at.as_millisecond() + i as i64)
                .await;
        }
        values
    }

    async fn send(&self, partition: i32, value: &str, at_ms: i64) {
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .create()
            .unwrap();
        let key = (100 + partition).to_string();
        // the stamps Debezium adds, in the form it renders (an RFC 3339 string, PROVISIONAL until
        // `cdc/tests/debezium.rs` has run), a command's 2 ms and 1 ms before the message's time
        let stamp = |before_ms: i64| {
            Timestamp::from_millisecond(at_ms - before_ms)
                .unwrap()
                .to_string()
        };
        let (accepted, handled) = (stamp(2), stamp(1));
        let headers = OwnedHeaders::new()
            .insert(Header {
                key: stages::ACCEPTED_AT_HEADER,
                value: Some(accepted.as_bytes()),
            })
            .insert(Header {
                key: stages::HANDLED_AT_HEADER,
                value: Some(handled.as_bytes()),
            });
        producer
            .send(
                FutureRecord::to(TOPIC)
                    .partition(partition)
                    .key(&key)
                    .payload(value)
                    .headers(headers)
                    .timestamp(at_ms),
                Duration::from_secs(10),
            )
            .await
            .map_err(|(e, _)| e)
            .unwrap();
    }

    /// Run the archiver until stopped.
    fn spawn(&self, config: Config) -> Running {
        let (stop, stopped) = oneshot::channel::<()>();
        let store = self.store.clone();
        let task = tokio::spawn(async move {
            let consumer = connect::consumer(&config).unwrap();
            archive::run(&config, &consumer, store.as_ref(), async {
                let _ = stopped.await;
            })
            .await
        });
        Running { stop, task }
    }

    async fn committed(&self, group: &str) -> Vec<Option<i64>> {
        testing::committed(&self.brokers, group).await
    }

    async fn high_watermarks(&self) -> Vec<i64> {
        testing::high_watermarks(&self.brokers).await
    }

    async fn set_offset(&self, group: &str, partition: i32, offset: i64) {
        testing::set_offset(&self.brokers, group, partition, offset).await
    }

    async fn files(&self) -> BTreeMap<String, (Timestamp, Vec<Row>)> {
        testing::files(self.store.as_ref()).await
    }
}

struct Running {
    stop: oneshot::Sender<()>,
    task: JoinHandle<Result<(), ArchiveError>>,
}

impl Running {
    async fn stop(self) -> Result<(), ArchiveError> {
        let _ = self.stop.send(());
        finished(self.task).await
    }

    async fn finished(self) -> Result<(), ArchiveError> {
        finished(self.task).await
    }
}

async fn finished(task: JoinHandle<Result<(), ArchiveError>>) -> Result<(), ArchiveError> {
    {
        tokio::time::timeout(Duration::from_secs(60), task)
            .await
            .expect("the archiver stops within 60 s")
            .unwrap()
    }
}

/// Poll `check` every 200 ms for up to 60 s.
async fn eventually<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    for _ in 0..300 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("not within 60 s: {what}");
}

/// The value of the unlabelled counter `name` in rendered Prometheus text.
fn counter(text: &str, name: &str) -> usize {
    text.lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or_else(|| panic!("no {name} in\n{text}"))
}

/// The `_count` of `family`'s histogram for `stage` in rendered Prometheus text.
fn stage_count(text: &str, family: &str, stage: &str) -> usize {
    let prefix = format!("{family}_count{{stage=\"{stage}\"}} ");
    text.lines()
        .find_map(|l| l.strip_prefix(&prefix)?.parse().ok())
        .unwrap_or(0)
}

fn offsets(rows: &[Row]) -> Vec<i64> {
    rows.iter().map(|r| r.kafka_offset).collect()
}

#[tokio::test]
async fn every_message_is_archived_once_and_committed_after_its_file() {
    let env = env().await;
    // This test's thread only: the archiver's task runs on it (a current-thread runtime).
    let (recorder, metrics) = telemetry::recorder(&[]);
    let _recording = ::metrics::set_default_local_recorder(&recorder);
    let mut sent = BTreeMap::new();
    for p in 0..PARTITIONS {
        sent.insert(p, env.produce(p, 10, "2027-01-04T15:00:00Z").await);
    }
    let run = env.spawn(env.config("archiver", 4, 1));
    let high = env.high_watermarks().await;
    assert_eq!(high, vec![10, 10, 10]);
    eventually("every partition is committed to its end", || async {
        env.committed("archiver").await == high.iter().map(|&h| Some(h)).collect::<Vec<_>>()
    })
    .await;
    run.stop().await.unwrap();

    let files = env.files().await;
    let stored: Vec<_> = env.store.list(None).try_collect().await.unwrap();
    let stored_bytes: usize = stored.iter().map(|m| m.size as usize).sum();
    let text = metrics.render();
    assert_eq!(counter(&text, "hptp_archiver_objects_total"), files.len());
    assert_eq!(counter(&text, "hptp_archiver_bytes_total"), stored_bytes);
    // profiling: every event was stamped, so every event has its five legs; each batch has its
    // three stages; the events counter counts every event archived
    assert_eq!(counter(&text, "hptp_archiver_events_total"), 30, "{text}");
    for leg in [
        "queue_wait",
        "ledger_to_kafka",
        "kafka_to_consumer",
        "receive_to_durable",
        "accept_to_applied",
    ] {
        assert_eq!(
            stage_count(&text, "hptp_event_stage_seconds", leg),
            30,
            "{leg}\n{text}"
        );
    }
    for stage in ["batch_open", "put", "commit"] {
        assert_eq!(
            stage_count(&text, "hptp_archiver_stage_seconds", stage),
            files.len(),
            "{stage}\n{text}"
        );
        assert!(
            text.contains(&format!(
                "hptp_archiver_stage_seconds_bucket{{stage=\"{stage}\""
            )),
            "{stage} is not a histogram in\n{text}"
        );
    }
    assert!(telemetry::unexpected_label_values(&text).is_empty());
    let mut archived: BTreeMap<i32, Vec<&Row>> = BTreeMap::new();
    for (path, (_, rows)) in &files {
        let (first, last) = (rows[0].kafka_offset, rows[rows.len() - 1].kafka_offset);
        assert_eq!(
            path,
            file::path(rows[0].arrival_date(), rows[0].kafka_partition, first, last).as_ref()
        );
        assert!(rows.len() <= 4);
        for r in rows {
            archived.entry(r.kafka_partition).or_default().push(r);
        }
    }
    for p in 0..PARTITIONS {
        let mut rows = archived.remove(&p).unwrap();
        rows.sort_by_key(|r| r.kafka_offset);
        assert_eq!(
            rows.iter().map(|r| r.kafka_offset).collect::<Vec<_>>(),
            (0..10).collect::<Vec<_>>()
        );
        let payloads: Vec<&str> = rows.iter().map(|r| r.payload.as_str()).collect();
        assert_eq!(payloads, sent[&p]);
    }
}

#[tokio::test]
async fn a_midnight_arrival_starts_a_new_file_under_the_next_date() {
    let env = env().await;
    let before = env.produce(0, 1, "2027-01-04T23:59:58Z").await;
    let mut e = ledger::events::AccountEvents::new(
        100,
        1,
        1,
        Some(ledger::events::hash(before[0].as_bytes())),
        "2027-01-05T00:00:02Z".parse().unwrap(),
    );
    e.account_opened(
        "savings",
        1,
        "2027-01-05".parse().unwrap(),
        uuid::Uuid::nil(),
    );
    let at: Timestamp = "2027-01-05T00:00:02Z".parse().unwrap();
    env.send(0, &e.rows[0].payload, at.as_millisecond()).await;

    let run = env.spawn(env.config("archiver", 100, 1));
    eventually("both messages are committed", || async {
        env.committed("archiver").await[0] == Some(2)
    })
    .await;
    run.stop().await.unwrap();
    let paths: Vec<String> = env.files().await.into_keys().collect();
    assert_eq!(
        paths,
        vec![
            file::path("2027-01-04".parse().unwrap(), 0, 0, 0).to_string(),
            file::path("2027-01-05".parse().unwrap(), 0, 1, 1).to_string(),
        ]
    );
}

#[tokio::test]
async fn a_restart_before_the_commit_writes_the_same_file_again() {
    let env = env().await;
    env.produce(0, 8, "2027-01-04T15:00:00Z").await;
    let run = env.spawn(env.config("archiver", 4, 3600));
    eventually("8 messages are committed", || async {
        env.committed("archiver").await[0] == Some(8)
    })
    .await;
    run.stop().await.unwrap();
    let first = env.files().await;
    assert_eq!(first.len(), 2);

    // as if the archiver had crashed after each PUT and before its commit
    env.set_offset("archiver", 0, 0).await;
    let run = env.spawn(env.config("archiver", 4, 3600));
    eventually("both files are written again", || async {
        let again = env.files().await;
        again.len() == 2
            && again
                .iter()
                .all(|(path, (modified, _))| *modified > first[path].0)
    })
    .await;
    eventually("8 messages are committed again", || async {
        env.committed("archiver").await[0] == Some(8)
    })
    .await;
    run.stop().await.unwrap();
    let again = env.files().await;
    assert_eq!(
        again.keys().collect::<Vec<_>>(),
        first.keys().collect::<Vec<_>>()
    );
    for (path, (_, rows)) in &again {
        assert_eq!(rows, &first[path].1);
    }
}

#[tokio::test]
async fn a_first_start_commits_every_partition() {
    let env = env().await;
    env.produce(0, 1, "2027-01-04T15:00:00Z").await;
    let run = env.spawn(env.config("archiver", 1, 3600));
    eventually("every partition has a commit", || async {
        env.committed("archiver").await == vec![Some(1), Some(0), Some(0)]
    })
    .await;
    run.stop().await.unwrap();
    assert_eq!(env.files().await.len(), 1);

    // a group whose commits expired, while the archive has files
    let run = env.spawn(env.config("expired", 1, 3600));
    match run.finished().await {
        Err(ArchiveError::NoOffset { .. }) => {}
        other => panic!("{other:?}"),
    }
    assert_eq!(env.committed("expired").await, vec![None, None, None]);
}

#[tokio::test]
async fn stopping_drops_the_open_batch_and_the_next_run_archives_it() {
    let env = env().await;
    env.produce(0, 6, "2027-01-04T15:00:00Z").await;
    let run = env.spawn(env.config("archiver", 4, 3600));
    eventually("the first file is committed", || async {
        env.committed("archiver").await[0] == Some(4)
    })
    .await;
    run.stop().await.unwrap();
    assert_eq!(env.committed("archiver").await[0], Some(4));
    assert_eq!(env.files().await.len(), 1);

    let run = env.spawn(env.config("archiver", 4, 1));
    eventually("the last two are committed", || async {
        env.committed("archiver").await[0] == Some(6)
    })
    .await;
    run.stop().await.unwrap();
    let files = env.files().await;
    let all: Vec<Vec<i64>> = files.values().map(|(_, rows)| offsets(rows)).collect();
    assert_eq!(all, vec![vec![0, 1, 2, 3], vec![4, 5]]);
}

#[tokio::test]
async fn a_quiet_partition_is_written_after_max_age() {
    let env = env().await;
    env.produce(1, 2, "2027-01-04T15:00:00Z").await;
    let run = env.spawn(env.config("archiver", 100, 1));
    eventually("the partition is committed", || async {
        env.committed("archiver").await[1] == Some(2)
    })
    .await;
    run.stop().await.unwrap();
    let files = env.files().await;
    assert_eq!(files.len(), 1);
    assert_eq!(offsets(&files.values().next().unwrap().1), vec![0, 1]);
}

#[tokio::test]
async fn a_message_that_is_not_an_account_event_stops_the_archiver() {
    let env = env().await;
    env.produce(2, 3, "2027-01-04T15:00:00Z").await;
    let at: Timestamp = "2027-01-04T15:00:01Z".parse().unwrap();
    env.send(2, "{}", at.as_millisecond()).await;
    let run = env.spawn(env.config("archiver", 1, 3600));
    match run.finished().await {
        Err(ArchiveError::Malformed {
            partition: 2,
            offset: 3,
            ..
        }) => {}
        other => panic!("{other:?}"),
    }
    assert_eq!(env.committed("archiver").await[2], Some(3));
    assert_eq!(env.files().await.len(), 3);
}
