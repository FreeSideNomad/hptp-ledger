//! MinIO in a container, and reading back what the archiver did, for this crate's tests and
//! the `cdc` tests (feature `testing`).
use crate::archive::TOPIC;
use crate::event::Row;
use crate::file;
use futures::TryStreamExt;
use jiff::Timestamp;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::error::KafkaResult;
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use std::collections::BTreeMap;
use std::time::Duration;
use testcontainers::core::{ExecCommand, IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

const USER: &str = "archiver";
const PASSWORD: &str = "archiver-secret";

/// A running MinIO with one empty bucket.
pub struct Minio {
    /// The S3 endpoint, from the host.
    pub endpoint: String,
    pub bucket: String,
    pub container: ContainerAsync<GenericImage>,
}

/// Start MinIO (`cgr.dev/chainguard/minio:latest`: Chainguard's free tier serves only
/// `latest`) and create `bucket`.
pub async fn minio(bucket: &str) -> Minio {
    let container = GenericImage::new("cgr.dev/chainguard/minio", "latest")
        .with_exposed_port(9000.tcp())
        .with_wait_for(WaitFor::message_on_stderr("API:"))
        .with_env_var("MINIO_ROOT_USER", USER)
        .with_env_var("MINIO_ROOT_PASSWORD", PASSWORD)
        .with_cmd(["server", "/tmp/data", "--address", ":9000"])
        .start()
        .await
        .expect("MinIO starts");
    let mut r = container
        .exec(ExecCommand::new([
            "sh".to_string(),
            "-c".to_string(),
            format!(
                "export HOME=/tmp; mc alias set local http://127.0.0.1:9000 {USER} {PASSWORD} \
                 && mc mb local/{bucket}"
            ),
        ]))
        .await
        .expect("mc runs");
    let out = String::from_utf8_lossy(&r.stderr_to_vec().await.unwrap()).into_owned();
    assert_eq!(r.exit_code().await.unwrap(), Some(0), "mc mb: {out}");
    let port = container.get_host_port_ipv4(9000).await.unwrap();
    Minio {
        endpoint: format!("http://127.0.0.1:{port}"),
        bucket: bucket.to_string(),
        container,
    }
}

impl Minio {
    /// A builder with this MinIO's credentials, for [`crate::connect::store`].
    pub fn builder(&self) -> AmazonS3Builder {
        AmazonS3Builder::new()
            .with_access_key_id(USER)
            .with_secret_access_key(PASSWORD)
            .with_region("us-east-1")
    }
}

fn consumer(brokers: &str, group: &str) -> StreamConsumer {
    ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .create()
        .unwrap()
}

/// `ask` again every 200 ms while Kafka cannot answer yet (a broker starting, its group
/// coordinator loading); panics after 60 s.
async fn retry<T>(what: &str, mut ask: impl FnMut() -> KafkaResult<T>) -> T {
    for _ in 0..300 {
        match ask() {
            Ok(t) => return t,
            Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    }
    panic!(
        "Kafka did not answer within 60 s: {what}: {:?}",
        ask().err()
    );
}

/// Each partition of `events`' committed offset in `group`, in partition order.
pub async fn committed(brokers: &str, group: &str) -> Vec<Option<i64>> {
    let c = consumer(brokers, group);
    let partitions = partitions(&c).await;
    let got = retry("committed offsets", || {
        let mut tpl = TopicPartitionList::new();
        for p in 0..partitions {
            tpl.add_partition(TOPIC, p);
        }
        c.committed_offsets(tpl, Duration::from_secs(10))
    })
    .await;
    (0..partitions)
        .map(|p| match got.find_partition(TOPIC, p).map(|e| e.offset()) {
            Some(Offset::Offset(n)) => Some(n),
            _ => None,
        })
        .collect()
}

async fn partitions(c: &StreamConsumer) -> i32 {
    retry("the partitions of events", || {
        c.fetch_metadata(Some(TOPIC), Duration::from_secs(10))
            .map(|m| m.topics()[0].partitions().len() as i32)
    })
    .await
}

/// Each partition of `events`' next offset, in partition order.
pub async fn high_watermarks(brokers: &str) -> Vec<i64> {
    let c = consumer(brokers, "watermarks");
    let mut out = Vec::new();
    for p in 0..partitions(&c).await {
        out.push(
            retry("watermarks", || {
                c.fetch_watermarks(TOPIC, p, Duration::from_secs(10))
            })
            .await
            .1,
        );
    }
    out
}

/// Set `group`'s committed offset of `partition`, as Kafka's tooling would.
pub async fn set_offset(brokers: &str, group: &str, partition: i32, offset: i64) {
    let c = consumer(brokers, group);
    retry("commit", || {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(TOPIC, partition, Offset::Offset(offset))?;
        c.commit(&tpl, CommitMode::Sync)
    })
    .await;
}

/// Every file under `events/`, by path: when it was last written, and its rows.
pub async fn files(store: &dyn ObjectStore) -> BTreeMap<String, (Timestamp, Vec<Row>)> {
    let metas: Vec<_> = store
        .list(Some(&Path::from(file::PREFIX)))
        .try_collect()
        .await
        .unwrap();
    let mut files = BTreeMap::new();
    for m in metas {
        let bytes = store.get(&m.location).await.unwrap().bytes().await.unwrap();
        let modified = Timestamp::from_millisecond(m.last_modified.timestamp_millis()).unwrap();
        files.insert(
            m.location.to_string(),
            (modified, file::read(&bytes).unwrap()),
        );
    }
    files
}
