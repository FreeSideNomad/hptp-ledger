//! The Kafka consumer and the object store, from the settings.
use crate::config::Config;
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use rdkafka::ClientConfig;
use rdkafka::consumer::StreamConsumer;
use rdkafka::error::KafkaResult;
use std::sync::Arc;

/// A consumer that commits nothing by itself and stops on an offset Kafka no longer has
/// (`auto.offset.reset=error`), for [`crate::archive::run`].
pub fn consumer(c: &Config) -> KafkaResult<StreamConsumer> {
    ClientConfig::new()
        .set("bootstrap.servers", &c.brokers)
        .set("group.id", &c.group)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "error")
        .create()
}

/// The bucket, through `builder` (the binary's is `AmazonS3Builder::from_env()`, which reads
/// the `AWS_*` credentials and region). With `S3_ENDPOINT`: path-style requests, and plain HTTP
/// if the endpoint starts with `http://`.
pub fn store(c: &Config, builder: AmazonS3Builder) -> object_store::Result<Arc<dyn ObjectStore>> {
    let mut b = builder.with_bucket_name(&c.bucket);
    if let Some(e) = &c.endpoint {
        b = b
            .with_endpoint(e)
            .with_virtual_hosted_style_request(false)
            .with_allow_http(e.starts_with("http://"));
    }
    Ok(Arc::new(b.build()?))
}
