//! The two ways to run the platform (spec, "The two stacks"): [`local::Local`] (testcontainers,
//! the components in-process) and [`deployed::Deployed`] (`deploy/stack/compose.yaml`). The
//! driver and the checks see a stack only through [`Stack`].

use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures::future::BoxFuture;
use object_store::ObjectStore;

use crate::profile::StackKind;

pub mod deployed;
pub mod local;

/// The buckets every stack has: the archiver's, the GL's and reconciliation's reports.
pub const ARCHIVE_BUCKET: &str = "archive";
pub const GL_BUCKET: &str = "gl-days";
pub const RECON_BUCKET: &str = "recon";
/// The read store's MongoDB database.
pub const READSTORE_DB: &str = "readstore";

/// The consumers, by the names [`Faults::restart_consumer`] takes.
pub const CONSUMERS: [&str; 4] = ["readstore", "gl", "archiver", "recon"];
/// The consumer groups whose committed offsets give a consumer's lag (spec, "Consumer lag"),
/// by consumer. Reconciliation keeps its offsets in its own checkpoint.
pub const GROUPS: [(&str, &str); 3] = [
    ("readstore", "readstore"),
    ("gl", "gl"),
    ("archiver", "archiver"),
];

/// The product the service runs unless a fault says otherwise: Everyday Savings version 2.
pub fn product_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../products/everyday_savings.v2.json")
}

/// The GL's mapping rules: one per posting type of Everyday Savings version 2.
pub fn gl_rules_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../products/gl-rules.json")
}

/// Where MongoDB is: the read store writes with `uri`; reconciliation reads with `reader_uri`, as
/// contract 5's user that may only read `accounts` and `postings`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MongoUris {
    pub uri: String,
    pub reader_uri: String,
    pub database: String,
}

/// A running platform. Addresses are read on each use: a restarted service listens elsewhere.
pub trait Stack: Send + Sync {
    fn kind(&self) -> StackKind;
    /// The command API's base URL, `http://host:port`.
    fn intake_url(&self) -> String;
    /// The operator API's base URL.
    fn operator_url(&self) -> String;
    fn operator_token(&self) -> String;
    /// The ledger's database as its owner: the clock, transits, `pgmq.metrics`.
    fn admin_db_url(&self) -> String;
    /// The ledger's database as contract 3's repair role.
    fn repair_db_url(&self) -> String;
    /// The GL's own database.
    fn gl_db_url(&self) -> String;
    /// Kafka's bootstrap servers.
    fn brokers(&self) -> String;
    fn objects(&self, bucket: &str) -> Arc<dyn ObjectStore>;
    /// Where the harness writes a product the service is restarted with (the poisoned one):
    /// `Local`'s temporary directory, which its service task reads; `Deployed`'s
    /// `deploy/stack/products/`, mounted into the service's container.
    fn products_dir(&self) -> PathBuf;
    fn mongo(&self) -> MongoUris;
    /// The consumers that have stopped, each with why: a stopped consumer never catches up, so
    /// the drain reports it rather than wait.
    fn consumer_failures(&self) -> BoxFuture<'_, Vec<String>>;
    /// Called once the connector has created `events` (after preflight's topic part): a stack
    /// whose consumers subscribed before the topic existed makes them find it now.
    fn topic_created(&self) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
    fn faults(&self) -> &dyn Faults;
}

/// One method per fault (spec, "How faults are applied"). Task 7 drives them from the schedule.
pub trait Faults: Send + Sync {
    /// Stops the ledger service (aborted, or shut down gracefully) and starts it again with
    /// `product`, or with the product it ran if `None`.
    fn restart_ledger<'a>(
        &'a self,
        product: Option<&'a Path>,
        graceful: bool,
    ) -> BoxFuture<'a, Result<(), String>>;
    /// Kills Kafka Connect and starts it again on the same host port.
    fn restart_connect(&self) -> BoxFuture<'_, Result<(), String>>;
    /// Kills a consumer (`readstore`, `gl`, `archiver`, `recon`) and starts it again.
    fn restart_consumer<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<(), String>>;
    /// Produces one message onto `events` as it is.
    fn produce_raw<'a>(
        &'a self,
        key: &'a [u8],
        value: &'a [u8],
    ) -> BoxFuture<'a, Result<(), String>>;
}
