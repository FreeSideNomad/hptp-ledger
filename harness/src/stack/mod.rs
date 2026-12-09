//! The two ways to run the platform (spec, "The two stacks"): [`local::Local`] here, `Deployed`
//! in Task 9. The driver and the checks see a stack only through [`Stack`].

use std::path::Path;
use std::sync::Arc;

use futures::future::BoxFuture;
use object_store::ObjectStore;

use crate::profile::StackKind;

pub mod local;

/// The buckets every stack has: the archiver's, the GL's and reconciliation's reports.
pub const ARCHIVE_BUCKET: &str = "archive";
pub const GL_BUCKET: &str = "gl-days";
pub const RECON_BUCKET: &str = "recon";
/// The read store's MongoDB database.
pub const READSTORE_DB: &str = "readstore";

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
    fn mongo(&self) -> MongoUris;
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
