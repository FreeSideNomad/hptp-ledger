//! Command intake: an HTTP API that validates commands and queues them, and the handler that
//! runs them through the ledger. Queueing, order per account, retries and the troubleshooting
//! queue (TSQ) are [`reliable_command`]'s: one FIFO group per account.
pub mod answer;
pub mod batch;
pub mod command;
pub mod db;
pub mod direct;
pub mod handler;
pub mod http;
pub mod query;
pub mod submit;
