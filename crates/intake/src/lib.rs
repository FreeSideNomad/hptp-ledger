//! Command intake: the command API, which decides each command in the request (the direct path,
//! [`direct::DirectPath`]), and batch intake, which stores an uploaded file of postings and
//! decides it in the background by partition ([`batch`]).
pub mod answer;
pub mod batch;
pub mod command;
pub mod db;
pub mod direct;
pub mod handler;
pub mod http;
pub mod query;
