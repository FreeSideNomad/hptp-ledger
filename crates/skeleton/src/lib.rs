//! The walking skeleton (plan 5s): a bare consumer that checks the event chain and repairs a
//! diverged account from the ledger, and a reconciliation stub. Not a consumer to deploy: it
//! keeps its state in memory and stores no offsets. Plan 7's completeness library replaces
//! `chain`, and plan 9 replaces `recon`.
pub mod chain;
