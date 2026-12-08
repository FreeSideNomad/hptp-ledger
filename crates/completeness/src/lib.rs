//! The completeness library (contract 4): contract 1's decision table, contract 3's resume
//! steps and the index's completeness rules as one interface, with no I/O of its own. Every
//! time it needs is passed in by the caller.
pub mod event;
pub mod progress;
pub mod repair;
pub mod tracker;

pub use event::{Event, Malformed, Signal};
pub use progress::{AccountProgress, Decision, Diverged, Kept, WINDOW, Why};
pub use repair::{REPAIR_PAUSE, REPAIR_READS, REPAIR_RETRY, Resume, resume};
pub use tracker::Tracker;
