//! The ledger's decision for one command of the command API: open an account or decide a
//! posting.
use crate::answer::Decided;
use crate::command::Command;
use ledger::LedgerError;
use ledger::clock::Clock;
use ledger::commands::{self, Posting};
use ledger::open;
use ledger::prepared::Prepared;
use ledger::store::Stamps;
use tokio_postgres::Client;
use transaction_rules::AccountTypeRuntime;

/// Runs commands through the ledger.
pub struct LedgerHandler {
    pub rt: AccountTypeRuntime,
    pub clock: Clock,
}

impl LedgerHandler {
    /// Run one command and return the ledger's raw result, for [`crate::answer::answer`]: an
    /// opening's `Opened`, a posting's `Outcome` (a rejection and an account under repair
    /// are outcomes), or the ledger's error. A posting is decided with `accepted_on: None`,
    /// whatever the command carries: its accepted day is the business date on which it is
    /// decided.
    pub async fn decide(
        &self,
        c: &mut Client,
        prep: &Prepared,
        cmd: &Command,
        stamps: Stamps,
    ) -> Result<Decided, LedgerError> {
        match cmd {
            Command::Open(o) => open::open_account_with(c, prep, &self.rt, self.clock, o, stamps)
                .await
                .map(Decided::Opened),
            Command::Post(p) => {
                let p = Posting {
                    accepted_on: None,
                    ..p.clone()
                };
                commands::post_with(c, prep, &self.rt, self.clock, &p, stamps)
                    .await
                    .map(Decided::Posting)
            }
        }
    }
}
