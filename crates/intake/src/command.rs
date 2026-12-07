//! The commands the intake accepts, their FIFO group and their syntax checks.
use ledger::commands::{Posting, amount_is_valid};
use ledger::open::OpenAccount;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A command as queued: the ledger's own command types, tagged.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case")]
pub enum Command {
    Open(OpenAccount),
    Post(Posting),
}

impl Command {
    pub fn txn_id(&self) -> Uuid {
        match self {
            Command::Open(o) => o.txn_id,
            Command::Post(p) => p.txn_id,
        }
    }

    /// The pgmq FIFO group: commands of one group run one at a time, in the order sent. An
    /// account's commands share its group; an opening has no account yet, so it is alone.
    pub fn fifo_group(&self) -> String {
        match self {
            Command::Open(o) => format!("open:{}", o.txn_id),
            Command::Post(p) => format!("account:{}", p.account_id),
        }
    }

    /// What is wrong with the command's syntax and values, empty if nothing. Rules that depend
    /// on the account or the date (value-date windows, funds) are the ledger's: they end in a
    /// `transaction_rejected` event.
    pub fn problems(&self) -> Vec<String> {
        let mut problems = Vec::new();
        if self.txn_id().is_nil() {
            problems.push("txn_id must not be nil".to_string());
        }
        match self {
            Command::Open(o) => {
                if o.transit_id <= 0 {
                    problems.push("transit_id must be positive".into());
                }
            }
            Command::Post(p) => {
                if p.account_id <= 0 {
                    problems.push("account_id must be positive".into());
                }
                if !amount_is_valid(p.amount) {
                    problems.push(
                        "amount must be more than 0, less than 10^28, with at most 2 decimals"
                            .into(),
                    );
                }
            }
        }
        problems
    }
}
