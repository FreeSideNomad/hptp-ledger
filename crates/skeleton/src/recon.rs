//! The reconciliation stub: compares, account by account, the version and hash the consumer
//! holds with the ledger's (contract 3's read). Plan 9 replaces it.
use crate::Error;
use crate::consumer::Consumer;
use jiff::civil::Date;
use tokio_postgres::Client;
use transaction_rules::AccountType;

/// An account where the consumer and the ledger disagree: (version, hash of that version) on
/// each side, `None` where the account is missing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Difference {
    pub account_id: i64,
    pub consumer: Option<(i64, Option<String>)>,
    pub ledger: Option<(i64, Option<String>)>,
}

/// The accounts among `accounts` where the consumer and the ledger disagree. `client` is a
/// connection as the read-only repair role.
pub async fn compare(
    consumer: &Consumer,
    client: &mut Client,
    product: &AccountType,
    accounts: &[i64],
) -> Result<Vec<Difference>, Error> {
    let mut found = Vec::new();
    for &id in accounts {
        // the stub compares versions and hashes only, so it asks for no postings
        let snapshot = ledger::repair::read_account(client, product, id, Date::MAX).await?;
        let ledger = snapshot.map(|s| (s.version, s.last_hash));
        let held = consumer.accounts.get(&id).map(|a| {
            let last = a.chain.last;
            (last, a.chain.hashes.get(&last).cloned().flatten())
        });
        if held != ledger {
            found.push(Difference {
                account_id: id,
                consumer: held,
                ledger,
            });
        }
    }
    Ok(found)
}
