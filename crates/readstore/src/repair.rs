//! The operator's repair mark (recon by query, "Detect and repair"): `hptp-readstore repair
//! --account N --from D` marks one account diverged from day `D`, and the running read store's
//! `retry_due` repairs it from the ledger.
use crate::store::{AccountDoc, Error, ReadStore};
use completeness::Diverged;
use jiff::civil::Date;
use std::fmt;

/// How many times a mark is tried while other writers move the account.
const TRIES: u32 = 10;

/// The usage line of the `repair` subcommand.
pub const USAGE: &str = "usage: hptp-readstore repair --account <id> --from <YYYY-MM-DD>";

#[derive(Debug)]
pub enum MarkError {
    /// The store holds no such account.
    Missing(i64),
    /// The account moved on every try.
    Busy(i64),
    Store(Error),
}

impl fmt::Display for MarkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MarkError::Missing(id) => write!(f, "account {id} is not in the read store"),
            MarkError::Busy(id) => write!(
                f,
                "account {id} was moved by another writer on each of {TRIES} tries"
            ),
            MarkError::Store(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for MarkError {}

impl From<Error> for MarkError {
    fn from(e: Error) -> Self {
        MarkError::Store(e)
    }
}

/// `closed_through` after a mark from `from`: never raised, at most `from − 1`, and null if
/// that is before the opening (as `AccountProgress::from_snapshot` holds it).
fn lowered(current: Option<Date>, from: Date, opened_on: Option<Date>) -> Option<Date> {
    let c = current?.min(from.yesterday().ok()?);
    match opened_on {
        Some(o) if c < o => None,
        _ => Some(c),
    }
}

/// Mark `account_id` diverged and due now, wanting the higher of `progress.last` and the
/// version already wanted, and lower `progress.closed_through` so that the repair reads from
/// `from`. Fenced on `rev`, which it increments, so the handler's next commit of a copy read
/// before the mark conflicts; retried while other writers move the account. Returns the
/// document as written.
pub async fn mark(store: &ReadStore, account_id: i64, from: Date) -> Result<AccountDoc, MarkError> {
    for _ in 0..TRIES {
        let Some(mut doc) = store.account(account_id).await? else {
            return Err(MarkError::Missing(account_id));
        };
        let p = &doc.progress;
        let wanted = p.diverged.map_or(p.last, |d| d.wanted.max(p.last));
        let diverged = Diverged::due_now(wanted);
        let closed_through = lowered(p.closed_through, from, p.opened_on);
        match store
            .mark(account_id, doc.rev, diverged, closed_through)
            .await
        {
            Ok(()) => {
                doc.rev += 1;
                doc.progress.diverged = Some(diverged);
                doc.progress.closed_through = closed_through;
                return Ok(doc);
            }
            Err(Error::Conflict) => continue,
            Err(e) => return Err(e.into()),
        }
    }
    Err(MarkError::Busy(account_id))
}

/// The `repair` subcommand's arguments, after `repair`: `--account <id> --from <YYYY-MM-DD>`,
/// in either order.
pub fn parse_args(args: &[String]) -> Result<(i64, Date), String> {
    let (mut account, mut from) = (None, None);
    let mut it = args.iter();
    while let Some(flag) = it.next() {
        let value = it.next().ok_or_else(|| format!("{flag} needs a value"))?;
        match flag.as_str() {
            "--account" if account.is_none() => {
                account = Some(
                    value
                        .parse::<i64>()
                        .map_err(|e| format!("--account {value}: {e}"))?,
                )
            }
            "--from" if from.is_none() => {
                from = Some(
                    value
                        .parse::<Date>()
                        .map_err(|e| format!("--from {value}: {e}"))?,
                )
            }
            other => return Err(format!("unexpected argument {other}")),
        }
    }
    match (account, from) {
        (Some(a), Some(f)) => Ok((a, f)),
        _ => Err("both --account and --from are required".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(s: &str) -> Date {
        s.parse().unwrap()
    }

    fn args(a: &[&str]) -> Vec<String> {
        a.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn closed_through_is_lowered_never_raised() {
        let open = Some(d("2027-01-01"));
        assert_eq!(
            lowered(Some(d("2027-01-20")), d("2027-01-10"), open),
            Some(d("2027-01-09"))
        );
        assert_eq!(
            lowered(Some(d("2027-01-07")), d("2027-01-10"), open),
            Some(d("2027-01-07"))
        );
        assert_eq!(lowered(None, d("2027-01-10"), open), None);
        assert_eq!(
            lowered(
                Some(d("2027-01-20")),
                d("2027-01-10"),
                Some(d("2027-01-10"))
            ),
            None
        );
        assert_eq!(
            lowered(Some(d("2027-01-20")), d("2027-01-10"), None),
            Some(d("2027-01-09"))
        );
    }

    #[test]
    fn the_arguments_are_an_account_and_a_day() {
        assert_eq!(
            parse_args(&args(&["--account", "7", "--from", "2027-01-10"])),
            Ok((7, d("2027-01-10")))
        );
        assert_eq!(
            parse_args(&args(&["--from", "2027-01-10", "--account", "7"])),
            Ok((7, d("2027-01-10")))
        );
        for bad in [
            &[][..],
            &["--account", "7"],
            &["--account", "x", "--from", "2027-01-10"],
            &["--account", "7", "--from", "2027-02-30"],
            &["--account", "7", "--from"],
            &["--account", "7", "--account", "8", "--from", "2027-01-10"],
            &["--account", "7", "--from", "2027-01-10", "--x", "1"],
        ] {
            assert!(parse_args(&args(bad)).is_err(), "{bad:?}");
        }
    }
}
