//! One line of a batch file: parsed, checked as an online posting is, and written as a COPY row.
use crate::batch::partition;
use crate::command::Command;
use jiff::civil::Date;
use ledger::commands::{Kind, Posting};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchLine {
    txn_id: Uuid,
    account_id: i64,
    kind: Kind,
    #[serde(deserialize_with = "crate::http::strict_amount")]
    amount: Decimal,
    value_date: Date,
}

/// A checked line, as it is stored.
#[derive(Debug, Clone, PartialEq)]
pub struct Checked {
    pub line: i64,
    pub partition: i16,
    pub account_id: i64,
    pub txn_id: Uuid,
    /// The `Posting` (`accepted_on` null): what the worker decides.
    pub body: Value,
}

/// Parse and check line `line` (its bytes without the newline). The `Err` is the problem.
pub fn check(line: i64, raw: &[u8]) -> Result<Checked, String> {
    if raw.is_empty() {
        return Err("empty line".into());
    }
    let b: BatchLine = serde_json::from_slice(raw).map_err(|e| e.to_string())?;
    let posting = Posting {
        txn_id: b.txn_id,
        account_id: b.account_id,
        kind: b.kind,
        amount: b.amount,
        value_date: b.value_date,
        accepted_on: None,
    };
    let problems = Command::Post(posting.clone()).problems();
    if !problems.is_empty() {
        return Err(problems.join("; "));
    }
    Ok(Checked {
        line,
        partition: partition(posting.account_id),
        account_id: posting.account_id,
        txn_id: posting.txn_id,
        body: serde_json::to_value(&posting).expect("a posting serialises"),
    })
}

/// The COPY text row (`batch_id, line, partition, account_id, txn_id, body`), with its newline.
/// The body is compact JSON, which holds no raw tab, newline or carriage return; its
/// backslashes are doubled, COPY's only escape it needs.
pub fn copy_row(batch_id: Uuid, c: &Checked) -> String {
    let body = serde_json::to_string(&c.body)
        .expect("a value serialises")
        .replace('\\', "\\\\");
    format!(
        "{batch_id}\t{}\t{}\t{}\t{}\t{body}\n",
        c.line, c.partition, c.account_id, c.txn_id
    )
}
