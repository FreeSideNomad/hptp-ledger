//! Batch intake for the `batch` profile (docs/design/batch-intake.md, "Testing and
//! measurement"): a day's postings as NDJSON files, their upload (`PUT /batches/{batch_id}`),
//! the wait until a file's batch is finished, and its results by line
//! (`GET /batches/{batch_id}/results`). The driver ([`crate::drive`]) feeds the model with each
//! line in file order per account and holds every line's result to it (V3).

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use jiff::civil::Date;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::generate::{Kind, Planned, Side};
use crate::verify::Reply;

/// An account as the driver keys it: its opening's `txn_id`.
pub type AccountKey = Uuid;

/// One attempt's timeout for an upload: above the API's `BATCH_UPLOAD_DEADLINE` (30 min), so
/// the API answers `408` first.
pub const UPLOAD_TIMEOUT: Duration = Duration::from_secs(35 * 60);
/// How long an upload is sent again after a transport error, a `5xx` or a `408`.
pub const UPLOAD_RESEND_LIMIT: Duration = Duration::from_secs(10 * 60);
/// How often `GET /batches/{batch_id}` is read while a batch is decided.
const STATUS_POLL: Duration = Duration::from_millis(250);
/// One status read's timeout.
const STATUS_TIMEOUT: Duration = Duration::from_secs(10);
/// The results' timeout: a 1,000,000-line file's results are about 150 MB.
const RESULTS_TIMEOUT: Duration = Duration::from_secs(30 * 60);

/// What a line's result must be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expect {
    /// The model's answer, fed in file order per account (or, for a copy in the later file,
    /// what the driver derives from the first copy's).
    Model,
    /// `not_found`: the line names an account that does not exist.
    NotFound,
}

/// One line of a file.
#[derive(Debug, Clone, PartialEq)]
pub struct Line {
    /// Its number in its file, from 1.
    pub line: i64,
    pub key: AccountKey,
    /// The ledger's id of the account, `None` for an unknown-account line.
    pub account: Option<i64>,
    /// The account id the line names: `account`'s, or [`unknown_account`]'s.
    pub account_id: i64,
    /// The generator's kind (the driver tells a copy in the later file by it).
    pub kind: Kind,
    pub txn_id: Uuid,
    pub side: Side,
    pub amount: Decimal,
    pub value_date: Date,
    pub expect: Expect,
}

impl Line {
    /// The line as the file holds it, `{txn_id, account_id, kind, amount, value_date}` with the
    /// amount as a string; its hash is V3's body key.
    pub fn json(&self) -> Value {
        json!({
            "txn_id": self.txn_id,
            "account_id": self.account_id,
            "kind": match self.side {
                Side::Deposit => "deposit",
                Side::Withdrawal => "withdrawal",
            },
            "amount": self.amount.to_string(),
            "value_date": self.value_date.to_string(),
        })
    }
}

/// One file: its batch id, its NDJSON body (each line ends with a newline) and its lines.
#[derive(Debug, Clone, PartialEq)]
pub struct File {
    pub batch_id: Uuid,
    pub body: String,
    pub lines: Vec<Line>,
}

/// An account id no account has, for an unknown-account line of account `id`.
pub fn unknown_account(id: i64) -> i64 {
    i64::MAX - id
}

/// A line of account (`key`, `id`) for `c`, numbered later by [`pack`].
pub fn line(key: AccountKey, id: i64, c: &Planned) -> Line {
    let unknown = c.kind == Kind::UnknownAccount;
    Line {
        line: 0,
        key,
        account: (!unknown).then_some(id),
        account_id: if unknown { unknown_account(id) } else { id },
        kind: c.kind,
        txn_id: c.txn_id,
        side: c.side,
        amount: c.amount,
        value_date: c.value_date,
        expect: if unknown {
            Expect::NotFound
        } else {
            Expect::Model
        },
    }
}

/// A day's commands as files: each account's `Ordinary`, `BackValued`, `OutOfWindow`,
/// `CertainOverdraft`, `UnknownAccount` commands and the first copy of a `Duplicate`,
/// interleaved round-robin across accounts in each account's order, a new file every
/// `max_lines` lines. The second part is what needs an earlier decision, in order: a
/// `Duplicate`'s second copy and a `ConflictAfterOutcome` (a file refuses a repeated `txn_id`).
/// `Malformed` commands are not sent: a bad line refuses the whole file (the crate's tests
/// cover it).
pub fn files(
    day_cmds: Vec<(AccountKey, i64, Vec<Planned>)>,
    max_lines: u32,
) -> (Vec<File>, Vec<(AccountKey, Planned)>) {
    let mut later = Vec::new();
    let mut queues: Vec<VecDeque<Line>> = Vec::new();
    for (key, id, cmds) in day_cmds {
        let mut q = VecDeque::new();
        for c in cmds {
            match c.kind {
                Kind::Malformed => {}
                Kind::ConflictAfterOutcome => later.push((key, c)),
                Kind::Duplicate => {
                    q.push_back(line(key, id, &c));
                    later.push((key, c));
                }
                Kind::Ordinary
                | Kind::BackValued
                | Kind::OutOfWindow
                | Kind::CertainOverdraft
                | Kind::UnknownAccount => q.push_back(line(key, id, &c)),
            }
        }
        if !q.is_empty() {
            queues.push(q);
        }
    }
    let mut order = Vec::new();
    while !queues.is_empty() {
        queues.retain_mut(|q| {
            if let Some(l) = q.pop_front() {
                order.push(l);
            }
            !q.is_empty()
        });
    }
    (pack(order, max_lines), later)
}

/// `lines` in files of at most `max_lines`, in order, each numbered from 1.
pub fn pack(lines: Vec<Line>, max_lines: u32) -> Vec<File> {
    let max = max_lines.max(1) as usize;
    let mut files = Vec::new();
    let mut it = lines.into_iter().peekable();
    while it.peek().is_some() {
        let mut body = String::new();
        let mut chunk = Vec::new();
        for (i, mut l) in it.by_ref().take(max).enumerate() {
            l.line = i as i64 + 1;
            body.push_str(&l.json().to_string());
            body.push('\n');
            chunk.push(l);
        }
        files.push(File {
            batch_id: Uuid::now_v7(),
            body,
            lines: chunk,
        });
    }
    files
}

/// A line's result as the online contract would answer it, for V3: `accepted` is `200`,
/// `rejected` `422` with its reason, `txn_id_conflict` `409`, `not_found` `404`, `failed` with
/// `account_under_repair` `503 account_under_repair`, any other `failed` `500 failed (reason)`
/// (not final: V3 names it unresolved, with its reason). The body is the result without its
/// line number, so two copies of a `txn_id` are compared whole. `None` while undecided.
pub fn reply(result: &Value) -> Option<Reply> {
    let status = result.get("status")?.as_str()?;
    let reason = result.get("reason").and_then(Value::as_str);
    let (code, label) = match status {
        "accepted" => (200, status),
        "rejected" => (422, status),
        "txn_id_conflict" => (409, status),
        "not_found" => (404, status),
        "failed" if reason == Some("account_under_repair") => (503, "account_under_repair"),
        _ => (500, status),
    };
    let mut body = result.clone();
    if let Some(o) = body.as_object_mut() {
        o.remove("line");
        o.insert("status".into(), Value::from(label));
    }
    Some(Reply::of(code, Some(&body)))
}

/// `PUT {base}/batches/{batch_id}` with the file: `202` once committed, or `200` for a resend
/// after a lost answer (the same file). A transport error, a `408` or a `5xx` (`503` while the
/// API's uploads are all running) is sent again for at most [`UPLOAD_RESEND_LIMIT`].
pub async fn upload(http: &reqwest::Client, base: &str, file: &File) -> Result<(), String> {
    let url = format!("{base}/batches/{}", file.batch_id);
    let start = Instant::now();
    let mut backoff = Duration::from_millis(200);
    loop {
        let last = match http
            .put(&url)
            .header("content-type", "application/x-ndjson")
            .body(file.body.clone())
            .timeout(UPLOAD_TIMEOUT)
            .send()
            .await
        {
            Ok(r) => {
                let status = r.status().as_u16();
                let text = r.text().await.unwrap_or_default();
                match status {
                    200 | 202 => return Ok(()),
                    408 | 500..=599 => format!("{status} {text}"),
                    _ => return Err(format!("batch {}: {status} {text}", file.batch_id)),
                }
            }
            Err(e) => e.to_string(),
        };
        if start.elapsed() + backoff > UPLOAD_RESEND_LIMIT {
            return Err(format!("batch {}: last attempt {last}", file.batch_id));
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(5));
    }
}

/// Waits until batch `batch_id` is `finished`; its last status. An error when it is not within
/// `within`, when a partition is parked (it waits for an operator: the run would wait forever),
/// or when the batch is gone or expired.
pub async fn wait_finished(
    http: &reqwest::Client,
    base: &str,
    batch_id: Uuid,
    within: Duration,
) -> Result<Value, String> {
    let url = format!("{base}/batches/{batch_id}");
    let start = Instant::now();
    let mut last = String::from("no answer");
    loop {
        if let Ok(r) = http.get(&url).timeout(STATUS_TIMEOUT).send().await {
            let status = r.status().as_u16();
            match (status, r.json::<Value>().await) {
                (200, Ok(s)) => {
                    match s["state"].as_str() {
                        Some("finished") => return Ok(s),
                        Some("queued") => {}
                        _ => return Err(format!("batch {batch_id}: {s}")),
                    }
                    if s["parked_partitions"].as_i64().unwrap_or(0) > 0 {
                        return Err(format!("batch {batch_id} has parked partitions: {s}"));
                    }
                    last = s.to_string();
                }
                (404, _) => return Err(format!("batch {batch_id}: 404")),
                (status, body) => last = format!("{status} {body:?}"),
            }
        }
        if start.elapsed() > within {
            return Err(format!(
                "batch {batch_id} not finished within {within:?}: {last}"
            ));
        }
        tokio::time::sleep(STATUS_POLL).await;
    }
}

/// `GET {base}/batches/{batch_id}/results`: every line's result, in line order.
pub async fn results(
    http: &reqwest::Client,
    base: &str,
    batch_id: Uuid,
) -> Result<Vec<Value>, String> {
    let url = format!("{base}/batches/{batch_id}/results");
    let r = http
        .get(&url)
        .timeout(RESULTS_TIMEOUT)
        .send()
        .await
        .map_err(|e| format!("batch {batch_id}'s results: {e}"))?;
    let status = r.status().as_u16();
    let text = r
        .text()
        .await
        .map_err(|e| format!("batch {batch_id}'s results: {e}"))?;
    if status != 200 {
        return Err(format!("batch {batch_id}'s results: {status} {text}"));
    }
    text.lines()
        .map(|l| {
            serde_json::from_str(l).map_err(|e| format!("batch {batch_id}'s results: {e}: {l}"))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::generate::{Kind, Planned, Side};
    use uuid::Uuid;

    fn planned(kind: Kind, side: Side, amount: &str) -> Planned {
        Planned {
            kind,
            txn_id: Uuid::now_v7(),
            side,
            amount: amount.parse().unwrap(),
            value_date: jiff::civil::date(2027, 1, 1),
        }
    }

    #[test]
    fn files_interleave_accounts_keep_each_accounts_order_and_split_at_max_lines() {
        let (a, b) = (Uuid::now_v7(), Uuid::now_v7());
        let cmds = vec![
            (
                a,
                10,
                vec![
                    planned(Kind::Ordinary, Side::Deposit, "5"),
                    planned(Kind::Ordinary, Side::Withdrawal, "5"),
                    planned(Kind::Ordinary, Side::Deposit, "1"),
                ],
            ),
            (b, 11, vec![planned(Kind::Ordinary, Side::Deposit, "7")]),
        ];
        let (files, later) = files(cmds, 3);
        assert!(later.is_empty());
        assert_eq!(files.len(), 2);
        let order: Vec<(i64, i64)> = files
            .iter()
            .flat_map(|f| f.lines.iter().map(|l| (l.account.unwrap(), l.line)))
            .collect();
        assert_eq!(order, vec![(10, 1), (11, 2), (10, 3), (10, 1)]);
        assert!(files[0].body.ends_with('\n'));
        assert_eq!(files[0].body.lines().count(), 3);
    }

    #[test]
    fn duplicates_and_conflicts_go_to_a_later_file_and_malformed_commands_are_not_sent() {
        let a = Uuid::now_v7();
        let first = planned(Kind::Ordinary, Side::Deposit, "5");
        let conflict = Planned {
            kind: Kind::ConflictAfterOutcome,
            txn_id: first.txn_id,
            ..planned(Kind::Ordinary, Side::Deposit, "6")
        };
        let cmds = vec![(
            a,
            10,
            vec![
                first.clone(),
                planned(Kind::Malformed, Side::Deposit, "1"),
                conflict.clone(),
            ],
        )];
        let (files, later) = files(cmds, 100);
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].lines.len(), 1);
        assert_eq!(later.len(), 1);
        assert_eq!(later[0].1.txn_id, first.txn_id);
    }

    #[test]
    fn an_unknown_account_line_expects_not_found() {
        let a = Uuid::now_v7();
        let (files, _) = files(
            vec![(
                a,
                10,
                vec![planned(Kind::UnknownAccount, Side::Deposit, "1")],
            )],
            10,
        );
        assert_eq!(files[0].lines[0].expect, Expect::NotFound);
        assert_ne!(files[0].lines[0].account, Some(10));
    }

    #[test]
    fn a_result_is_answered_as_the_online_contract_would() {
        use crate::verify::ExpectedAnswer;
        let r = |v: Value| reply(&v).unwrap();
        let ok = r(json!({"line": 1, "txn_id": "t", "status": "accepted", "version": 3}));
        assert!(ExpectedAnswer::Accepted.matches(&ok) && ok.is_final());
        // the line number is not part of the answer: two copies compare equal
        let again = r(json!({"line": 7, "txn_id": "t", "status": "accepted", "version": 3}));
        assert_eq!(ok, again);
        let no = r(json!({"status": "rejected", "reason": "insufficient_funds"}));
        assert!(ExpectedAnswer::Rejected("insufficient_funds".into()).matches(&no));
        assert!(ExpectedAnswer::Conflict.matches(&r(json!({"status": "txn_id_conflict"}))));
        assert!(ExpectedAnswer::NotFound.matches(&r(json!({"status": "not_found"}))));
        let repair = r(json!({"status": "failed", "reason": "account_under_repair"}));
        assert!(ExpectedAnswer::UnderRepair.matches(&repair) && repair.is_final());
        // any other failure is not final: V3 names it unresolved, with its reason
        let failed = r(json!({"status": "failed", "reason": "engine"}));
        assert!(!failed.is_final());
        assert_eq!(failed.to_string(), "500 failed (engine)");
        assert!(reply(&json!({"line": 1, "status": null})).is_none());
    }
}
