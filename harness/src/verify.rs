//! The checks (spec, "Verifying a run"): their findings, the allowed list, and V2 and V3. V1 is
//! the observer's own ([`crate::observe`]); V4 to V9 come with the consumers (Task 6).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;

use harness_model::{EventType, Expected, Item, Model, Positions, PostingType, Reason};
use jiff::civil::Date;
use rust_decimal::Decimal;
use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

use crate::observe::Seen;

/// Which check found something (the control API's `Finding.check`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub enum Check {
    V1,
    V2,
    V3,
    V4,
    V5,
    V6,
    V7,
    V8,
    V9,
    #[serde(rename = "preflight")]
    Preflight,
    #[serde(rename = "liveness")]
    Liveness,
}

/// One finding: what a check found that differs from what it compares with.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Finding {
    pub check: Check,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transit: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub day: Option<Date>,
    /// The ledger's account id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub account: Option<i64>,
    pub detail: String,
    /// On the allowed list of the run's fault schedule ([`Allowed`]).
    pub expected: bool,
}

impl Finding {
    pub fn new(check: Check, detail: impl Into<String>) -> Finding {
        Finding {
            check,
            transit: None,
            day: None,
            account: None,
            detail: detail.into(),
            expected: false,
        }
    }

    pub fn day(mut self, day: Date) -> Finding {
        self.day = Some(day);
        self
    }

    pub fn account(mut self, account: i64) -> Finding {
        self.account = Some(account);
        self
    }

    pub fn transit(mut self, transit: i32) -> Finding {
        self.transit = Some(transit);
        self
    }
}

impl fmt::Display for Finding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.check)?;
        if let Some(t) = self.transit {
            write!(f, " transit {t}")?;
        }
        if let Some(d) = self.day {
            write!(f, " day {d}")?;
        }
        if let Some(a) = self.account {
            write!(f, " account {a}")?;
        }
        write!(f, ": {}", self.detail)
    }
}

/// The findings the fault schedule makes right (spec, "Expected findings"). Task 7 fills it from
/// the schedule; with no faults it allows nothing.
#[derive(Clone, Debug, Default)]
pub struct Allowed {
    /// (check, account) pairs allowed on any day.
    pub accounts: BTreeSet<(Check, i64)>,
}

impl Allowed {
    pub fn none() -> Allowed {
        Allowed::default()
    }

    pub fn allows(&self, f: &Finding) -> bool {
        f.account
            .is_some_and(|a| self.accounts.contains(&(f.check, a)))
    }

    /// Marks each finding the list allows as expected.
    pub fn mark(&self, findings: &mut [Finding]) {
        for f in findings {
            f.expected = self.allows(f);
        }
    }
}

const EVENT_TYPES: [EventType; 9] = [
    EventType::Deposited,
    EventType::Withdrawn,
    EventType::InterestAccrued,
    EventType::InterestAdjusted,
    EventType::InterestCapitalised,
    EventType::TaxWithheld,
    EventType::FeeCharged,
    EventType::FeeWaived,
    EventType::MonthEndAdjusted,
];

const POSTING_TYPES: [PostingType; 7] = [
    PostingType::Deposit,
    PostingType::Withdrawal,
    PostingType::Accrual,
    PostingType::Capitalise,
    PostingType::WithholdingTax,
    PostingType::FeeWaived,
    PostingType::Fee,
];

const ITEMS: [Item; 4] = [
    Item::InterestCapitalised,
    Item::TaxWithheld,
    Item::FeeCharged,
    Item::FeeWaived,
];

const REASONS: [Reason; 3] = [
    Reason::InvalidValueDate,
    Reason::InsufficientFunds,
    Reason::CancelledByOperator,
];

fn field<'a>(e: &'a Value, name: &str) -> Result<&'a Value, String> {
    e.get(name).ok_or_else(|| format!("no field {name}"))
}

fn text<'a>(e: &'a Value, name: &str) -> Result<&'a str, String> {
    field(e, name)?
        .as_str()
        .ok_or_else(|| format!("{name} is not a string"))
}

fn date(e: &Value, name: &str) -> Result<Date, String> {
    let s = text(e, name)?;
    s.parse().map_err(|err| format!("{name} {s:?}: {err}"))
}

fn decimal(v: &Value, name: &str) -> Result<Decimal, String> {
    let s = v
        .as_str()
        .ok_or_else(|| format!("{name} is not a decimal string"))?;
    s.parse().map_err(|err| format!("{name} {s:?}: {err}"))
}

fn uuid(e: &Value, name: &str) -> Result<Uuid, String> {
    let s = text(e, name)?;
    s.parse().map_err(|err| format!("{name} {s:?}: {err}"))
}

fn optional_uuid(e: &Value, name: &str) -> Result<Option<Uuid>, String> {
    match e.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(_) => uuid(e, name).map(Some),
    }
}

fn optional_text<'a>(e: &'a Value, name: &str) -> Result<Option<&'a str>, String> {
    match e.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_str()
            .map(Some)
            .ok_or_else(|| format!("{name} is not a string")),
    }
}

fn lookup<T: Copy>(all: &[T], name: &str, of: impl Fn(T) -> &'static str) -> Option<T> {
    all.iter().copied().find(|t| of(*t) == name)
}

/// An observed event as V2 compares it: exactly the fields of [`Expected`] (spec, V2).
pub fn expected_of(e: &Value) -> Result<Expected, String> {
    let event_type = text(e, "event_type")?;
    match event_type {
        "account_opened" => Ok(Expected::AccountOpened {
            txn_id: uuid(e, "txn_id")?,
            opened_on: date(e, "opened_on")?,
        }),
        "transaction_rejected" => {
            let reason = text(e, "reason")?;
            Ok(Expected::Rejected {
                txn_id: uuid(e, "txn_id")?,
                reason: lookup(&REASONS, reason, Reason::as_str)
                    .ok_or_else(|| format!("unknown reason {reason}"))?,
            })
        }
        "day_closed" => {
            let p = field(e, "positions")?;
            let get = |name: &str| decimal(field(p, name)?, name);
            let positions = Positions {
                balance: get("balance")?,
                accrued: get("accrued")?,
                interest_paid: get("interest_paid")?,
                tax_withheld: get("tax_withheld")?,
                fees_charged: get("fees_charged")?,
                fees_waived: get("fees_waived")?,
                min_monthly_balance: get("min_monthly_balance")?,
            };
            let names = p.as_object().map_or(0, |m| m.len());
            if names != 7 {
                return Err(format!("day_closed has {names} positions, not 7"));
            }
            Ok(Expected::DayClosed {
                day: date(e, "day")?,
                positions,
                late: field(e, "late")?.as_bool().ok_or("late is not a boolean")?,
            })
        }
        "day_end_failed" => Ok(Expected::DayEndFailed {
            day: date(e, "day")?,
            since: date(e, "since")?,
        }),
        other => {
            let event = lookup(&EVENT_TYPES, other, EventType::as_str)
                .ok_or_else(|| format!("unknown event type {other}"))?;
            let pt = text(e, "posting_type")?;
            let posting_type = lookup(&POSTING_TYPES, pt, PostingType::as_str)
                .ok_or_else(|| format!("unknown posting type {pt}"))?;
            let item = match optional_text(e, "item")? {
                None => None,
                Some(i) => Some(
                    lookup(&ITEMS, i, Item::as_str).ok_or_else(|| format!("unknown item {i}"))?,
                ),
            };
            Ok(Expected::Posted {
                event,
                posting_type,
                value_date: date(e, "value_date")?,
                amount: decimal(field(e, "amount")?, "amount")?,
                adjustment: field(e, "adjustment")?
                    .as_bool()
                    .ok_or("adjustment is not a boolean")?,
                item,
                month: optional_text(e, "month")?.map(str::to_string),
                txn_id: optional_uuid(e, "txn_id")?,
            })
        }
    }
}

fn describe(bag: &BTreeMap<Expected, u32>) -> String {
    let parts: Vec<String> = bag
        .iter()
        .map(|(e, n)| {
            if *n == 1 {
                format!("{e:?}")
            } else {
                format!("{n} × {e:?}")
            }
        })
        .collect();
    parts.join("; ")
}

/// The difference of two multisets: what `a` has more of than `b`.
fn minus(a: &BTreeMap<Expected, u32>, b: &BTreeMap<Expected, u32>) -> BTreeMap<Expected, u32> {
    a.iter()
        .filter_map(|(e, n)| {
            let m = b.get(e).copied().unwrap_or(0);
            (*n > m).then(|| (e.clone(), n - m))
        })
        .collect()
}

/// V2 for booking day `day`: per account, the multiset of observed events (`seen`: the original
/// copies booked on `day`) equals the model's. `ids` maps the model's keys (opening `txn_id`s)
/// to the ledger's account ids.
pub fn events(day: Date, model: &Model, ids: &BTreeMap<Uuid, i64>, seen: &[Seen]) -> Vec<Finding> {
    let mut findings = Vec::new();
    let mut observed: BTreeMap<i64, (i32, BTreeMap<Expected, u32>)> = BTreeMap::new();
    for s in seen {
        if s.booking_date != day {
            findings.push(
                Finding::new(
                    Check::V2,
                    format!(
                        "version {} is booked on {}, checked with {day}",
                        s.version, s.booking_date
                    ),
                )
                .day(day)
                .account(s.account),
            );
            continue;
        }
        match &s.event {
            Ok(e) => {
                let entry = observed
                    .entry(s.account)
                    .or_insert((s.transit, BTreeMap::new()));
                *entry.1.entry(e.clone()).or_insert(0) += 1;
            }
            Err(why) => findings.push(
                Finding::new(
                    Check::V2,
                    format!("version {} ({}): {why}", s.version, s.event_type),
                )
                .day(day)
                .account(s.account)
                .transit(s.transit),
            ),
        }
    }
    for key in model.accounts() {
        let want = model.expected(key, day);
        let Some(id) = ids.get(&key) else {
            if !want.is_empty() {
                findings.push(
                    Finding::new(
                        Check::V2,
                        format!(
                            "the account opened by {key} was never observed; expected {}",
                            describe(&want)
                        ),
                    )
                    .day(day),
                );
            }
            continue;
        };
        let (transit, got) = match observed.remove(id) {
            Some((t, got)) => (Some(t), got),
            None => (None, BTreeMap::new()),
        };
        if got != want {
            let missing = minus(&want, &got);
            let unexpected = minus(&got, &want);
            let mut f = Finding::new(
                Check::V2,
                format!(
                    "missing: [{}]; unexpected: [{}]",
                    describe(&missing),
                    describe(&unexpected)
                ),
            )
            .day(day)
            .account(*id);
            if let Some(t) = transit {
                f = f.transit(t);
            }
            findings.push(f);
        }
    }
    for (id, (transit, got)) in observed {
        findings.push(
            Finding::new(
                Check::V2,
                format!(
                    "events for an account the model never opened: {}",
                    describe(&got)
                ),
            )
            .day(day)
            .account(id)
            .transit(transit),
        );
    }
    findings
}

/// One command as the driver sent it, for V3.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sent {
    pub txn_id: Uuid,
    pub day: Date,
    /// The ledger's account id, if the command named one.
    pub account: Option<i64>,
    /// The last answer's status; `None` when no attempt was answered within the resend limit.
    pub status: Option<u16>,
    /// The answer the command must get: `202`, or `400`, `404` or `409` for the generator's
    /// HTTP-level cases.
    pub expected_status: u16,
    /// Whether the command, answered `202`, must have an outcome event (an opening, a deposit or
    /// a withdrawal), as opposed to a copy whose outcome is its original's.
    pub outcome: bool,
}

/// V3 (spec): each `txn_id` answered `202` (with an outcome of its own) has exactly one outcome
/// event; one answered only `400`, `404` or `409` has none; an unanswered command, or one answered
/// otherwise than its kind must be, is a finding.
/// `counts` is the observed number of outcome events per `txn_id`.
pub fn outcomes(sent: &[Sent], counts: &HashMap<Uuid, u32>) -> Vec<Finding> {
    let mut findings = Vec::new();
    // txn_id -> (expected outcomes, day, account)
    let mut want: BTreeMap<Uuid, (u32, Date, Option<i64>)> = BTreeMap::new();
    for s in sent {
        let w = want.entry(s.txn_id).or_insert((0, s.day, s.account));
        match s.status {
            None => findings.push(with_account(
                Finding::new(
                    Check::V3,
                    format!("{} was never answered within the resend limit", s.txn_id),
                )
                .day(s.day),
                s.account,
            )),
            Some(status) => {
                if status != s.expected_status {
                    findings.push(with_account(
                        Finding::new(
                            Check::V3,
                            format!(
                                "{} was answered {status}, expected {}",
                                s.txn_id, s.expected_status
                            ),
                        )
                        .day(s.day),
                        s.account,
                    ));
                }
                if status == 202 && s.outcome {
                    w.0 = 1;
                }
            }
        }
    }
    for (txn_id, (n, day, account)) in want {
        let got = counts.get(&txn_id).copied().unwrap_or(0);
        if got != n {
            findings.push(with_account(
                Finding::new(
                    Check::V3,
                    format!("{txn_id} has {got} outcome events, expected {n}"),
                )
                .day(day),
                account,
            ));
        }
    }
    findings
}

fn with_account(f: Finding, account: Option<i64>) -> Finding {
    match account {
        Some(a) => f.account(a),
        None => f,
    }
}
