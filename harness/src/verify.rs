//! The checks (spec, "Verifying a run"): their findings, the allowed list, V2 and V3 at the
//! barriers, and V4 to V9 after the drain. V1 is the observer's own ([`crate::observe`]).
//!
//! V4 to V9 are pure: they compare what [`crate::outputs`] read with the model. The model is the
//! expectation and the ledger the truth the consumers are held to (spec): an account the ledger
//! holds and the model never opened (a command whose answer never came) is V2's and V4's
//! finding, once, and V6 to V9 hold the consumers to the ledger's own record of it.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;

use harness_model::{EventType, Expected, Item, Model, Positions, PostingType, Reason};
use jiff::ToSpan;
use jiff::civil::Date;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::observe::Seen;
use crate::outputs::{GlRead, LedgerRead, Outputs, ReadStoreRead, ReconRead, Totals};

/// Which check found something (the control API's `Finding.check`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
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
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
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

/// Whose findings a [`Rule`] allows: a ledger account id, or the account opened by a `txn_id`
/// (resolved when the findings are marked, as the ids are known only once observed).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Who {
    Id(i64),
    OpenedBy(Uuid),
}

/// One kind of finding the run makes right: its check, and optionally its account, its days
/// and a text its detail contains.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rule {
    pub check: Check,
    pub account: Option<Who>,
    pub days: Option<BTreeSet<Date>>,
    pub detail: Option<String>,
}

impl Rule {
    pub fn new(check: Check) -> Rule {
        Rule {
            check,
            account: None,
            days: None,
            detail: None,
        }
    }

    pub fn account(mut self, id: i64) -> Rule {
        self.account = Some(Who::Id(id));
        self
    }

    pub fn opened_by(mut self, txn_id: Uuid) -> Rule {
        self.account = Some(Who::OpenedBy(txn_id));
        self
    }

    pub fn on(mut self, days: impl IntoIterator<Item = Date>) -> Rule {
        self.days = Some(days.into_iter().collect());
        self
    }

    /// The finding's detail contains `text`.
    pub fn detail(mut self, text: impl Into<String>) -> Rule {
        self.detail = Some(text.into());
        self
    }

    fn allows(&self, f: &Finding, ids: &BTreeMap<Uuid, i64>) -> bool {
        if f.check != self.check {
            return false;
        }
        let account = match self.account {
            None => true,
            Some(Who::Id(id)) => f.account == Some(id),
            Some(Who::OpenedBy(txn)) => ids.get(&txn).is_some_and(|id| f.account == Some(*id)),
        };
        let day = self
            .days
            .as_ref()
            .is_none_or(|days| f.day.is_some_and(|d| days.contains(&d)));
        let detail = self
            .detail
            .as_ref()
            .is_none_or(|t| f.detail.contains(t.as_str()));
        account && day && detail
    }
}

/// The findings the run makes right (spec, "Expected findings"): the fault schedule's
/// ([`crate::faults::Schedule::allowed`]), and any a test adds for what it does on purpose
/// ([`Allowed::unanswered_opening`]). With no faults it allows nothing.
#[derive(Clone, Debug, Default)]
pub struct Allowed {
    pub rules: Vec<Rule>,
}

impl Allowed {
    pub fn none() -> Allowed {
        Allowed::default()
    }

    pub fn add(&mut self, rule: Rule) {
        self.rules.push(rule);
    }

    pub fn extend(&mut self, other: Allowed) {
        self.rules.extend(other.rules);
    }

    /// An account whose opening was sent and never answered (every answer lost on the way
    /// back): the ledger opens it, and the driver, seeing its `account_opened`, feeds the model
    /// from it (sync-posting spec, V3). Its one finding is V3's `unresolved` for the opening.
    /// Should the event never come, the model never opens it: its commands are not sent (V3),
    /// the ledger's events for it are V2's, and the ledger holding it V4's; these are allowed too.
    pub fn unanswered_opening(number: u32, opening_txn: Uuid) -> Allowed {
        Allowed {
            rules: vec![
                Rule::new(Check::V3).detail(format!("{UNRESOLVED} {opening_txn}")),
                Rule::new(Check::V3).detail(format!("for account number {number} not sent")),
                Rule::new(Check::V2)
                    .opened_by(opening_txn)
                    .detail("events for an account the model never opened"),
                Rule::new(Check::V4)
                    .opened_by(opening_txn)
                    .detail("the ledger holds an account the model never opened"),
            ],
        }
    }

    /// Whether a rule allows `f`; `ids` maps opening `txn_id`s to the ledger's ids.
    pub fn allows(&self, f: &Finding, ids: &BTreeMap<Uuid, i64>) -> bool {
        self.rules.iter().any(|r| r.allows(f, ids))
    }

    /// Marks each finding the list allows as expected.
    pub fn mark(&self, findings: &mut [Finding], ids: &BTreeMap<Uuid, i64>) {
        for f in findings {
            f.expected = self.allows(f, ids);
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

/// A V3 finding's detail prefix for a command whose last attempt got `unknown` or no answer
/// (sync-posting spec, V3): counted apart in `results.json` `unresolved`.
pub const UNRESOLVED: &str = "unresolved:";

/// An outcome event as V3 reads it: its event type and its `reason` (a rejection's).
pub type OutcomeKind = (String, Option<String>);

/// Whether an answer is final (sync-posting spec, "Sending"). Only a `429`, a `5xx` (`503`
/// `unknown` among them) invites a resend of the same body; `503` whose `status` is
/// `account_under_repair` is final, and so is every other status, even one the spec does not
/// list (`1xx`, `3xx`, `202`): V3 names a wrong answer rather than file it as `unresolved`.
pub fn is_final(status: u16, label: Option<&str>) -> bool {
    match status {
        429 => false,
        503 => label == Some("account_under_repair"),
        500..=599 => false,
        _ => true,
    }
}

/// Whether a status is a decision: `200`, `201` or `422`.
pub fn decided(status: u16) -> bool {
    matches!(status, 200 | 201 | 422)
}

/// A hash of a JSON value as serialised: a request body's (`Sent::body_key`) or an answer's.
pub fn json_key(v: &Value) -> u64 {
    use sha2::{Digest, Sha256};
    let bytes = serde_json::to_vec(v).unwrap_or_default();
    let digest = Sha256::digest(&bytes);
    u64::from_be_bytes(digest[..8].try_into().expect("8 bytes"))
}

/// What a command's last answer said: its HTTP status, its body's `status` and `reason`, and a
/// hash of its whole body (a resend's final answer must be byte-identical).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reply {
    pub status: u16,
    pub label: Option<String>,
    pub reason: Option<String>,
    pub body: u64,
}

impl Reply {
    /// The answer `status` with `body` (`None` when it was not JSON).
    pub fn of(status: u16, body: Option<&Value>) -> Reply {
        let text = |name: &str| {
            body.and_then(|b| b.get(name))
                .and_then(Value::as_str)
                .map(str::to_string)
        };
        Reply {
            status,
            label: text("status"),
            reason: text("reason"),
            body: body.map_or(0, json_key),
        }
    }

    pub fn is_final(&self) -> bool {
        is_final(self.status, self.label.as_deref())
    }

    pub fn decided(&self) -> bool {
        decided(self.status)
    }
}

impl fmt::Display for Reply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.status)?;
        if let Some(l) = &self.label {
            write!(f, " {l}")?;
        }
        if let Some(r) = &self.reason {
            write!(f, " ({r})")?;
        }
        Ok(())
    }
}

/// The answer a command must get (sync-posting spec, V3), as the driver derived it from the
/// model when it fed it, or from the generator's HTTP-level case. Named apart from
/// [`harness_model::Expected`], an expected event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExpectedAnswer {
    /// `201 opened`.
    Opened,
    /// `200 accepted`.
    Accepted,
    /// `422 rejected` with the model's `reason`.
    Rejected(String),
    /// `409 txn_id_conflict`: the generated reused-`txn_id` copy.
    Conflict,
    /// `400`: the generated malformed command.
    Invalid,
    /// `404`: the generated command for an account that does not exist.
    NotFound,
    /// `503 account_under_repair`: the failure cohort on F + 1.
    UnderRepair,
}

impl ExpectedAnswer {
    /// Whether `r` is this answer.
    pub fn matches(&self, r: &Reply) -> bool {
        let label = r.label.as_deref();
        match self {
            ExpectedAnswer::Opened => r.status == 201,
            ExpectedAnswer::Accepted => r.status == 200,
            ExpectedAnswer::Rejected(reason) => {
                r.status == 422 && r.reason.as_deref() == Some(reason.as_str())
            }
            ExpectedAnswer::Conflict => r.status == 409 && label == Some("txn_id_conflict"),
            ExpectedAnswer::Invalid => r.status == 400,
            ExpectedAnswer::NotFound => r.status == 404,
            ExpectedAnswer::UnderRepair => r.status == 503 && label == Some("account_under_repair"),
        }
    }
}

impl fmt::Display for ExpectedAnswer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ExpectedAnswer::Opened => write!(f, "201 opened"),
            ExpectedAnswer::Accepted => write!(f, "200 accepted"),
            ExpectedAnswer::Rejected(r) => write!(f, "422 rejected ({r})"),
            ExpectedAnswer::Conflict => write!(f, "409 txn_id_conflict"),
            ExpectedAnswer::Invalid => write!(f, "400"),
            ExpectedAnswer::NotFound => write!(f, "404"),
            ExpectedAnswer::UnderRepair => write!(f, "503 account_under_repair"),
        }
    }
}

/// One command as the driver sent it, for V3.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sent {
    pub txn_id: Uuid,
    /// The request body's hash ([`json_key`]): the generated `409` copy shares its `txn_id`
    /// with its first copy, not its body.
    pub body_key: u64,
    pub day: Date,
    /// The ledger's account id, if the command named one.
    pub account: Option<i64>,
    /// The last attempt's answer; `None` when it got none (a transport error, a timeout, an
    /// answer the hook discarded).
    pub reply: Option<Reply>,
    pub expected: ExpectedAnswer,
    /// The account had an unresolved command with no event before this one, so the model's
    /// prediction is not held against this one's answer (its events and the same final answer
    /// per (`txn_id`, body) still are).
    pub unpredictable: bool,
}

/// Whether an outcome event of `kind` is the one a decided answer `r` records.
fn records(r: &Reply, kind: &OutcomeKind) -> bool {
    match r.status {
        201 => kind.0 == "account_opened",
        200 => matches!(kind.0.as_str(), "deposited" | "withdrawn"),
        422 => kind.0 == "transaction_rejected" && kind.1 == r.reason,
        _ => false,
    }
}

fn kinds(events: &[OutcomeKind]) -> String {
    let all: Vec<String> = events
        .iter()
        .map(|(t, r)| match r {
            Some(r) => format!("{t} ({r})"),
            None => t.clone(),
        })
        .collect();
    all.join(", ")
}

/// V3 (sync-posting spec, "The load harness under the contract"), over each sent command, keyed
/// by `txn_id` and body:
/// - its last answer is the one the model predicts (not held against an unpredictable one);
/// - a command whose last attempt got `unknown` or no answer is one finding of its own,
///   prefixed [`UNRESOLVED`], and its `txn_id` may then have zero or one event;
/// - one (`txn_id`, body) gets one final answer, however often it is sent;
/// - a `txn_id` with a command answered `200`, `201` or `422` has exactly one outcome event, of
///   the matching kind (`transaction_rejected` with the same `reason`); one answered only `400`,
///   `404`, `409` or `503 account_under_repair` has none.
///
/// `events` holds each `txn_id`'s outcome events as the observer read them.
pub fn outcomes(sent: &[Sent], events: &HashMap<Uuid, Vec<OutcomeKind>>) -> Vec<Finding> {
    struct Group<'a> {
        day: Date,
        account: Option<i64>,
        decided: Vec<&'a Reply>,
        unresolved: bool,
    }
    let mut findings = Vec::new();
    let mut groups: BTreeMap<Uuid, Group> = BTreeMap::new();
    let mut answers: HashMap<(Uuid, u64), &Reply> = HashMap::new();
    for s in sent {
        let finding =
            |detail: String| with_account(Finding::new(Check::V3, detail).day(s.day), s.account);
        let g = groups.entry(s.txn_id).or_insert(Group {
            day: s.day,
            account: s.account,
            decided: Vec::new(),
            unresolved: false,
        });
        let r = match &s.reply {
            Some(r) if r.is_final() => r,
            last => {
                g.unresolved = true;
                let last = last
                    .as_ref()
                    .map_or("no answer".to_string(), |r| format!("{r}"));
                findings.push(finding(format!(
                    "{UNRESOLVED} {} got {last} at its last attempt",
                    s.txn_id
                )));
                continue;
            }
        };
        if !s.unpredictable && !s.expected.matches(r) {
            findings.push(finding(format!(
                "{} was answered {r}, expected {}",
                s.txn_id, s.expected
            )));
        }
        if r.decided() {
            g.decided.push(r);
        }
        match answers.get(&(s.txn_id, s.body_key)) {
            None => {
                answers.insert((s.txn_id, s.body_key), r);
            }
            Some(first) if *first != r => findings.push(finding(format!(
                "{} got another final answer for the same body: {r}, first {first}",
                s.txn_id
            ))),
            Some(_) => {}
        }
    }
    for (txn_id, g) in groups {
        let got = events.get(&txn_id).map_or(&[][..], Vec::as_slice);
        let finding =
            |detail: String| with_account(Finding::new(Check::V3, detail).day(g.day), g.account);
        if !g.decided.is_empty() {
            if got.len() != 1 {
                findings.push(finding(format!(
                    "{txn_id} has {} outcome events, expected 1",
                    got.len()
                )));
            } else if let Some(r) = g.decided.iter().find(|r| !records(r, &got[0])) {
                findings.push(finding(format!(
                    "{txn_id} was answered {r}, its outcome event is {}",
                    kinds(got)
                )));
            }
        } else if g.unresolved {
            if got.len() > 1 {
                findings.push(finding(format!(
                    "{txn_id} has {} outcome events, expected at most 1",
                    got.len()
                )));
            }
        } else if !got.is_empty() {
            findings.push(finding(format!(
                "{txn_id} has outcome events ({}), expected none",
                kinds(got)
            )));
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

// ---------------------------------------------------------------------------------------------
// V4 to V9, after the drain.
// ---------------------------------------------------------------------------------------------

/// What V4 to V9 compare against: the model, the ledger's ids of its accounts, and the run's
/// transits and days.
pub struct Scope<'a> {
    pub model: &'a Model,
    pub ids: &'a BTreeMap<Uuid, i64>,
    pub transits: Vec<i32>,
    pub first: Date,
    pub last: Date,
    /// The accounts whose postings V4 and V6 compare one by one.
    pub sample: Sample,
    /// The ledger's ids of the accounts a fault of the run touched
    /// ([`crate::faults::touched_accounts`]): only these may be in a read-store check's
    /// `not_comparable` (V9).
    pub touched: BTreeSet<i64>,
}

/// A seeded sample of the accounts, by opening `txn_id` (spec, V4: "a seeded 1% sample in
/// `throughput`"): an account is in it when the SHA-256 of the run's seed and its opening
/// `txn_id`, read as a fraction of 2^64, is below `share`. The same seed gives the same sample.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Sample {
    pub seed: u64,
    pub share: f64,
}

impl Sample {
    /// Every account.
    pub fn all() -> Sample {
        Sample {
            seed: 0,
            share: 1.0,
        }
    }

    /// The profile's: its `postings_sample` share, seeded by its seed.
    pub fn of(profile: &crate::profile::Profile) -> Sample {
        Sample {
            seed: profile.seed,
            share: profile.postings_sample,
        }
    }

    pub fn holds(&self, key: Uuid) -> bool {
        if self.share >= 1.0 {
            return true;
        }
        use sha2::{Digest, Sha256};
        let mut h = Sha256::new();
        h.update(self.seed.to_le_bytes());
        h.update(key.as_bytes());
        let d = h.finalize();
        let n = u64::from_le_bytes(d[..8].try_into().expect("8 bytes"));
        (n as f64 / 18_446_744_073_709_551_616.0) < self.share
    }
}

impl Scope<'_> {
    /// Every (transit, day) of the run.
    pub fn keys(&self) -> Vec<(i32, Date)> {
        let days: Vec<Date> = self
            .first
            .series(1.day())
            .take_while(|d| *d <= self.last)
            .collect();
        self.transits
            .iter()
            .flat_map(|t| days.iter().map(move |d| (*t, *d)))
            .collect()
    }
}

/// One posting as the checks compare it; the amount normalised, so 5.0 and 5.00 are one key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Line {
    pub booking_date: Date,
    pub value_date: Date,
    pub posting_type: String,
    pub adjustment: bool,
    pub amount: Decimal,
    pub txn_id: Option<Uuid>,
}

/// One account as the consumers must hold it.
#[derive(Clone, Debug)]
pub struct TruthAccount {
    pub transit: i32,
    pub opened_on: Date,
    /// The model holds it; otherwise it is the ledger's record (V4 reports it).
    pub known: bool,
    pub postings: Vec<Line>,
    /// Its postings are compared one by one (V6): in the [`Sample`], or the ledger's record.
    pub sampled: bool,
    /// The model's last day closed (known accounts only).
    pub closed_through: Option<Date>,
}

/// What the consumers must hold: the model's accounts, and the ledger's record of any account
/// the model never opened.
#[derive(Clone, Debug)]
pub struct Truth {
    pub accounts: BTreeMap<i64, TruthAccount>,
    pub keys: Vec<(i32, Date)>,
    /// The scope's [`Scope::touched`].
    pub touched: BTreeSet<i64>,
}

/// An event's name and item for a posting (the index's "Events"), from the model's table.
fn naming(posting_type: &str, adjustment: bool) -> (String, Option<String>) {
    match lookup(&POSTING_TYPES, posting_type, PostingType::as_str) {
        Some(pt) => (
            pt.event(adjustment).as_str().to_string(),
            if adjustment {
                pt.item().map(|i| i.as_str().to_string())
            } else {
                None
            },
        ),
        None => ("unknown".to_string(), None),
    }
}

/// (event type, posting type, adjustment, item): a report's total key.
pub type TotalKey = (String, String, bool, Option<String>);
/// A total key and the value date: a report's line key.
pub type LineKey = (String, String, bool, Option<String>, Date);

fn add<K: Ord>(m: &mut BTreeMap<K, (u64, Decimal)>, k: K, amount: Decimal) {
    let e = m.entry(k).or_default();
    e.0 += 1;
    e.1 += amount;
}

impl Truth {
    pub fn new(scope: &Scope, ledger: &LedgerRead) -> Truth {
        let mut accounts = BTreeMap::new();
        let known: BTreeSet<Uuid> = scope.model.accounts().collect();
        for (key, id) in scope.ids {
            if known.contains(key) {
                let (transit, opened_on) = scope.model.opened(*key);
                let postings = scope
                    .model
                    .postings(*key)
                    .iter()
                    .map(|p| Line {
                        booking_date: p.booking_date,
                        value_date: p.value_date,
                        posting_type: p.posting_type.as_str().to_string(),
                        adjustment: p.adjustment,
                        amount: p.amount.normalize(),
                        txn_id: p.txn_id,
                    })
                    .collect();
                accounts.insert(
                    *id,
                    TruthAccount {
                        transit,
                        opened_on,
                        known: true,
                        postings,
                        sampled: scope.sample.holds(*key),
                        closed_through: scope.model.state(*key).closed_through,
                    },
                );
            } else if let Some(Some(s)) = ledger.accounts.get(id) {
                let postings = s
                    .postings
                    .iter()
                    .map(|p| Line {
                        booking_date: p.booking_date,
                        value_date: p.value_date,
                        posting_type: p.posting_type.clone(),
                        adjustment: p.adjustment,
                        amount: p.amount.normalize(),
                        txn_id: p.txn_id,
                    })
                    .collect();
                accounts.insert(
                    *id,
                    TruthAccount {
                        transit: s.transit_id,
                        opened_on: s.opened_on,
                        known: false,
                        postings,
                        sampled: true,
                        closed_through: None,
                    },
                );
            }
        }
        Truth {
            accounts,
            keys: scope.keys(),
            touched: scope.touched.clone(),
        }
    }

    /// The accounts counted in `transit` on `day`: those opened on or before it (index,
    /// "Completeness").
    pub fn counted(&self, transit: i32, day: Date) -> BTreeSet<i64> {
        self.accounts
            .iter()
            .filter(|(_, a)| a.transit == transit && a.opened_on <= day)
            .map(|(id, _)| *id)
            .collect()
    }

    fn booked(&self, transit: i32, day: Date) -> impl Iterator<Item = &Line> {
        self.accounts
            .values()
            .filter(move |a| a.transit == transit)
            .flat_map(|a| a.postings.iter())
            .filter(move |p| p.booking_date == day)
    }

    /// Count and sum per (posting type, adjustment) of the postings booked in `transit` on
    /// `day`, of the types `kept` keeps.
    pub fn totals(&self, transit: i32, day: Date, kept: impl Fn(&str) -> bool) -> Totals {
        let mut m = Totals::new();
        for p in self.booked(transit, day).filter(|p| kept(&p.posting_type)) {
            add(&mut m, (p.posting_type.clone(), p.adjustment), p.amount);
        }
        m
    }

    /// A report's totals: per (event type, posting type, adjustment, item).
    pub fn report_totals(&self, transit: i32, day: Date) -> BTreeMap<TotalKey, (u64, Decimal)> {
        let mut m = BTreeMap::new();
        for p in self.booked(transit, day) {
            let (event, item) = naming(&p.posting_type, p.adjustment);
            add(
                &mut m,
                (event, p.posting_type.clone(), p.adjustment, item),
                p.amount,
            );
        }
        m
    }

    /// A report's lines: its totals' keys with the value date.
    pub fn report_lines(&self, transit: i32, day: Date) -> BTreeMap<LineKey, (u64, Decimal)> {
        let mut m = BTreeMap::new();
        for p in self.booked(transit, day) {
            let (event, item) = naming(&p.posting_type, p.adjustment);
            add(
                &mut m,
                (
                    event,
                    p.posting_type.clone(),
                    p.adjustment,
                    item,
                    p.value_date,
                ),
                p.amount,
            );
        }
        m
    }
}

/// The differences of two count-and-sum maps, amounts compared as decimals.
fn differ<K: Ord + Clone + fmt::Debug>(
    want: &BTreeMap<K, (u64, Decimal)>,
    got: &BTreeMap<K, (u64, Decimal)>,
) -> Vec<String> {
    let keys: BTreeSet<&K> = want.keys().chain(got.keys()).collect();
    keys.into_iter()
        .filter_map(|k| {
            let w = want.get(k).copied().unwrap_or_default();
            let g = got.get(k).copied().unwrap_or_default();
            (w.0 != g.0 || w.1.normalize() != g.1.normalize()).then(|| {
                format!(
                    "{k:?}: expected {} for {}, found {} for {}",
                    w.0,
                    w.1.normalize(),
                    g.0,
                    g.1.normalize()
                )
            })
        })
        .collect()
}

/// The difference of two multisets, as text: what `want` has and `got` lacks, and the reverse.
fn bag_differ<T: Ord + Clone + fmt::Debug>(want: &[T], got: &[T]) -> Option<String> {
    let count = |items: &[T]| {
        let mut m: BTreeMap<T, i64> = BTreeMap::new();
        for i in items {
            *m.entry(i.clone()).or_default() += 1;
        }
        m
    };
    let (w, g) = (count(want), count(got));
    if w == g {
        return None;
    }
    let less = |a: &BTreeMap<T, i64>, b: &BTreeMap<T, i64>| -> Vec<String> {
        a.iter()
            .filter_map(|(k, n)| {
                let m = b.get(k).copied().unwrap_or(0);
                (*n > m).then(|| format!("{} × {k:?}", n - m))
            })
            .collect()
    };
    Some(format!(
        "missing [{}]; unexpected [{}]",
        less(&w, &g).join(", "),
        less(&g, &w).join(", ")
    ))
}

fn ids(set: impl IntoIterator<Item = i64>) -> String {
    let v: Vec<String> = set.into_iter().map(|i| i.to_string()).collect();
    format!("[{}]", v.join(", "))
}

/// V4 (spec): the ledger, through contract 3, for every account. Its `version` and `last_hash`
/// equal the last version observed and the hash of its original bytes; its positions,
/// `open_day` and `failed_through` equal the model's, and, for the accounts in the scope's
/// [`Sample`], its postings from the first day too. An account
/// the ledger holds and the model never opened is one finding.
pub fn ledger(scope: &Scope, outputs: &Outputs) -> Vec<Finding> {
    let mut findings: Vec<Finding> = outputs
        .ledger
        .errors
        .iter()
        .map(|e| Finding::new(Check::V4, format!("reading the ledger: {e}")))
        .collect();
    let known: BTreeSet<Uuid> = scope.model.accounts().collect();
    for key in known.iter().filter(|k| !scope.ids.contains_key(k)) {
        findings.push(Finding::new(
            Check::V4,
            format!("the account opened by {key} has no ledger id: its opening was never observed"),
        ));
    }
    for (key, id) in scope.ids {
        let Some(read) = outputs.ledger.accounts.get(id) else {
            continue; // its read failed: an error above
        };
        let Some(s) = read else {
            findings.push(Finding::new(Check::V4, "not in the ledger").account(*id));
            continue;
        };
        let mut diffs = Vec::new();
        match outputs.observed.ends.get(id) {
            Some((version, hash)) => {
                if s.version != *version {
                    diffs.push(format!(
                        "version {}, the last observed is {version}",
                        s.version
                    ));
                }
                if s.last_hash.as_deref() != Some(hash.as_str()) {
                    diffs.push(format!(
                        "last_hash {:?}, the last observed version's is {hash}",
                        s.last_hash
                    ));
                }
            }
            None => diffs.push("no event of it was observed".to_string()),
        }
        if !known.contains(key) {
            findings.push(
                Finding::new(
                    Check::V4,
                    format!(
                        "the ledger holds an account the model never opened: opened on {} by \
                         {key}, at version {}",
                        s.opened_on, s.version
                    ),
                )
                .account(*id)
                .transit(s.transit_id),
            );
        } else {
            let m = scope.model;
            let (transit, opened_on) = m.opened(*key);
            if (s.transit_id, s.opened_on) != (transit, opened_on) {
                diffs.push(format!(
                    "transit {} opened on {}, expected transit {transit} opened on {opened_on}",
                    s.transit_id, s.opened_on
                ));
            }
            let ledger: BTreeMap<&str, Decimal> =
                s.positions.iter().map(|(n, v)| (n.as_str(), *v)).collect();
            let model = m.positions(*key).by_name();
            for (name, want) in model {
                match ledger.get(name) {
                    Some(got) if got == &want => {}
                    got => diffs.push(format!("{name} {got:?}, expected {want}")),
                }
            }
            for name in ledger.keys() {
                if !model.iter().any(|(n, _)| n == name) {
                    diffs.push(format!("a position {name} the model does not know"));
                }
            }
            let state = m.state(*key);
            if s.open_day != state.open_day {
                diffs.push(format!(
                    "open_day {}, expected {}",
                    s.open_day, state.open_day
                ));
            }
            if s.failed_through != state.failed_through {
                diffs.push(format!(
                    "failed_through {:?}, expected {:?}",
                    s.failed_through, state.failed_through
                ));
            }
            let want: Vec<Line> = m
                .postings(*key)
                .iter()
                .filter(|_| scope.sample.holds(*key))
                .filter(|p| p.booking_date >= scope.first)
                .map(|p| Line {
                    booking_date: p.booking_date,
                    value_date: p.value_date,
                    posting_type: p.posting_type.as_str().to_string(),
                    adjustment: p.adjustment,
                    amount: p.amount.normalize(),
                    txn_id: p.txn_id,
                })
                .collect();
            let got: Vec<Line> = s
                .postings
                .iter()
                .map(|p| Line {
                    booking_date: p.booking_date,
                    value_date: p.value_date,
                    posting_type: p.posting_type.clone(),
                    adjustment: p.adjustment,
                    amount: p.amount.normalize(),
                    txn_id: p.txn_id,
                })
                .collect();
            // postings for the sampled accounts only; positions and versions for every one
            if scope.sample.holds(*key)
                && let Some(d) = bag_differ(&want, &got)
            {
                diffs.push(format!("postings: {d}"));
            }
        }
        if !diffs.is_empty() {
            findings.push(
                Finding::new(Check::V4, diffs.join("; "))
                    .account(*id)
                    .transit(s.transit_id),
            );
        }
    }
    findings
}

/// V5 (spec): the set of (event, SHA-256) in the archive equals the set `observe` saw, the
/// rewritten copy included; `archiver::audit::check` over every row finds nothing (the allowed
/// rewrite is marked by [`Allowed`]).
pub fn archive(outputs: &Outputs) -> Vec<Finding> {
    let a = &outputs.archive;
    let mut findings: Vec<Finding> = a
        .errors
        .iter()
        .map(|e| Finding::new(Check::V5, format!("reading the archive: {e}")))
        .collect();
    let seen = &outputs.observed.copies;
    let show = |set: Vec<&crate::observe::Copy>| {
        let all: Vec<String> = set
            .iter()
            .map(|(acc, v, h)| format!("{acc}:{v} {}", crate::observe::hex(h)))
            .collect();
        if all.len() > 5 {
            format!("{} … ({} in all)", all[..5].join(", "), all.len())
        } else {
            all.join(", ")
        }
    };
    let missing: Vec<&crate::observe::Copy> = seen.difference(&a.events).collect();
    if !missing.is_empty() {
        findings.push(Finding::new(
            Check::V5,
            format!("observed, not archived: {}", show(missing)),
        ));
    }
    let extra: Vec<&crate::observe::Copy> = a.events.difference(seen).collect();
    if !extra.is_empty() {
        findings.push(Finding::new(
            Check::V5,
            format!("archived, never observed: {}", show(extra)),
        ));
    }
    for f in &a.audit {
        let (account, detail) = match f {
            archiver::audit::Finding::Rewritten {
                account_id,
                version,
                hashes,
            } => (
                *account_id,
                format!(
                    "the audit: version {version} rewritten ({})",
                    hashes.join(", ")
                ),
            ),
            archiver::audit::Finding::Gap {
                account_id,
                after,
                next,
            } => (
                *account_id,
                format!("the audit: no version between {after} and {next}"),
            ),
            archiver::audit::Finding::BrokenLink {
                account_id,
                version,
            } => (
                *account_id,
                format!("the audit: version {version}'s prev_hash links to nothing archived"),
            ),
        };
        findings.push(Finding::new(Check::V5, detail).account(account));
    }
    findings
}

fn kept(posting_type: &str) -> bool {
    readstore::body::KEPT_POSTING_TYPES.contains(&posting_type)
}

/// V6 (spec, contract 5's fields): each account's `progress` has the ledger's `last` and
/// `failed_through`, the model's `closed_through`, its transit, and is not diverged; its
/// postings are the kept postings; per (transit, booking day) the count and sum per (posting
/// type, adjustment) equal the truth's for the kept types.
pub fn read_store(truth: &Truth, rs: &ReadStoreRead, ledger: &LedgerRead) -> Vec<Finding> {
    let mut findings: Vec<Finding> = rs
        .errors
        .iter()
        .map(|e| Finding::new(Check::V6, format!("reading the read store: {e}")))
        .collect();
    for (id, a) in &truth.accounts {
        let Some(p) = rs.accounts.get(id) else {
            findings.push(
                Finding::new(Check::V6, "not in the read store")
                    .account(*id)
                    .transit(a.transit),
            );
            continue;
        };
        let mut diffs = Vec::new();
        if p.transit_id != Some(a.transit) {
            diffs.push(format!(
                "transit_id {:?}, expected {}",
                p.transit_id, a.transit
            ));
        }
        if let Some(Some(s)) = ledger.accounts.get(id) {
            if p.last != s.version {
                diffs.push(format!("last {}, the ledger's is {}", p.last, s.version));
            }
            if p.failed_through != s.failed_through {
                diffs.push(format!(
                    "failed_through {:?}, the ledger's is {:?}",
                    p.failed_through, s.failed_through
                ));
            }
        }
        if a.known && p.closed_through != a.closed_through {
            diffs.push(format!(
                "closed_through {:?}, expected {:?}",
                p.closed_through, a.closed_through
            ));
        }
        if let Some(d) = &p.diverged {
            diffs.push(format!("diverged: {d:?}"));
        }
        let key = |day: Date, pt: &str, adj: bool, amount: Decimal| {
            (day, pt.to_string(), adj, amount.normalize())
        };
        let want: Vec<_> = a
            .postings
            .iter()
            .filter(|l| kept(&l.posting_type))
            .map(|l| key(l.booking_date, &l.posting_type, l.adjustment, l.amount))
            .collect();
        let stored = rs.postings.get(id).map(Vec::as_slice).unwrap_or_default();
        let got: Vec<_> = stored
            .iter()
            .map(|p| key(p.booking_date, &p.posting_type, p.adjustment, p.amount))
            .collect();
        // one by one for the sampled accounts (spec, V6: "per-account postings as V4")
        if a.sampled
            && let Some(d) = bag_differ(&want, &got)
        {
            diffs.push(format!("postings: {d}"));
        }
        if let Some(p) = stored.iter().find(|p| p.transit_id != a.transit) {
            diffs.push(format!("a posting of transit {}", p.transit_id));
        }
        if !diffs.is_empty() {
            findings.push(
                Finding::new(Check::V6, diffs.join("; "))
                    .account(*id)
                    .transit(a.transit),
            );
        }
    }
    let unknown: BTreeSet<i64> = rs
        .accounts
        .keys()
        .chain(rs.postings.keys())
        .filter(|id| !truth.accounts.contains_key(id))
        .copied()
        .collect();
    for id in unknown {
        findings.push(
            Finding::new(Check::V6, "an account the ledger's events never opened").account(id),
        );
    }
    for (t, d) in &truth.keys {
        let want = truth.totals(*t, *d, kept);
        let got = rs.totals.get(&(*t, *d)).cloned().unwrap_or_default();
        let diffs = differ(&want, &got);
        if !diffs.is_empty() {
            findings.push(
                Finding::new(Check::V6, format!("totals: {}", diffs.join("; ")))
                    .transit(*t)
                    .day(*d),
            );
        }
    }
    findings
}

/// V7 (spec, contract 5): every (transit, day) has a manifest; each file's length and SHA-256
/// match it; `accounts` are the accounts counted on the day; `accounts_failed` is empty (each
/// listed account a finding of its own, for [`Allowed`]); the totals per (posting type,
/// adjustment) of `details.parquet` equal the truth's.
pub fn gl(truth: &Truth, gl: &GlRead) -> Vec<Finding> {
    let mut findings: Vec<Finding> = gl
        .errors
        .iter()
        .map(|e| Finding::new(Check::V7, format!("reading the GL: {e}")))
        .collect();
    for (t, d) in &truth.keys {
        let at = |f: Finding| f.transit(*t).day(*d);
        let Some(Some(g)) = gl.days.get(&(*t, *d)) else {
            findings.push(at(Finding::new(Check::V7, "no _manifest.json")));
            continue;
        };
        for e in &g.errors {
            findings.push(at(Finding::new(Check::V7, e.clone())));
        }
        if !g.damaged.is_empty() {
            findings.push(at(Finding::new(
                Check::V7,
                format!("damaged: {}", g.damaged.join("; ")),
            )));
        }
        let want = truth.counted(*t, *d);
        let got: BTreeSet<i64> = g.accounts.iter().copied().collect();
        if want != got {
            findings.push(at(Finding::new(
                Check::V7,
                format!(
                    "accounts: missing {}, unexpected {}",
                    ids(want.difference(&got).copied()),
                    ids(got.difference(&want).copied())
                ),
            )));
        }
        for a in &g.accounts_failed {
            findings.push(at(Finding::new(Check::V7, "in accounts_failed").account(*a)));
        }
        if g.damaged.is_empty() {
            let diffs = differ(&truth.totals(*t, *d, |_| true), &g.totals);
            if !diffs.is_empty() {
                findings.push(at(Finding::new(
                    Check::V7,
                    format!("totals: {}", diffs.join("; ")),
                )));
            }
        }
    }
    findings
}

/// V8 (spec): every (transit, day) has `day-end.json`, of that transit and day;
/// `accounts.counted` is the number counted; its totals and lines equal the truth's.
pub fn report(truth: &Truth, recon: &ReconRead) -> Vec<Finding> {
    let mut findings: Vec<Finding> = recon
        .errors
        .iter()
        .map(|e| Finding::new(Check::V8, format!("reading reconciliation's objects: {e}")))
        .collect();
    for (t, d) in &truth.keys {
        let at = |f: Finding| f.transit(*t).day(*d);
        let Some(r) = recon.days.get(&(*t, *d)).and_then(|r| r.report.as_ref()) else {
            findings.push(at(Finding::new(Check::V8, "no day-end.json")));
            continue;
        };
        if (r.transit_id, r.day) != (*t, *d) {
            findings.push(at(Finding::new(
                Check::V8,
                format!("the report is of transit {} on {}", r.transit_id, r.day),
            )));
        }
        let counted = truth.counted(*t, *d).len();
        if r.accounts.counted as usize != counted {
            findings.push(at(Finding::new(
                Check::V8,
                format!(
                    "accounts.counted {}, expected {counted}",
                    r.accounts.counted
                ),
            )));
        }
        let mut got = BTreeMap::new();
        for x in &r.totals {
            let e: &mut (u64, Decimal) = got
                .entry((
                    x.event_type.clone(),
                    x.posting_type.clone(),
                    x.adjustment,
                    x.item.clone(),
                ))
                .or_default();
            e.0 += x.count;
            e.1 += x.amount;
        }
        let diffs = differ(&truth.report_totals(*t, *d), &got);
        if !diffs.is_empty() {
            findings.push(at(Finding::new(
                Check::V8,
                format!("totals: {}", diffs.join("; ")),
            )));
        }
        let mut got = BTreeMap::new();
        for x in &r.lines {
            let e: &mut (u64, Decimal) = got
                .entry((
                    x.event_type.clone(),
                    x.posting_type.clone(),
                    x.adjustment,
                    x.item.clone(),
                    x.value_date,
                ))
                .or_default();
            e.0 += x.count;
            e.1 += x.amount;
        }
        let diffs = differ(&truth.report_lines(*t, *d), &got);
        if !diffs.is_empty() {
            findings.push(at(Finding::new(
                Check::V8,
                format!("lines: {}", diffs.join("; ")),
            )));
        }
    }
    findings
}

/// V9 (spec): every (transit, day) has `checks-readstore.json` and `checks-gl.json`, of that
/// transit and day. These are empty: `positions`, `postings` and `unknown_accounts` of the read
/// store's; `differences`, `missing_accounts`, `unknown_accounts` and `damaged` of the GL's; and
/// `rules_mismatch` is false. A finding naming one account carries it. `not_comparable` is not a
/// finding, but an account in it that no fault touched ([`Truth::touched`]) is one: an account
/// no fault touched always closes on time and is never repaired.
pub fn checks(truth: &Truth, recon: &ReconRead) -> Vec<Finding> {
    let mut findings = Vec::new();
    for (t, d) in &truth.keys {
        let at = |f: Finding| f.transit(*t).day(*d);
        let day = recon.days.get(&(*t, *d));
        match day.and_then(|r| r.readstore.as_ref()) {
            None => findings.push(at(Finding::new(Check::V9, "no checks-readstore.json"))),
            Some(c) => {
                if (c.transit_id, c.day) != (*t, *d) {
                    findings.push(at(Finding::new(
                        Check::V9,
                        format!(
                            "checks-readstore is of transit {} on {}",
                            c.transit_id, c.day
                        ),
                    )));
                }
                for p in &c.positions {
                    findings.push(at(Finding::new(
                        Check::V9,
                        format!(
                            "checks-readstore: position {} at {}: ledger {:?}, store {:?}",
                            p.position, p.as_of, p.ledger, p.store
                        ),
                    )
                    .account(p.account_id)));
                }
                for p in &c.postings {
                    findings.push(at(Finding::new(
                        Check::V9,
                        format!(
                            "checks-readstore: postings {} (adjustment {}): ledger {} for {}, \
                             store {} for {}",
                            p.posting_type,
                            p.adjustment,
                            p.count,
                            p.amount,
                            p.store_count,
                            p.store_amount
                        ),
                    )
                    .account(p.account_id)));
                }
                for a in &c.unknown_accounts {
                    findings.push(at(Finding::new(
                        Check::V9,
                        "checks-readstore: in unknown_accounts",
                    )
                    .account(*a)));
                }
                for a in c
                    .not_comparable
                    .iter()
                    .filter(|a| !truth.touched.contains(a))
                {
                    findings.push(at(Finding::new(
                        Check::V9,
                        "checks-readstore: in not_comparable, and no fault touched it",
                    )
                    .account(*a)));
                }
            }
        }
        match day.and_then(|r| r.gl.as_ref()) {
            None => findings.push(at(Finding::new(Check::V9, "no checks-gl.json"))),
            Some(c) => {
                if (c.transit_id, c.day) != (*t, *d) {
                    findings.push(at(Finding::new(
                        Check::V9,
                        format!("checks-gl is of transit {} on {}", c.transit_id, c.day),
                    )));
                }
                if c.rules_mismatch {
                    findings.push(at(Finding::new(Check::V9, "checks-gl: rules_mismatch")));
                }
                for x in &c.differences {
                    findings.push(at(Finding::new(
                        Check::V9,
                        format!(
                            "checks-gl: {} ledger debit {} credit {} legs {}, GL debit {} \
                             credit {} legs {}",
                            x.gl_account,
                            x.debit,
                            x.credit,
                            x.legs,
                            x.gl_debit,
                            x.gl_credit,
                            x.gl_legs
                        ),
                    )
                    .account(x.account_id)));
                }
                for a in &c.missing_accounts {
                    findings.push(at(Finding::new(
                        Check::V9,
                        "checks-gl: in missing_accounts",
                    )
                    .account(*a)));
                }
                for a in &c.unknown_accounts {
                    findings.push(at(Finding::new(
                        Check::V9,
                        "checks-gl: in unknown_accounts",
                    )
                    .account(*a)));
                }
                if !c.damaged.is_empty() {
                    findings.push(at(Finding::new(
                        Check::V9,
                        format!("checks-gl: damaged {:?}", c.damaged),
                    )));
                }
            }
        }
    }
    findings
}

/// V4 to V9 over what was read.
pub fn outputs(scope: &Scope, outputs: &Outputs) -> Vec<Finding> {
    let truth = Truth::new(scope, &outputs.ledger);
    let mut findings = ledger(scope, outputs);
    findings.extend(archive(outputs));
    findings.extend(read_store(&truth, &outputs.readstore, &outputs.ledger));
    findings.extend(gl(&truth, &outputs.gl));
    findings.extend(report(&truth, &outputs.recon));
    findings.extend(checks(&truth, &outputs.recon));
    findings
}
