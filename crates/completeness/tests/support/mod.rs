//! Events as JSON bytes, built the way the ledger writes them, so that each test's hash is
//! `ledger::events::hash` of bytes it can see.
#![allow(dead_code)]
use completeness::{AccountProgress, Event};
use jiff::civil::Date;
use jiff::{SignedDuration, Timestamp};
use ledger::repair::AccountSnapshot;
use serde_json::{Map, Value, json};

pub const ACCOUNT: i64 = 7;

pub fn d(s: &str) -> Date {
    s.parse().unwrap()
}

pub fn ts(s: &str) -> Timestamp {
    s.parse().unwrap()
}

/// An ordinary instant: 2027-01-04T10:00Z.
pub fn t0() -> Timestamp {
    ts("2027-01-04T10:00:00Z")
}

pub fn days(n: i64) -> SignedDuration {
    SignedDuration::from_hours(24 * n)
}

/// One event of account 7 in transit 1, booked on 4 January 2027, as the ledger would write it.
#[derive(Debug, Clone)]
pub struct Ev {
    pub account_id: i64,
    pub transit_id: i32,
    pub version: i64,
    pub event_type: String,
    pub booking_date: Date,
    pub prev_hash: Option<String>,
    pub fields: Map<String, Value>,
    pub without: Vec<&'static str>,
}

impl Ev {
    pub fn new(version: i64, event_type: &str) -> Ev {
        Ev {
            account_id: ACCOUNT,
            transit_id: 1,
            version,
            event_type: event_type.into(),
            booking_date: d("2027-01-04"),
            prev_hash: None,
            fields: Map::new(),
            without: Vec::new(),
        }
    }

    pub fn prev(mut self, h: &str) -> Ev {
        self.prev_hash = Some(h.into());
        self
    }

    pub fn transit(mut self, t: i32) -> Ev {
        self.transit_id = t;
        self
    }

    pub fn on(mut self, booking_date: &str) -> Ev {
        self.booking_date = d(booking_date);
        self
    }

    /// Sets a field, overriding an envelope field of the same name.
    pub fn set(mut self, k: &str, v: Value) -> Ev {
        self.fields.insert(k.into(), v);
        self
    }

    /// Leaves a field out of the bytes.
    pub fn without(mut self, k: &'static str) -> Ev {
        self.without.push(k);
        self
    }

    pub fn bytes(&self) -> Vec<u8> {
        let mut m = Map::new();
        m.insert(
            "event_id".into(),
            json!(format!("{}:{}", self.account_id, self.version)),
        );
        m.insert("event_type".into(), json!(self.event_type));
        m.insert("account_id".into(), json!(self.account_id));
        m.insert("transit_id".into(), json!(self.transit_id));
        m.insert("version".into(), json!(self.version));
        m.insert("booking_date".into(), json!(self.booking_date.to_string()));
        m.insert("recorded_at".into(), json!("2027-01-04T10:00:00Z"));
        m.insert("prev_hash".into(), json!(self.prev_hash));
        for (k, v) in &self.fields {
            m.insert(k.clone(), v.clone());
        }
        for k in &self.without {
            m.remove(*k);
        }
        Value::Object(m).to_string().into_bytes()
    }

    pub fn event(&self) -> Event {
        Event::parse(&self.bytes()).unwrap()
    }
}

pub fn opened(version: i64) -> Ev {
    Ev::new(version, "account_opened")
        .on("2027-01-01")
        .set("product", json!("savings"))
        .set("product_version", json!(2))
        .set("opened_on", json!("2027-01-01"))
        .set("txn_id", json!("0190c2a4-0000-7000-8000-000000000000"))
}

pub fn deposit(version: i64) -> Ev {
    Ev::new(version, "deposited")
        .set("value_date", json!("2027-01-04"))
        .set("posting_type", json!("deposit"))
        .set("amount", json!("100.00"))
        .set("adjustment", json!(false))
        .set("sequence", json!(version))
}

pub fn day_closed(version: i64, day: &str) -> Ev {
    Ev::new(version, "day_closed")
        .set("day", json!(day))
        .set("positions", json!({ "balance": "100.00" }))
        .set("late", json!(false))
}

pub fn day_end_failed(version: i64, day: &str, since: &str) -> Ev {
    Ev::new(version, "day_end_failed")
        .set("day", json!(day))
        .set("since", json!(since))
        .set("reason", json!("engine error"))
}

/// `evs` with each one's `prev_hash` set to the hash of the one before (the first keeps its
/// own), parsed.
pub fn linked(evs: Vec<Ev>) -> Vec<Event> {
    let mut out: Vec<Event> = Vec::new();
    for mut e in evs {
        if let Some(p) = out.last() {
            e.prev_hash = Some(p.hash.clone());
        }
        out.push(e.event());
    }
    out
}

/// The opening and `n − 1` deposits, linked, all seen at `t0`.
pub fn chain(n: i64) -> Vec<Event> {
    let mut evs = vec![opened(1)];
    evs.extend((2..=n).map(deposit));
    linked(evs)
}

/// A record holding `chain(n)`, every version applied and seen at `t0`.
pub fn held(n: i64) -> (AccountProgress, Vec<Event>) {
    let evs = chain(n);
    let mut p = AccountProgress::new(ACCOUNT);
    for e in &evs {
        p.apply(e, t0());
    }
    (p, evs)
}

/// The ledger's read of account 7 (transit 1, savings version 2, opened 1 January) at
/// `version`, open on `open_day`.
pub fn snapshot(version: i64, last_hash: Option<&str>, open_day: &str) -> AccountSnapshot {
    AccountSnapshot {
        account_id: ACCOUNT,
        transit_id: 1,
        product: "savings".into(),
        product_version: 2,
        opened_on: d("2027-01-01"),
        open_day: d(open_day),
        failed_day: None,
        failed_through: None,
        version,
        last_hash: last_hash.map(String::from),
        positions: Vec::new(),
        postings: Vec::new(),
    }
}
