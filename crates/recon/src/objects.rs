//! The three objects recon by query writes for each transit day (spec "The three objects"):
//! `reports/dt=D/transit=T/{day-end,checks-readstore,checks-gl}.json`. Every list is sorted by
//! the code that builds it, so equal inputs give equal bytes.
use jiff::civil::Date;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// One of the three objects of a transit day.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Object {
    DayEnd,
    ChecksReadstore,
    ChecksGl,
}

impl Object {
    pub const ALL: [Object; 3] = [Object::DayEnd, Object::ChecksReadstore, Object::ChecksGl];

    /// The object's file name.
    pub fn file_name(self) -> &'static str {
        match self {
            Object::DayEnd => "day-end.json",
            Object::ChecksReadstore => "checks-readstore.json",
            Object::ChecksGl => "checks-gl.json",
        }
    }

    /// The object for a file name; `None` for any other file.
    pub fn from_file_name(name: &str) -> Option<Object> {
        Object::ALL.into_iter().find(|o| o.file_name() == name)
    }

    /// `reports/dt=D/transit=T/<file name>`.
    pub fn path(self, transit: i32, day: Date) -> String {
        format!("reports/dt={day}/transit={transit}/{}", self.file_name())
    }

    /// The (transit, day, object) of a path [`Object::path`] built; `None` for any other key,
    /// including one not in canonical form (such as `transit=01` or `transit=+1`).
    pub fn parse_path(path: &str) -> Option<(i32, Date, Object)> {
        let rest = path.strip_prefix("reports/dt=")?;
        let (day, rest) = rest.split_once("/transit=")?;
        let (transit, name) = rest.split_once('/')?;
        let (t, d, o) = (
            transit.parse().ok()?,
            day.parse().ok()?,
            Object::from_file_name(name)?,
        );
        (o.path(t, d) == path).then_some((t, d, o))
    }
}

fn bytes<T: Serialize>(v: &T) -> Vec<u8> {
    serde_json::to_vec_pretty(v).expect("an object serialises")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Counted {
    pub counted: u64,
}

/// A line of `day-end.json`: keyed by (`posting_type`, `adjustment`, `value_date`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Line {
    pub event_type: String,
    pub posting_type: String,
    pub adjustment: bool,
    pub item: Option<String>,
    pub value_date: Date,
    pub count: u64,
    pub amount: Decimal,
}

/// A total of `day-end.json`: keyed by (`posting_type`, `adjustment`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Total {
    pub event_type: String,
    pub posting_type: String,
    pub adjustment: bool,
    pub item: Option<String>,
    pub count: u64,
    pub amount: Decimal,
}

/// `day-end.json`: the day close, from the ledger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DayEnd {
    pub transit_id: i32,
    pub day: Date,
    pub accounts: Counted,
    pub lines: Vec<Line>,
    pub totals: Vec<Total>,
}

impl DayEnd {
    pub fn path(&self) -> String {
        Object::DayEnd.path(self.transit_id, self.day)
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        bytes(self)
    }
}

/// A position of an account whose ledger and read-store values differ at X. A position absent
/// on one side is `None` there.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct PositionFinding {
    pub account_id: i64,
    pub as_of: Date,
    pub position: String,
    pub ledger: Option<Decimal>,
    pub store: Option<Decimal>,
}

/// An account's postings of one (`posting_type`, `adjustment`) booked on D, where the ledger
/// and the read store differ.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct PostingFinding {
    pub account_id: i64,
    pub posting_type: String,
    pub adjustment: bool,
    pub count: u64,
    pub amount: Decimal,
    pub store_count: u64,
    pub store_amount: Decimal,
}

/// `checks-readstore.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadstoreCheck {
    pub source: String,
    pub transit_id: i32,
    pub day: Date,
    /// The counted accounts whose positions were compared.
    pub compared: u64,
    /// The counted accounts whose positions could not be compared at their X.
    pub not_comparable: Vec<i64>,
    pub positions: Vec<PositionFinding>,
    pub postings: Vec<PostingFinding>,
    /// Read-store documents of the transit that the ledger does not have.
    pub unknown_accounts: Vec<i64>,
}

impl ReadstoreCheck {
    pub fn path(&self) -> String {
        Object::ChecksReadstore.path(self.transit_id, self.day)
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        bytes(self)
    }

    /// The accounts with a position or posting finding: those the pass confirms.
    pub fn flagged(&self) -> BTreeSet<i64> {
        self.positions
            .iter()
            .map(|p| p.account_id)
            .chain(self.postings.iter().map(|p| p.account_id))
            .collect()
    }
}

/// An (`account_id`, `gl_account`) whose sums from the ledger and the GL's differ.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct GlDifference {
    pub account_id: i64,
    pub gl_account: String,
    pub debit: Decimal,
    pub credit: Decimal,
    pub legs: i64,
    pub gl_debit: Decimal,
    pub gl_credit: Decimal,
    pub gl_legs: i64,
}

/// `checks-gl.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GlCheck {
    pub source: String,
    pub transit_id: i32,
    pub day: Date,
    /// The SHA-256 of recon's rules file.
    pub rules: String,
    pub differences: Vec<GlDifference>,
    /// Counted by the ledger, not by the GL's manifest.
    pub missing_accounts: Vec<i64>,
    /// In the GL's manifest, not counted by the ledger.
    pub unknown_accounts: Vec<i64>,
    pub rules_mismatch: bool,
    pub damaged: Vec<String>,
}

impl GlCheck {
    pub fn path(&self) -> String {
        Object::ChecksGl.path(self.transit_id, self.day)
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        bytes(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn d(s: &str) -> Date {
        s.parse().unwrap()
    }

    fn text(bytes: Vec<u8>) -> String {
        String::from_utf8(bytes).unwrap()
    }

    /// The spec's `day-end.json` example: every field, in order, with decimals as strings.
    #[test]
    fn day_end_serialises_to_the_spec_shape() {
        let o = DayEnd {
            transit_id: 1,
            day: d("2027-02-02"),
            accounts: Counted { counted: 3 },
            lines: vec![Line {
                event_type: "deposited".into(),
                posting_type: "deposit".into(),
                adjustment: false,
                item: None,
                value_date: d("2027-01-30"),
                count: 1,
                amount: dec!(200),
            }],
            totals: vec![Total {
                event_type: "month_end_adjusted".into(),
                posting_type: "fee".into(),
                adjustment: true,
                item: Some("fee_charged".into()),
                count: 4,
                amount: dec!(-9.5),
            }],
        };
        let expected = r#"{
  "transit_id": 1,
  "day": "2027-02-02",
  "accounts": {
    "counted": 3
  },
  "lines": [
    {
      "event_type": "deposited",
      "posting_type": "deposit",
      "adjustment": false,
      "item": null,
      "value_date": "2027-01-30",
      "count": 1,
      "amount": "200"
    }
  ],
  "totals": [
    {
      "event_type": "month_end_adjusted",
      "posting_type": "fee",
      "adjustment": true,
      "item": "fee_charged",
      "count": 4,
      "amount": "-9.5"
    }
  ]
}"#;
        assert_eq!(text(o.to_bytes()), expected);
    }

    /// The spec's `checks-readstore.json` example.
    #[test]
    fn checks_readstore_serialises_to_the_spec_shape() {
        let o = ReadstoreCheck {
            source: "readstore".into(),
            transit_id: 1,
            day: d("2027-02-02"),
            compared: 4998,
            not_comparable: vec![17, 230],
            positions: vec![PositionFinding {
                account_id: 42,
                as_of: d("2027-02-02"),
                position: "balance".into(),
                ledger: Some(dec!(100.00)),
                store: None,
            }],
            postings: vec![PostingFinding {
                account_id: 42,
                posting_type: "withdrawal".into(),
                adjustment: false,
                count: 1,
                amount: dec!(-5.00),
                store_count: 0,
                store_amount: dec!(0),
            }],
            unknown_accounts: vec![7],
        };
        let expected = r#"{
  "source": "readstore",
  "transit_id": 1,
  "day": "2027-02-02",
  "compared": 4998,
  "not_comparable": [
    17,
    230
  ],
  "positions": [
    {
      "account_id": 42,
      "as_of": "2027-02-02",
      "position": "balance",
      "ledger": "100.00",
      "store": null
    }
  ],
  "postings": [
    {
      "account_id": 42,
      "posting_type": "withdrawal",
      "adjustment": false,
      "count": 1,
      "amount": "-5.00",
      "store_count": 0,
      "store_amount": "0"
    }
  ],
  "unknown_accounts": [
    7
  ]
}"#;
        assert_eq!(text(o.to_bytes()), expected);
    }

    /// The spec's `checks-gl.json` example.
    #[test]
    fn checks_gl_serialises_to_the_spec_shape() {
        let o = GlCheck {
            source: "gl".into(),
            transit_id: 1,
            day: d("2027-02-02"),
            rules: "abc123".into(),
            differences: vec![GlDifference {
                account_id: 42,
                gl_account: "2100-deposits".into(),
                debit: dec!(0),
                credit: dec!(200),
                legs: 1,
                gl_debit: dec!(0),
                gl_credit: dec!(0),
                gl_legs: 0,
            }],
            missing_accounts: vec![5],
            unknown_accounts: vec![6],
            rules_mismatch: false,
            damaged: vec!["accounts.parquet".into()],
        };
        let expected = r#"{
  "source": "gl",
  "transit_id": 1,
  "day": "2027-02-02",
  "rules": "abc123",
  "differences": [
    {
      "account_id": 42,
      "gl_account": "2100-deposits",
      "debit": "0",
      "credit": "200",
      "legs": 1,
      "gl_debit": "0",
      "gl_credit": "0",
      "gl_legs": 0
    }
  ],
  "missing_accounts": [
    5
  ],
  "unknown_accounts": [
    6
  ],
  "rules_mismatch": false,
  "damaged": [
    "accounts.parquet"
  ]
}"#;
        assert_eq!(text(o.to_bytes()), expected);
    }

    #[test]
    fn paths_round_trip_and_other_keys_are_not_objects() {
        let d: Date = "2027-02-02".parse().unwrap();
        for o in Object::ALL {
            let p = o.path(3, d);
            assert!(p.starts_with("reports/dt=2027-02-02/transit=3/"));
            assert_eq!(Object::parse_path(&p), Some((3, d, o)));
        }
        assert_eq!(
            Object::ChecksGl.path(1, d),
            "reports/dt=2027-02-02/transit=1/checks-gl.json"
        );
        for other in [
            "reports/dt=2027-02-02/audit.json",
            "reports/dt=2027-02-02/transit=1/late/7.json",
            "reports/dt=x/transit=1/day-end.json",
            "reports/dt=2027-02-02/transit=01/day-end.json",
            "reports/dt=2027-02-02/transit=+1/day-end.json",
            "reports/dt=2027-2-2/transit=1/day-end.json",
            "checkpoint.json",
        ] {
            assert_eq!(Object::parse_path(other), None, "{other}");
        }
    }
}
