//! The files of one transit day (plan 8, "Writing a day"): `details.parquet`,
//! `accounts.parquet`, `totals.parquet` and `_manifest.json`, built in memory.
use crate::GlError;
use crate::line::Line;
use crate::rules::Entry;
use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, Int32Array, Int64Array, RecordBatch,
    StringArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use jiff::civil::Date;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use rust_decimal::Decimal;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Money columns: `decimal(38, 10)`.
pub const PRECISION: u8 = 38;
pub const SCALE: i8 = 10;

/// The names of the day's objects, the manifest last.
pub const DETAILS: &str = "details.parquet";
pub const ACCOUNTS: &str = "accounts.parquet";
pub const TOTALS: &str = "totals.parquet";
pub const MANIFEST: &str = "_manifest.json";

/// Where transit `transit`'s day `day` is written.
pub fn prefix(transit: i32, day: Date) -> String {
    format!("gl/dt={day}/transit={transit}")
}

/// The ids, ascending, of the transit's accounts counted on the day (contract 4's `counts_on`),
/// and of those announced failed for it (`announced_failed_for`; contract 5).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Counts {
    pub accounts: Vec<i64>,
    pub accounts_failed: Vec<i64>,
}

/// A day's objects, as bytes.
#[derive(Debug, Clone, PartialEq)]
pub struct Day {
    pub details: Bytes,
    pub accounts: Bytes,
    pub totals: Bytes,
    pub manifest: Bytes,
}

impl Day {
    /// The objects in the order they are put: the files, then the manifest.
    pub fn objects(&self) -> [(&'static str, &Bytes); 4] {
        [
            (DETAILS, &self.details),
            (ACCOUNTS, &self.accounts),
            (TOTALS, &self.totals),
            (MANIFEST, &self.manifest),
        ]
    }
}

const EPOCH: Date = Date::constant(1970, 1, 1);

fn days(d: Date) -> i32 {
    EPOCH.until(d).expect("days between two dates").get_days()
}

/// `d` as a `decimal(38, 10)` mantissa; more than 10 decimals is an error, never rounded.
fn money(d: Decimal) -> Result<i128, GlError> {
    let n = d.normalize();
    if n.scale() > SCALE as u32 {
        return Err(GlError::Precision(d.to_string()));
    }
    let mut r = n;
    r.rescale(SCALE as u32);
    Ok(r.mantissa())
}

fn money_field(name: &str) -> Field {
    Field::new(name, DataType::Decimal128(PRECISION, SCALE), false)
}

fn money_array(v: Vec<i128>) -> Result<ArrayRef, GlError> {
    Ok(Arc::new(
        Decimal128Array::from(v)
            .with_precision_and_scale(PRECISION, SCALE)
            .map_err(|e| GlError::Store(e.to_string()))?,
    ))
}

pub fn details_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("account_id", DataType::Int64, false),
        Field::new("transit_id", DataType::Int32, false),
        Field::new("sequence", DataType::Int64, false),
        Field::new("parent_sequence", DataType::Int64, true),
        Field::new("booking_date", DataType::Date32, false),
        Field::new("value_date", DataType::Date32, false),
        Field::new("posting_type", DataType::Utf8, false),
        Field::new("adjustment", DataType::Boolean, false),
        money_field("amount"),
        Field::new("txn_id", DataType::Utf8, true),
        Field::new("debit_account", DataType::Utf8, false),
        Field::new("credit_account", DataType::Utf8, false),
        money_field("gl_amount"),
        Field::new("rule_effective_from", DataType::Date32, false),
    ]))
}

pub fn accounts_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("account_id", DataType::Int64, false),
        Field::new("gl_account", DataType::Utf8, false),
        money_field("debit"),
        money_field("credit"),
        Field::new("legs", DataType::Int64, false),
    ]))
}

pub fn totals_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("gl_account", DataType::Utf8, false),
        money_field("debit"),
        money_field("credit"),
        Field::new("legs", DataType::Int64, false),
    ]))
}

fn parquet(schema: SchemaRef, columns: Vec<ArrayRef>) -> Result<Bytes, GlError> {
    let e = |e: &dyn std::fmt::Display| GlError::Store(format!("parquet: {e}"));
    let batch = RecordBatch::try_new(schema.clone(), columns).map_err(|x| e(&x))?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let mut w = ArrowWriter::try_new(Vec::new(), schema, Some(props)).map_err(|x| e(&x))?;
    w.write(&batch).map_err(|x| e(&x))?;
    Ok(Bytes::from(w.into_inner().map_err(|x| e(&x))?))
}

/// Debit, credit and legs of one GL account.
#[derive(Default, Clone, Copy)]
struct Sums {
    debit: Decimal,
    credit: Decimal,
    legs: i64,
}

fn sums_columns<'a>(
    rows: impl Iterator<Item = &'a Sums> + Clone,
) -> Result<Vec<ArrayRef>, GlError> {
    Ok(vec![
        money_array(
            rows.clone()
                .map(|s| money(s.debit))
                .collect::<Result<_, _>>()?,
        )?,
        money_array(
            rows.clone()
                .map(|s| money(s.credit))
                .collect::<Result<_, _>>()?,
        )?,
        Arc::new(Int64Array::from_iter_values(rows.map(|s| s.legs))),
    ])
}

fn described(bytes: &Bytes) -> serde_json::Value {
    json!({ "bytes": bytes.len(), "sha256": ledger::events::hash(bytes) })
}

/// Transit `transit`'s day `day`: `lines` mapped to their entries, in any order.
pub fn build(
    transit: i32,
    day: Date,
    lines: &[(Line, Entry)],
    counts: &Counts,
    rules_sha256: &str,
) -> Result<Day, GlError> {
    let mut sorted: Vec<&(Line, Entry)> = lines.iter().collect();
    sorted.sort_by_key(|(l, _)| (l.account_id, l.sequence));

    let ints = |f: fn(&Line) -> i64| -> ArrayRef {
        Arc::new(Int64Array::from_iter_values(
            sorted.iter().map(|(l, _)| f(l)),
        ))
    };
    let details = parquet(
        details_schema(),
        vec![
            ints(|l| l.account_id),
            Arc::new(Int32Array::from_iter_values(
                sorted.iter().map(|(l, _)| l.transit_id),
            )),
            ints(|l| l.sequence),
            Arc::new(Int64Array::from_iter(
                sorted.iter().map(|(l, _)| l.parent_sequence),
            )),
            Arc::new(Date32Array::from_iter_values(
                sorted.iter().map(|(l, _)| days(l.booking_date)),
            )),
            Arc::new(Date32Array::from_iter_values(
                sorted.iter().map(|(l, _)| days(l.value_date)),
            )),
            Arc::new(StringArray::from_iter_values(
                sorted.iter().map(|(l, _)| l.posting_type.as_str()),
            )),
            Arc::new(BooleanArray::from_iter(
                sorted.iter().map(|(l, _)| Some(l.adjustment)),
            )),
            money_array(
                sorted
                    .iter()
                    .map(|(l, _)| money(l.amount))
                    .collect::<Result<_, _>>()?,
            )?,
            Arc::new(StringArray::from_iter(
                sorted.iter().map(|(l, _)| l.txn_id.map(|t| t.to_string())),
            )),
            Arc::new(StringArray::from_iter_values(
                sorted.iter().map(|(_, e)| e.debit.as_str()),
            )),
            Arc::new(StringArray::from_iter_values(
                sorted.iter().map(|(_, e)| e.credit.as_str()),
            )),
            money_array(
                sorted
                    .iter()
                    .map(|(_, e)| money(e.gl_amount))
                    .collect::<Result<_, _>>()?,
            )?,
            Arc::new(Date32Array::from_iter_values(
                sorted.iter().map(|(_, e)| days(e.effective_from)),
            )),
        ],
    )?;

    let mut by_account: BTreeMap<(i64, &str), Sums> = BTreeMap::new();
    let mut by_gl: BTreeMap<&str, Sums> = BTreeMap::new();
    let (mut debit, mut credit) = (Decimal::ZERO, Decimal::ZERO);
    for (l, e) in &sorted {
        let a = by_account
            .entry((l.account_id, e.debit.as_str()))
            .or_default();
        a.debit += e.gl_amount;
        a.legs += 1;
        let a = by_account
            .entry((l.account_id, e.credit.as_str()))
            .or_default();
        a.credit += e.gl_amount;
        a.legs += 1;
        let g = by_gl.entry(e.debit.as_str()).or_default();
        g.debit += e.gl_amount;
        g.legs += 1;
        let g = by_gl.entry(e.credit.as_str()).or_default();
        g.credit += e.gl_amount;
        g.legs += 1;
        debit += e.gl_amount;
        credit += e.gl_amount;
    }
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(
            by_account.keys().map(|(a, _)| *a),
        )),
        Arc::new(StringArray::from_iter_values(
            by_account.keys().map(|(_, g)| *g),
        )),
    ];
    columns.extend(sums_columns(by_account.values())?);
    let accounts = parquet(accounts_schema(), columns)?;
    let mut columns: Vec<ArrayRef> = vec![Arc::new(StringArray::from_iter_values(
        by_gl.keys().copied(),
    ))];
    columns.extend(sums_columns(by_gl.values())?);
    let totals = parquet(totals_schema(), columns)?;

    let file = |rows: usize, bytes: &Bytes| {
        let mut v = described(bytes);
        v["rows"] = json!(rows);
        v
    };
    let manifest = json!({
        "booking_date": day.to_string(),
        "transit_id": transit,
        "rules": rules_sha256,
        "accounts": counts.accounts,
        "accounts_failed": counts.accounts_failed,
        "lines": sorted.len(),
        "debit": debit.normalize().to_string(),
        "credit": credit.normalize().to_string(),
        "files": {
            DETAILS: file(sorted.len(), &details),
            ACCOUNTS: file(by_account.len(), &accounts),
            TOTALS: file(by_gl.len(), &totals),
        },
    });
    let manifest = Bytes::from(serde_json::to_vec_pretty(&manifest).expect("JSON"));
    Ok(Day {
        details,
        accounts,
        totals,
        manifest,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Decimal128Type, Int64Type};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use rust_decimal_macros::dec;

    fn d(s: &str) -> Date {
        s.parse().unwrap()
    }

    fn read(bytes: &Bytes) -> RecordBatch {
        let batches: Vec<RecordBatch> = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
            .unwrap()
            .build()
            .unwrap()
            .map(|b| b.unwrap())
            .collect();
        // a small file is one batch; an empty one, none
        assert!(batches.len() <= 1);
        batches
            .into_iter()
            .next()
            .unwrap_or_else(|| RecordBatch::new_empty(totals_schema()))
    }

    fn line(account_id: i64, sequence: i64, posting_type: &str, amount: Decimal) -> Line {
        Line {
            account_id,
            transit_id: 1,
            sequence,
            parent_sequence: None,
            booking_date: d("2027-01-04"),
            value_date: d("2027-01-04"),
            posting_type: posting_type.into(),
            adjustment: false,
            amount,
            txn_id: None,
        }
    }

    fn entry(debit: &str, credit: &str, amount: Decimal) -> Entry {
        Entry {
            debit: debit.into(),
            credit: credit.into(),
            gl_amount: amount.abs(),
            effective_from: d("2027-01-01"),
        }
    }

    fn money_col(b: &RecordBatch, name: &str) -> Vec<Decimal> {
        b.column_by_name(name)
            .unwrap()
            .as_primitive::<Decimal128Type>()
            .values()
            .iter()
            .map(|m| Decimal::from_i128_with_scale(*m, SCALE as u32).normalize())
            .collect()
    }

    fn strs(b: &RecordBatch, name: &str) -> Vec<String> {
        let a = b.column_by_name(name).unwrap().as_string::<i32>();
        (0..a.len()).map(|i| a.value(i).to_string()).collect()
    }

    fn ints(b: &RecordBatch, name: &str) -> Vec<i64> {
        b.column_by_name(name)
            .unwrap()
            .as_primitive::<Int64Type>()
            .values()
            .to_vec()
    }

    /// Two accounts: a deposit and a withdrawal on 7, a fee refund (negative) on 9, given out
    /// of order.
    fn sample() -> Vec<(Line, Entry)> {
        vec![
            (
                line(9, 3, "fee", dec!(-5)),
                entry("deposits", "fees", dec!(-5)),
            ),
            (
                line(7, 2, "withdrawal", dec!(30.5)),
                entry("deposits", "cash", dec!(30.5)),
            ),
            (
                line(7, 1, "deposit", dec!(100)),
                entry("cash", "deposits", dec!(100)),
            ),
        ]
    }

    fn counts() -> Counts {
        Counts {
            accounts: vec![1, 2],
            accounts_failed: vec![],
        }
    }

    #[test]
    fn details_are_in_account_and_sequence_order_with_signed_and_unsigned_amounts() {
        let day = build(1, d("2027-01-04"), &sample(), &counts(), "abc").unwrap();
        let b = read(&day.details);
        assert_eq!(ints(&b, "account_id"), [7, 7, 9]);
        assert_eq!(ints(&b, "sequence"), [1, 2, 3]);
        assert_eq!(money_col(&b, "amount"), [dec!(100), dec!(30.5), dec!(-5)]);
        assert_eq!(money_col(&b, "gl_amount"), [dec!(100), dec!(30.5), dec!(5)]);
        assert_eq!(strs(&b, "debit_account"), ["cash", "deposits", "deposits"]);
        assert!(b.column_by_name("parent_sequence").unwrap().is_null(0));
        assert_eq!(
            b.schema().field_with_name("amount").unwrap().data_type(),
            &DataType::Decimal128(38, 10)
        );
    }

    #[test]
    fn accounts_and_totals_sum_the_legs_and_balance() {
        let day = build(1, d("2027-01-04"), &sample(), &counts(), "abc").unwrap();
        let t = read(&day.totals);
        assert_eq!(strs(&t, "gl_account"), ["cash", "deposits", "fees"]);
        assert_eq!(money_col(&t, "debit"), [dec!(100), dec!(35.5), dec!(0)]);
        assert_eq!(money_col(&t, "credit"), [dec!(30.5), dec!(100), dec!(5)]);
        assert_eq!(ints(&t, "legs"), [2, 3, 1]);
        let debit: Decimal = money_col(&t, "debit").iter().sum();
        let credit: Decimal = money_col(&t, "credit").iter().sum();
        assert_eq!(debit, credit);

        let a = read(&day.accounts);
        assert_eq!(ints(&a, "account_id"), [7, 7, 9, 9]);
        assert_eq!(
            strs(&a, "gl_account"),
            ["cash", "deposits", "deposits", "fees"]
        );
        // accounts summed by GL account equal the totals
        let mut by_gl: BTreeMap<String, (Decimal, Decimal, i64)> = BTreeMap::new();
        let (dr, cr, legs) = (
            money_col(&a, "debit"),
            money_col(&a, "credit"),
            ints(&a, "legs"),
        );
        for (i, g) in strs(&a, "gl_account").into_iter().enumerate() {
            let s = by_gl.entry(g).or_default();
            s.0 += dr[i];
            s.1 += cr[i];
            s.2 += legs[i];
        }
        let summed: Vec<_> = by_gl.into_values().collect();
        let totals: Vec<_> = (0..3)
            .map(|i| {
                (
                    money_col(&t, "debit")[i],
                    money_col(&t, "credit")[i],
                    ints(&t, "legs")[i],
                )
            })
            .collect();
        assert_eq!(summed, totals);
    }

    #[test]
    fn the_manifest_describes_each_file() {
        let c = Counts {
            accounts: vec![5, 11, 12],
            accounts_failed: vec![11],
        };
        let day = build(1, d("2027-01-04"), &sample(), &c, "abc").unwrap();
        let m: serde_json::Value = serde_json::from_slice(&day.manifest).unwrap();
        assert_eq!(m["booking_date"], "2027-01-04");
        assert_eq!(m["transit_id"], 1);
        assert_eq!(m["rules"], "abc");
        assert_eq!(m["accounts"], json!([5, 11, 12]));
        assert_eq!(m["accounts_failed"], json!([11]));
        assert_eq!(m["lines"], 3);
        assert_eq!(m["debit"], "135.5");
        assert_eq!(m["credit"], "135.5");
        for (name, bytes, rows) in [
            (DETAILS, &day.details, 3),
            (ACCOUNTS, &day.accounts, 4),
            (TOTALS, &day.totals, 3),
        ] {
            let f = &m["files"][name];
            assert_eq!(f["sha256"], ledger::events::hash(bytes), "{name}");
            assert_eq!(f["bytes"], bytes.len(), "{name}");
            assert_eq!(f["rows"], rows, "{name}");
            assert_eq!(read(bytes).num_rows(), rows, "{name}");
        }
    }

    #[test]
    fn an_empty_day_has_empty_files_and_zero_lines() {
        let day = build(1, d("2027-01-04"), &[], &Counts::default(), "abc").unwrap();
        let m: serde_json::Value = serde_json::from_slice(&day.manifest).unwrap();
        assert_eq!(m["lines"], 0);
        assert_eq!(m["debit"], "0");
        for bytes in [&day.details, &day.accounts, &day.totals] {
            assert_eq!(read(bytes).num_rows(), 0);
        }
    }

    #[test]
    fn more_than_ten_decimals_is_an_error_never_rounded() {
        let a = dec!(1.00000000001);
        let lines = [(line(7, 1, "deposit", a), entry("cash", "deposits", a))];
        assert!(matches!(
            build(1, d("2027-01-04"), &lines, &counts(), "abc"),
            Err(GlError::Precision(_))
        ));
        let a = dec!(1.1234567890);
        let lines = [(line(7, 1, "deposit", a), entry("cash", "deposits", a))];
        let day = build(1, d("2027-01-04"), &lines, &counts(), "abc").unwrap();
        assert_eq!(money_col(&read(&day.details), "amount"), [a]);
    }
}
