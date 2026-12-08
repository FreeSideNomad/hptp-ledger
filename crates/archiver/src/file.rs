//! One archive file: rows of one partition and one arrival date, as Parquet with one row group,
//! every column zstd-compressed, under `events/dt=<date>/p=<partition>/<first>-<last>.parquet`.
use crate::event::Row;
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Int32Type, Int64Type, TimestampMicrosecondType, TimestampMillisecondType,
};
use arrow_array::{
    Array, ArrayRef, Date32Array, Int32Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray, TimestampMillisecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use bytes::Bytes;
use jiff::Timestamp;
use jiff::civil::Date;
use object_store::path::Path;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, ZstdLevel};
use parquet::errors::ParquetError;
use parquet::file::properties::WriterProperties;
use std::sync::Arc;

/// The prefix every file is under.
pub const PREFIX: &str = "events";

/// The archive's columns, in order.
pub fn schema() -> SchemaRef {
    let utc = || Some("UTC".into());
    Arc::new(Schema::new(vec![
        Field::new("event_id", DataType::Utf8, false),
        Field::new("event_type", DataType::Utf8, false),
        Field::new("account_id", DataType::Int64, false),
        Field::new("transit_id", DataType::Int32, false),
        Field::new("version", DataType::Int64, false),
        Field::new("booking_date", DataType::Date32, false),
        Field::new(
            "recorded_at",
            DataType::Timestamp(TimeUnit::Microsecond, utc()),
            false,
        ),
        Field::new("prev_hash", DataType::Utf8, true),
        Field::new("hash", DataType::Utf8, false),
        Field::new("kafka_partition", DataType::Int32, false),
        Field::new("kafka_offset", DataType::Int64, false),
        Field::new(
            "kafka_timestamp",
            DataType::Timestamp(TimeUnit::Millisecond, utc()),
            false,
        ),
        Field::new("payload", DataType::Utf8, false),
    ]))
}

/// Where the file holding `first..=last` of `partition`, arrived on `date`, is stored. The
/// offsets are zero-padded to 20 digits, so names sort in offset order.
pub fn path(date: Date, partition: i32, first: i64, last: i64) -> Path {
    Path::from(format!(
        "{PREFIX}/dt={date}/p={partition}/{first:020}-{last:020}.parquet"
    ))
}

const EPOCH: Date = Date::constant(1970, 1, 1);

/// Days since 1970-01-01: Parquet's `Date32`. Every `Date` fits.
fn days(d: Date) -> i32 {
    EPOCH
        .until(d)
        .expect("a span of days between two dates")
        .get_days()
}

fn date(days: i32) -> Result<Date, String> {
    EPOCH
        .checked_add(jiff::Span::new().days(days))
        .map_err(|e| e.to_string())
}

/// `rows` as one Parquet file.
pub fn write(rows: &[Row]) -> Result<Bytes, ParquetError> {
    let strs = |f: fn(&Row) -> &str| -> ArrayRef {
        Arc::new(StringArray::from_iter_values(rows.iter().map(f)))
    };
    let columns: Vec<ArrayRef> = vec![
        strs(|r| &r.event_id),
        strs(|r| &r.event_type),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.account_id),
        )),
        Arc::new(Int32Array::from_iter_values(
            rows.iter().map(|r| r.transit_id),
        )),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.version))),
        Arc::new(Date32Array::from_iter_values(
            rows.iter().map(|r| days(r.booking_date)),
        )),
        Arc::new(
            TimestampMicrosecondArray::from_iter_values(
                rows.iter().map(|r| r.recorded_at.as_microsecond()),
            )
            .with_timezone("UTC"),
        ),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|r| r.prev_hash.as_deref()),
        )),
        strs(|r| &r.hash),
        Arc::new(Int32Array::from_iter_values(
            rows.iter().map(|r| r.kafka_partition),
        )),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.kafka_offset),
        )),
        Arc::new(
            TimestampMillisecondArray::from_iter_values(
                rows.iter().map(|r| r.kafka_timestamp.as_millisecond()),
            )
            .with_timezone("UTC"),
        ),
        strs(|r| &r.payload),
    ];
    let batch = RecordBatch::try_new(schema(), columns)?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_max_row_group_row_count(None)
        .build();
    let mut w = ArrowWriter::try_new(Vec::new(), schema(), Some(props))?;
    w.write(&batch)?;
    Ok(Bytes::from(w.into_inner()?))
}

/// The rows of a file written by [`write`].
pub fn read(bytes: &[u8]) -> Result<Vec<Row>, String> {
    let e = |e: &dyn std::fmt::Display| e.to_string();
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(bytes))
        .map_err(|x| e(&x))?
        .build()
        .map_err(|x| e(&x))?;
    let mut rows = Vec::new();
    for batch in reader {
        let b = batch.map_err(|x| e(&x))?;
        let s = |i: usize| b.column(i).as_string::<i32>();
        let (event_id, event_type, prev_hash, hash, payload) = (s(0), s(1), s(7), s(8), s(12));
        let account_id = b.column(2).as_primitive::<Int64Type>();
        let transit_id = b.column(3).as_primitive::<Int32Type>();
        let version = b.column(4).as_primitive::<Int64Type>();
        let booking_date = b.column(5).as_primitive::<Date32Type>();
        let recorded_at = b.column(6).as_primitive::<TimestampMicrosecondType>();
        let partition = b.column(9).as_primitive::<Int32Type>();
        let offset = b.column(10).as_primitive::<Int64Type>();
        let kafka_ts = b.column(11).as_primitive::<TimestampMillisecondType>();
        for i in 0..b.num_rows() {
            rows.push(Row {
                event_id: event_id.value(i).to_string(),
                event_type: event_type.value(i).to_string(),
                account_id: account_id.value(i),
                transit_id: transit_id.value(i),
                version: version.value(i),
                booking_date: date(booking_date.value(i))?,
                recorded_at: Timestamp::from_microsecond(recorded_at.value(i))
                    .map_err(|x| e(&x))?,
                prev_hash: (!prev_hash.is_null(i)).then(|| prev_hash.value(i).to_string()),
                hash: hash.value(i).to_string(),
                kafka_partition: partition.value(i),
                kafka_offset: offset.value(i),
                kafka_timestamp: Timestamp::from_millisecond(kafka_ts.value(i))
                    .map_err(|x| e(&x))?,
                payload: payload.value(i).to_string(),
            });
        }
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::file::reader::{FileReader, SerializedFileReader};

    pub(crate) fn row(partition: i32, offset: i64, prev_hash: Option<&str>) -> Row {
        let payload = format!(
            r#"{{"event_id":"7:{offset}","event_type":"deposited","account_id":7,"transit_id":3,"version":{offset},"booking_date":"2027-01-04","recorded_at":"2027-01-04T15:00:00.123456Z","amount":"12.50","balance":"1012.50","currency":"CAD","txn_id":"0190f3a2-7b4c-7d1e-9a2b-3c4d5e6f7a8b","channel":"branch","description":"cash deposit at the counter","prev_hash":"0000000000000000000000000000000000000000000000000000000000000000"}}"#
        );
        Row {
            event_id: format!("7:{offset}"),
            event_type: "deposited".into(),
            account_id: 7,
            transit_id: 3,
            version: offset,
            booking_date: "2027-01-04".parse().unwrap(),
            recorded_at: "2027-01-04T15:00:00.123456Z".parse().unwrap(),
            prev_hash: prev_hash.map(str::to_string),
            hash: ledger::events::hash(payload.as_bytes()),
            kafka_partition: partition,
            kafka_offset: offset,
            kafka_timestamp: "2027-01-04T15:00:01.250Z".parse().unwrap(),
            payload,
        }
    }

    #[test]
    fn the_path_is_the_plans_example() {
        let p = path("2027-01-04".parse().unwrap(), 2, 40, 79);
        assert_eq!(
            p.as_ref(),
            "events/dt=2027-01-04/p=2/00000000000000000040-00000000000000000079.parquet"
        );
        let max = path("2027-01-04".parse().unwrap(), 0, i64::MAX, i64::MAX);
        assert!(
            max.as_ref()
                .ends_with("/09223372036854775807-09223372036854775807.parquet")
        );
    }

    #[test]
    fn a_file_reads_back_as_the_rows_written() {
        let rows = vec![row(2, 40, None), row(2, 41, Some("ab")), row(2, 43, None)];
        let bytes = write(&rows).unwrap();
        assert_eq!(read(&bytes).unwrap(), rows);
    }

    #[test]
    fn the_file_has_the_plans_schema_and_one_row_group() {
        let rows: Vec<Row> = (0..3).map(|o| row(0, o, None)).collect();
        let bytes = write(&rows).unwrap();
        let b = ParquetRecordBatchReaderBuilder::try_new(bytes.clone()).unwrap();
        assert_eq!(b.schema().fields(), schema().fields());
        assert!(!schema().field_with_name("hash").unwrap().is_nullable());
        assert!(schema().field_with_name("prev_hash").unwrap().is_nullable());
        let f = SerializedFileReader::new(bytes).unwrap();
        assert_eq!(f.metadata().num_row_groups(), 1);
        let rg = f.metadata().row_group(0);
        for c in rg.columns() {
            assert!(
                matches!(c.compression(), Compression::ZSTD(_)),
                "{}",
                c.column_path()
            );
        }
    }

    #[test]
    fn similar_rows_compress() {
        let rows: Vec<Row> = (0..1000).map(|o| row(0, o, Some("ab"))).collect();
        let payload_bytes: usize = rows.iter().map(|r| r.payload.len()).sum();
        let file = write(&rows).unwrap();
        assert!(
            file.len() * 4 < payload_bytes,
            "{} bytes for {payload_bytes} bytes of payload",
            file.len()
        );
    }

    #[test]
    fn dates_round_trip_across_the_epoch() {
        for d in [
            "-009999-01-01",
            "1969-12-31",
            "1970-01-01",
            "2027-01-04",
            "9999-12-31",
        ] {
            let d: Date = d.parse().unwrap();
            assert_eq!(date(days(d)).unwrap(), d);
        }
    }
}
