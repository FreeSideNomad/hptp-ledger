//! One Kafka message of the topic `events` as one archive row: the event's envelope (contract 1),
//! where Kafka kept it, and the message's bytes as received.
use jiff::Timestamp;
use jiff::civil::Date;
use serde_json::{Map, Value};

/// One archived message. `payload` is the message value byte for byte, and `hash` the SHA-256 of
/// those bytes (`ledger::events::hash`), never of a re-serialisation.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub event_id: String,
    pub event_type: String,
    pub account_id: i64,
    pub transit_id: i32,
    pub version: i64,
    pub booking_date: Date,
    /// Microsecond precision, as the ledger's clock gives it.
    pub recorded_at: Timestamp,
    /// `None` when the field is null or missing: the start of an account's chain (contract 1).
    pub prev_hash: Option<String>,
    pub hash: String,
    pub kafka_partition: i32,
    pub kafka_offset: i64,
    /// The broker's timestamp (contract 2: `LogAppendTime`), millisecond precision.
    pub kafka_timestamp: Timestamp,
    pub payload: String,
}

impl Row {
    /// The UTC date of the Kafka timestamp: the `dt=` folder the row is stored under. A storage
    /// folder, not a business date.
    pub fn arrival_date(&self) -> Date {
        self.kafka_timestamp
            .to_zoned_datetime(jiff::tz::TimeZone::UTC)
            .date()
    }
}

/// A message as a row, or why it is not an account event.
pub fn parse(
    partition: i32,
    offset: i64,
    timestamp: Option<Timestamp>,
    value: Option<&[u8]>,
) -> Result<Row, String> {
    let kafka_timestamp = timestamp.ok_or("the message has no timestamp")?;
    let bytes = value.ok_or("the message has no value")?;
    let payload = std::str::from_utf8(bytes).map_err(|e| format!("the value is not UTF-8: {e}"))?;
    let json: Value =
        serde_json::from_str(payload).map_err(|e| format!("the value is not JSON: {e}"))?;
    let o = json.as_object().ok_or("the value is not a JSON object")?;

    let account_id = int(o, "account_id")?;
    let version = int(o, "version")?;
    let transit_id =
        i32::try_from(int(o, "transit_id")?).map_err(|_| "transit_id: out of range".to_string())?;
    let event_id = text(o, "event_id")?.to_string();
    if event_id != format!("{account_id}:{version}") {
        return Err(format!(
            "event_id: {event_id} is not account {account_id}, version {version}"
        ));
    }
    let booking_date: Date = text(o, "booking_date")?
        .parse()
        .map_err(|e| format!("booking_date: {e}"))?;
    let recorded_at: Timestamp = text(o, "recorded_at")?
        .parse()
        .map_err(|e| format!("recorded_at: {e}"))?;
    if recorded_at.subsec_nanosecond() % 1000 != 0 {
        return Err("recorded_at: finer than a microsecond".into());
    }
    let prev_hash = match o.get("prev_hash") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => return Err("prev_hash: not a string".into()),
    };
    Ok(Row {
        event_id,
        event_type: text(o, "event_type")?.to_string(),
        account_id,
        transit_id,
        version,
        booking_date,
        recorded_at,
        prev_hash,
        hash: ledger::events::hash(bytes),
        kafka_partition: partition,
        kafka_offset: offset,
        kafka_timestamp,
        payload: payload.to_string(),
    })
}

fn int(o: &Map<String, Value>, field: &str) -> Result<i64, String> {
    match o.get(field) {
        None => Err(format!("{field}: missing")),
        Some(v) => v.as_i64().ok_or_else(|| format!("{field}: not an integer")),
    }
}

fn text<'a>(o: &'a Map<String, Value>, field: &str) -> Result<&'a str, String> {
    match o.get(field) {
        None => Err(format!("{field}: missing")),
        Some(v) => v.as_str().ok_or_else(|| format!("{field}: not a string")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ledger::events::AccountEvents;

    fn ts(s: &str) -> Timestamp {
        s.parse().unwrap()
    }

    /// Two events the ledger writes for account 7: opened, then opened again (a second event
    /// with a `prev_hash`).
    fn ledger_payloads() -> Vec<String> {
        let mut e = AccountEvents::new(7, 3, 0, None, ts("2027-01-04T15:00:00.123456Z"));
        let day: Date = "2027-01-04".parse().unwrap();
        e.account_opened("savings", 1, day, uuid::Uuid::nil());
        e.account_opened("savings", 1, day, uuid::Uuid::nil());
        e.rows.into_iter().map(|r| r.payload).collect()
    }

    fn at(value: &str) -> Result<Row, String> {
        parse(
            2,
            40,
            Some(ts("2027-01-04T15:00:01Z")),
            Some(value.as_bytes()),
        )
    }

    #[test]
    fn a_ledger_event_parses_into_every_envelope_field() {
        let p = ledger_payloads();
        let row = at(&p[1]).unwrap();
        assert_eq!(row.event_id, "7:2");
        assert_eq!(row.event_type, "account_opened");
        assert_eq!(row.account_id, 7);
        assert_eq!(row.transit_id, 3);
        assert_eq!(row.version, 2);
        assert_eq!(row.booking_date, "2027-01-04".parse::<Date>().unwrap());
        assert_eq!(row.recorded_at, ts("2027-01-04T15:00:00.123456Z"));
        assert_eq!(row.prev_hash, Some(ledger::events::hash(p[0].as_bytes())));
        assert_eq!(row.hash, ledger::events::hash(p[1].as_bytes()));
        assert_eq!(row.kafka_partition, 2);
        assert_eq!(row.kafka_offset, 40);
        assert_eq!(row.kafka_timestamp, ts("2027-01-04T15:00:01Z"));
        assert_eq!(row.payload, p[1]);
    }

    #[test]
    fn the_payload_and_hash_are_the_bytes_received_not_a_reserialisation() {
        let p = r#"{ "version":1, "event_id":"7:1","event_type":"x","account_id":7,"transit_id":3,"booking_date":"2027-01-04","recorded_at":"2027-01-04T15:00:00Z"}"#;
        let row = at(p).unwrap();
        assert_eq!(row.payload, p);
        assert_eq!(row.hash, ledger::events::hash(p.as_bytes()));
    }

    fn envelope(edit: impl FnOnce(&mut Map<String, Value>)) -> String {
        let mut v: Value = serde_json::from_str(&ledger_payloads()[1]).unwrap();
        edit(v.as_object_mut().unwrap());
        v.to_string()
    }

    #[test]
    fn a_null_or_missing_prev_hash_is_none() {
        let null = envelope(|o| {
            o.insert("prev_hash".into(), Value::Null);
        });
        let missing = envelope(|o| {
            o.remove("prev_hash");
        });
        assert_eq!(at(&null).unwrap().prev_hash, None);
        assert_eq!(at(&missing).unwrap().prev_hash, None);
    }

    #[test]
    fn an_unknown_field_is_ignored() {
        let extra = envelope(|o| {
            o.insert("something_new".into(), Value::Bool(true));
        });
        assert_eq!(at(&extra).unwrap().payload, extra);
    }

    fn fails(r: Result<Row, String>, naming: &str) {
        let e = r.unwrap_err();
        assert!(e.contains(naming), "{e:?} does not name {naming:?}");
    }

    #[test]
    fn each_malformed_message_is_an_error_naming_what_is_wrong() {
        let t = Some(ts("2027-01-04T15:00:01Z"));
        fails(parse(0, 0, t, None), "no value");
        fails(parse(0, 0, t, Some(&[0xff, 0xfe])), "UTF-8");
        fails(at("[1,2]"), "not a JSON object");
        fails(
            at(&envelope(|o| {
                o.remove("version");
            })),
            "version",
        );
        fails(
            at(&envelope(|o| {
                o.insert("account_id".into(), "7".into());
            })),
            "account_id",
        );
        fails(
            at(&envelope(|o| {
                o.insert("booking_date".into(), "2027-13-01".into());
            })),
            "booking_date",
        );
        fails(
            at(&envelope(|o| {
                o.insert("event_id".into(), "8:2".into());
            })),
            "event_id",
        );
        fails(
            at(&envelope(|o| {
                o.insert("event_id".into(), "7:3".into());
            })),
            "event_id",
        );
        fails(
            at(&envelope(|o| {
                o.insert("recorded_at".into(), "2027-01-04T15:00:00.1234567Z".into());
            })),
            "recorded_at",
        );
        fails(
            parse(0, 0, None, Some(ledger_payloads()[0].as_bytes())),
            "timestamp",
        );
    }

    #[test]
    fn the_arrival_date_is_the_utc_date_of_the_kafka_timestamp() {
        let p = &ledger_payloads()[0];
        let before = parse(
            0,
            0,
            Some(ts("2027-01-04T23:59:59.999Z")),
            Some(p.as_bytes()),
        );
        let after = parse(0, 1, Some(ts("2027-01-05T00:00:00Z")), Some(p.as_bytes()));
        assert_eq!(
            before.unwrap().arrival_date(),
            "2027-01-04".parse::<Date>().unwrap()
        );
        assert_eq!(
            after.unwrap().arrival_date(),
            "2027-01-05".parse::<Date>().unwrap()
        );
    }
}
