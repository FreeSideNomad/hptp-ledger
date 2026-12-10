//! The platform clock and business dates.
use crate::LedgerError;
use crate::prepared::Prepared;
use jiff::Timestamp;
use jiff::civil::Date;
use tokio_postgres::GenericClient;

/// Where the platform clock comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Clock {
    /// PostgreSQL's `clock_timestamp()`.
    Wall,
    /// The instant stored in `platform_clock`, set by tests and load tests.
    Simulated,
}

/// The statement that reads the platform clock: one row, one `bigint` column (microseconds
/// since the epoch; null for an unset simulated clock). [`from_row`] reads its row.
pub fn sql(clock: Clock) -> &'static str {
    match clock {
        Clock::Wall => "SELECT (extract(epoch FROM clock_timestamp()) * 1000000)::bigint",
        Clock::Simulated => {
            "SELECT (extract(epoch FROM instant) * 1000000)::bigint FROM platform_clock"
        }
    }
}

/// The instant in the row [`sql`] returned.
pub fn from_row(row: &tokio_postgres::Row) -> Result<Timestamp, LedgerError> {
    let micros: Option<i64> = row.get(0);
    let micros = micros.ok_or_else(|| LedgerError::Clock("the simulated clock is unset".into()))?;
    Timestamp::from_microsecond(micros).map_err(|e| LedgerError::Clock(e.to_string()))
}

/// The platform clock now, through `p`. Records no api stage: the intake prepares and times
/// [`sql`] itself.
pub async fn now(
    c: &impl GenericClient,
    p: &Prepared,
    clock: Clock,
) -> Result<Timestamp, LedgerError> {
    from_row(&p.query_one(c, sql(clock), &[]).await?)
}

/// Set the simulated instant. It may stay the same or move forward, never backwards.
pub async fn set(c: &impl GenericClient, instant: Timestamp) -> Result<(), LedgerError> {
    let n = c
        .execute(
            "UPDATE platform_clock SET instant = $1::text::timestamptz
             WHERE instant IS NULL OR instant <= $1::text::timestamptz",
            &[&instant.to_string()],
        )
        .await?;
    if n == 0 {
        return Err(LedgerError::Clock(format!(
            "the simulated clock is after {instant}"
        )));
    }
    Ok(())
}

/// The calendar date of `instant` in the IANA time zone `time_zone`.
pub fn date_in(instant: Timestamp, time_zone: &str) -> Result<Date, LedgerError> {
    let tz = jiff::tz::TimeZone::get(time_zone)
        .map_err(|e| LedgerError::TimeZone(format!("{time_zone}: {e}")))?;
    Ok(instant.to_zoned_datetime(tz).date())
}

/// A command's business date: the clock's date, or the account's open day if that is later.
pub fn business_date(clock_date: Date, open_day: Date) -> Date {
    clock_date.max(open_day)
}
