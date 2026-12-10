//! Open batches, at most one per partition. Pure: the loop passes the time.
use crate::event::Row;
use crate::file;
use jiff::civil::Date;
use object_store::path::Path;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// Rows of one partition and one arrival date, in offset order: one file.
#[derive(Debug, Clone, PartialEq)]
pub struct Batch {
    pub partition: i32,
    pub first: i64,
    pub last: i64,
    pub date: Date,
    pub rows: Vec<Row>,
    /// When its first row arrived: the start of the `batch_open` stage.
    pub opened: Instant,
}

impl Batch {
    fn new(row: Row, now: Instant) -> Self {
        Batch {
            partition: row.kafka_partition,
            first: row.kafka_offset,
            last: row.kafka_offset,
            date: row.arrival_date(),
            rows: vec![row],
            opened: now,
        }
    }

    /// Where its file goes.
    pub fn path(&self) -> Path {
        file::path(self.date, self.partition, self.first, self.last)
    }
}

/// The open batches.
#[derive(Debug)]
pub struct Batches {
    max_events: usize,
    max_age: Duration,
    open: BTreeMap<i32, (Batch, Instant)>,
}

impl Batches {
    /// `max_events` is at least 1.
    pub fn new(max_events: usize, max_age: Duration) -> Self {
        Batches {
            max_events: max_events.max(1),
            max_age,
            open: BTreeMap::new(),
        }
    }

    /// Add `row` to its partition's batch; returns the batch this closed: the open batch if
    /// `row` arrived on another date, or else the batch if it is now full. (Both cannot happen at
    /// once: a batch opened by `row` is full only when `max_events` is 1, and then no batch was
    /// open.) A row at or before the open batch's last offset (Kafka reading again from an
    /// earlier position) drops the open batch, which was neither written nor committed.
    pub fn push(&mut self, row: Row, now: Instant) -> Option<Batch> {
        let mut closed = None;
        let p = row.kafka_partition;
        match self.open.remove(&p) {
            Some((mut b, since)) if row.kafka_offset > b.last && row.arrival_date() == b.date => {
                b.last = row.kafka_offset;
                b.rows.push(row);
                self.open.insert(p, (b, since));
            }
            Some((b, _)) if row.kafka_offset > b.last => {
                closed = Some(b);
                self.open.insert(p, (Batch::new(row, now), now));
            }
            _ => {
                self.open.insert(p, (Batch::new(row, now), now));
            }
        }
        if self.open[&p].0.rows.len() >= self.max_events {
            debug_assert!(closed.is_none());
            closed = self.open.remove(&p).map(|(b, _)| b);
        }
        closed
    }

    /// Close every batch open for `max_age` or longer, measured from its first row.
    pub fn due(&mut self, now: Instant) -> Vec<Batch> {
        let due: Vec<i32> = self
            .open
            .iter()
            .filter(|(_, (_, since))| now.saturating_duration_since(*since) >= self.max_age)
            .map(|(p, _)| *p)
            .collect();
        due.into_iter()
            .map(|p| self.open.remove(&p).unwrap().0)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(partition: i32, offset: i64, at: &str) -> Row {
        Row {
            event_id: format!("1:{offset}"),
            event_type: "deposited".into(),
            account_id: 1,
            transit_id: 1,
            version: offset,
            booking_date: "2027-01-04".parse().unwrap(),
            recorded_at: "2027-01-04T15:00:00Z".parse().unwrap(),
            prev_hash: None,
            hash: String::new(),
            kafka_partition: partition,
            kafka_offset: offset,
            kafka_timestamp: at.parse().unwrap(),
            payload: String::new(),
        }
    }

    const DAY: &str = "2027-01-04T15:00:00Z";

    fn offsets(b: &Batch) -> Vec<i64> {
        b.rows.iter().map(|r| r.kafka_offset).collect()
    }

    #[test]
    fn a_partitions_rows_stay_in_one_batch_until_it_is_full() {
        let t = Instant::now();
        let mut b = Batches::new(3, Duration::from_secs(60));
        assert!(b.push(row(0, 10, DAY), t).is_none());
        assert!(b.push(row(0, 11, DAY), t).is_none());
        let closed = [b.push(row(0, 12, DAY), t).unwrap()];
        assert_eq!(
            (closed[0].partition, closed[0].first, closed[0].last),
            (0, 10, 12)
        );
        assert_eq!(offsets(&closed[0]), vec![10, 11, 12]);
        assert_eq!(
            closed[0].path(),
            file::path("2027-01-04".parse().unwrap(), 0, 10, 12)
        );
        assert!(b.due(t + Duration::from_secs(3600)).is_empty());
    }

    #[test]
    fn partitions_keep_separate_batches() {
        let t = Instant::now();
        let mut b = Batches::new(2, Duration::from_secs(60));
        assert!(b.push(row(0, 1, DAY), t).is_none());
        assert!(b.push(row(1, 1, DAY), t).is_none());
        let closed = [b.push(row(1, 2, DAY), t).unwrap()];
        assert_eq!(closed[0].partition, 1);
        let rest = b.due(t + Duration::from_secs(60));
        assert_eq!(rest.len(), 1);
        assert_eq!((rest[0].partition, rest[0].first, rest[0].last), (0, 1, 1));
    }

    #[test]
    fn a_row_arriving_on_the_next_date_closes_the_open_batch_first() {
        let t = Instant::now();
        let mut b = Batches::new(2, Duration::from_secs(60));
        b.push(row(0, 1, "2027-01-04T23:59:58Z"), t);
        let closed = [b.push(row(0, 2, "2027-01-05T00:00:02Z"), t).unwrap()];
        assert_eq!(offsets(&closed[0]), vec![1]);
        assert_eq!(closed[0].date, "2027-01-04".parse::<Date>().unwrap());
        let closed = [b.push(row(0, 3, "2027-01-05T00:00:03Z"), t).unwrap()];
        assert_eq!(offsets(&closed[0]), vec![2, 3]);
        assert_eq!(closed[0].date, "2027-01-05".parse::<Date>().unwrap());
    }

    #[test]
    fn due_closes_only_batches_open_for_max_age_from_their_first_row() {
        let t = Instant::now();
        let mut b = Batches::new(100, Duration::from_secs(10));
        b.push(row(0, 1, DAY), t);
        b.push(row(1, 1, DAY), t + Duration::from_secs(5));
        b.push(row(0, 2, DAY), t + Duration::from_secs(9));
        assert!(b.due(t + Duration::from_millis(9_999)).is_empty());
        let closed = b.due(t + Duration::from_secs(10));
        assert_eq!(closed.len(), 1);
        assert_eq!((closed[0].partition, offsets(&closed[0])), (0, vec![1, 2]));
        assert!(b.due(t + Duration::from_secs(14)).is_empty());
        assert_eq!(b.due(t + Duration::from_secs(15))[0].partition, 1);
    }

    #[test]
    fn a_row_at_or_before_the_last_offset_drops_the_open_batch() {
        let t = Instant::now();
        let mut b = Batches::new(3, Duration::from_secs(60));
        b.push(row(0, 5, DAY), t);
        b.push(row(0, 6, DAY), t);
        assert!(b.push(row(0, 6, DAY), t).is_none());
        b.push(row(0, 7, DAY), t);
        let closed = [b.push(row(0, 8, DAY), t).unwrap()];
        assert_eq!(offsets(&closed[0]), vec![6, 7, 8]);
        b.push(row(0, 9, DAY), t);
        assert!(b.push(row(0, 2, DAY), t).is_none());
        assert_eq!(offsets(&b.due(t + Duration::from_secs(60))[0]), vec![2]);
    }

    #[test]
    fn a_closed_batch_knows_when_its_first_row_arrived() {
        let t = Instant::now();
        let mut b = Batches::new(3, Duration::from_secs(60));
        b.push(row(0, 1, "2027-01-04T23:59:58Z"), t);
        b.push(
            row(0, 2, "2027-01-04T23:59:59Z"),
            t + Duration::from_secs(2),
        );
        // closed by the next date's row: opened at the first row, not at the closing one
        let closed = b
            .push(
                row(0, 3, "2027-01-05T00:00:01Z"),
                t + Duration::from_secs(5),
            )
            .unwrap();
        assert_eq!(closed.opened, t);
        // closed by being full: opened by row 3, at 5 s
        assert!(
            b.push(
                row(0, 4, "2027-01-05T00:00:02Z"),
                t + Duration::from_secs(6)
            )
            .is_none()
        );
        let full = b
            .push(
                row(0, 5, "2027-01-05T00:00:03Z"),
                t + Duration::from_secs(7),
            )
            .unwrap();
        assert_eq!(full.opened, t + Duration::from_secs(5));
        // closed by age
        b.push(row(1, 1, DAY), t + Duration::from_secs(10));
        let due = b.due(t + Duration::from_secs(70));
        assert_eq!(due[0].opened, t + Duration::from_secs(10));
    }

    #[test]
    fn offsets_with_a_hole_stay_in_one_batch() {
        let t = Instant::now();
        let mut b = Batches::new(3, Duration::from_secs(60));
        b.push(row(0, 1, DAY), t);
        b.push(row(0, 4, DAY), t);
        let closed = [b.push(row(0, 9, DAY), t).unwrap()];
        assert_eq!((closed[0].first, closed[0].last), (1, 9));
        assert_eq!(offsets(&closed[0]), vec![1, 4, 9]);
    }
}
