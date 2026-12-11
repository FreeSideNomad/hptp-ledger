//! What a stalled barrier knows of each command whose outcome it still misses: the ledger's
//! `command_outcome` row, its entries, the outbox and the replication slot, every message on the
//! topic that names the command, and the driver's attempts. A diagnostic, for the stall's error
//! and the log: the barrier's verdict does not depend on it.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::Message;
use rdkafka::{Offset, TopicPartitionList};
use uuid::Uuid;

use crate::observe::TOPIC;

/// The most commands a stall report describes.
pub const DESCRIBED: usize = 10;

/// How long the topic scan reads before it reports what it has.
const SCAN_FOR: Duration = Duration::from_secs(60);

/// The ledger's view of `txns`: each one's `command_outcome` row and ledger entries, any outbox
/// row naming it (the ledger deletes each in the transaction that inserts it, so none is
/// expected), and the replication slots' positions against the current WAL.
pub async fn ledger_view(
    db: &tokio_postgres::Client,
    txns: &[Uuid],
) -> BTreeMap<Uuid, Vec<String>> {
    let mut out: BTreeMap<Uuid, Vec<String>> = BTreeMap::new();
    for t in txns {
        let lines = out.entry(*t).or_default();
        match db
            .query(
                "SELECT outcome::text, decided_at::text FROM command_outcome WHERE txn_id = $1",
                &[t],
            )
            .await
        {
            Ok(rows) if rows.is_empty() => lines.push("command_outcome: no row".into()),
            Ok(rows) => {
                for r in rows {
                    let (o, at): (String, String) = (r.get(0), r.get(1));
                    lines.push(format!("command_outcome: {o} decided at {at}"));
                }
            }
            Err(e) => lines.push(format!("command_outcome: {e}")),
        }
        match db
            .query(
                "SELECT account_id, sequence, booking_date::text, txn_type, amount::text \
                 FROM ledger_entry WHERE txn_id = $1 ORDER BY account_id, sequence",
                &[t],
            )
            .await
        {
            Ok(rows) => {
                let entries: Vec<String> = rows
                    .iter()
                    .map(|r| {
                        let (a, s, d, k, m): (i64, i64, String, i16, String) =
                            (r.get(0), r.get(1), r.get(2), r.get(3), r.get(4));
                        format!("account {a} seq {s} booked {d} type {k} amount {m}")
                    })
                    .collect();
                lines.push(format!("ledger_entry: {entries:?}"));
            }
            Err(e) => lines.push(format!("ledger_entry: {e}")),
        }
        match db
            .query(
                "SELECT id, account_id, created_at::text, payload FROM outbox \
                 WHERE payload LIKE '%' || $1 || '%'",
                &[&t.to_string()],
            )
            .await
        {
            Ok(rows) => {
                let found: Vec<String> = rows
                    .iter()
                    .map(|r| {
                        let (id, a, at, p): (i64, i64, String, String) =
                            (r.get(0), r.get(1), r.get(2), r.get(3));
                        format!("outbox {id} account {a} at {at}: {p}")
                    })
                    .collect();
                lines.push(format!("outbox rows (none expected): {found:?}"));
            }
            Err(e) => lines.push(format!("outbox: {e}")),
        }
    }
    out
}

/// The replication slots: each one's name, whether a consumer is attached, and how far its
/// confirmed position is behind the current WAL, in bytes.
pub async fn slots(db: &tokio_postgres::Client) -> String {
    match db
        .query(
            "SELECT slot_name::text, active, \
             coalesce(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn), -1)::bigint \
             FROM pg_replication_slots",
            &[],
        )
        .await
    {
        Ok(rows) => rows
            .iter()
            .map(|r| {
                let (n, a, behind): (String, bool, i64) = (r.get(0), r.get(1), r.get(2));
                format!("slot {n} active {a} behind {behind} bytes")
            })
            .collect::<Vec<_>>()
            .join("; "),
        Err(e) => format!("the replication slots: {e}"),
    }
}

/// Every message on the topic that names one of `txns`, read from the beginning up to each
/// partition's high watermark as of the start: its partition, offset, broker timestamp and
/// value. Blocking; for `spawn_blocking`.
pub fn topic_view(brokers: &str, txns: &[Uuid]) -> Result<BTreeMap<Uuid, Vec<String>>, String> {
    let c: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", format!("harness-stall-{}", Uuid::now_v7()))
        .set("enable.auto.commit", "false")
        .set("enable.partition.eof", "false")
        .create()
        .map_err(|e| e.to_string())?;
    let timeout = Duration::from_secs(5);
    let m = c
        .fetch_metadata(Some(TOPIC), timeout)
        .map_err(|e| e.to_string())?;
    let partitions: Vec<i32> = m
        .topics()
        .iter()
        .filter(|t| t.name() == TOPIC)
        .flat_map(|t| t.partitions().iter().map(|p| p.id()))
        .collect();
    let mut ends = BTreeMap::new();
    let mut tpl = TopicPartitionList::new();
    for p in &partitions {
        let (low, high) = c
            .fetch_watermarks(TOPIC, *p, timeout)
            .map_err(|e| e.to_string())?;
        if high > low {
            ends.insert(*p, high);
            tpl.add_partition_offset(TOPIC, *p, Offset::Offset(low))
                .map_err(|e| e.to_string())?;
        }
    }
    c.assign(&tpl).map_err(|e| e.to_string())?;
    let needles: Vec<(Uuid, String)> = txns.iter().map(|t| (*t, t.to_string())).collect();
    let mut out: BTreeMap<Uuid, Vec<String>> = txns.iter().map(|t| (*t, Vec::new())).collect();
    let start = Instant::now();
    while !ends.is_empty() {
        if start.elapsed() > SCAN_FOR {
            for v in out.values_mut() {
                v.push(format!(
                    "the scan stopped after {SCAN_FOR:?}; partitions unread to the end: {ends:?}"
                ));
            }
            break;
        }
        let Some(msg) = c.poll(Duration::from_secs(1)) else {
            continue;
        };
        let msg = msg.map_err(|e| e.to_string())?;
        let (p, o) = (msg.partition(), msg.offset());
        if let Some(value) = msg.payload() {
            let text = String::from_utf8_lossy(value);
            for (t, s) in &needles {
                if text.contains(s.as_str()) {
                    out.entry(*t).or_default().push(format!(
                        "partition {p} offset {o} timestamp {:?}: {text}",
                        msg.timestamp().to_millis()
                    ));
                }
            }
        }
        if ends.get(&p).is_some_and(|end| o + 1 >= *end) {
            ends.remove(&p);
        }
    }
    Ok(out)
}
