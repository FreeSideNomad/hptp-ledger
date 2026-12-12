//! The batch reads: status with counts and parked partitions, results by line, and the
//! operator's list.
use jiff::Timestamp;
use serde::Serialize;
use serde_json::{Map, Value, json};
use tokio_postgres::GenericClient;
use uuid::Uuid;

pub const RESULTS_PAGE: i64 = 10_000;
pub const LIST_PAGE: i64 = 500;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Counts {
    pub accepted: i64,
    pub rejected: i64,
    pub txn_id_conflict: i64,
    pub not_found: i64,
    pub failed: i64,
    pub pending: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Status {
    pub batch_id: Uuid,
    pub state: String,
    pub lines: i64,
    pub counts: Counts,
    /// Partitions parked in the TSQ, waiting for an operator's resume; the batch stays `queued`.
    pub parked_partitions: i64,
    /// The parked partitions' numbers, ascending: what the operator's resume takes
    /// (`POST /batches/{id}/partitions/{p}/resume`).
    pub parked: Vec<i16>,
    /// The batch's place in the drain order (its load's commit order); `None` before migration 0009.
    pub seq: Option<i64>,
    /// Queued and not released: waiting behind an earlier batch (one batch at a time).
    pub waiting: bool,
    pub uploaded_at: Option<Timestamp>,
    pub finished_at: Option<Timestamp>,
}

fn ts(us: Option<i64>) -> Option<Timestamp> {
    us.and_then(|u| Timestamp::from_microsecond(u).ok())
}

pub async fn status(
    c: &impl GenericClient,
    batch_id: Uuid,
) -> Result<Option<Status>, tokio_postgres::Error> {
    let Some(b) = c
        .query_opt(
            "SELECT state, lines, (extract(epoch FROM uploaded_at) * 1000000)::bigint,
                    (extract(epoch FROM finished_at) * 1000000)::bigint,
                    seq, state = 'queued' AND NOT released
               FROM batches WHERE batch_id = $1",
            &[&batch_id],
        )
        .await?
    else {
        return Ok(None);
    };
    let mut counts = Counts::default();
    for r in c
        .query(
            "SELECT status, count(*) FROM batch_line WHERE batch_id = $1 GROUP BY status",
            &[&batch_id],
        )
        .await?
    {
        let n: i64 = r.get(1);
        match r.get::<_, Option<String>>(0).as_deref() {
            None => counts.pending = n,
            Some("accepted") => counts.accepted = n,
            Some("rejected") => counts.rejected = n,
            Some("txn_id_conflict") => counts.txn_id_conflict = n,
            Some("not_found") => counts.not_found = n,
            Some(_) => counts.failed += n,
        }
    }
    let parked: Vec<i16> = c
        .query(
            "SELECT partition FROM batch_partition
              WHERE batch_id = $1 AND state = 'parked' ORDER BY partition",
            &[&batch_id],
        )
        .await?
        .iter()
        .map(|r| r.get(0))
        .collect();
    Ok(Some(Status {
        batch_id,
        state: b.get(0),
        lines: b.get(1),
        counts,
        parked_partitions: parked.len() as i64,
        parked,
        seq: b.get(4),
        waiting: b.get(5),
        uploaded_at: ts(b.get(2)),
        finished_at: ts(b.get(3)),
    }))
}

/// Lines after `after`, at most `limit`, each `{line, txn_id, status, …result}`.
pub async fn results_page(
    c: &impl GenericClient,
    batch_id: Uuid,
    after: i64,
    limit: i64,
) -> Result<Vec<Value>, tokio_postgres::Error> {
    Ok(c.query(
        "SELECT line, txn_id, status, result FROM batch_line
              WHERE batch_id = $1 AND line > $2 ORDER BY line LIMIT $3",
        &[&batch_id, &after, &limit],
    )
    .await?
    .iter()
    .map(|r| {
        let mut o = Map::new();
        o.insert("line".into(), json!(r.get::<_, i64>(0)));
        o.insert("txn_id".into(), json!(r.get::<_, Uuid>(1)));
        o.insert("status".into(), json!(r.get::<_, Option<String>>(2)));
        if let Some(Value::Object(fields)) = r.get::<_, Option<Value>>(3) {
            o.extend(fields);
        }
        Value::Object(o)
    })
    .collect())
}

/// The latest batches in drain order (highest seq first; rows from before migration 0009 last), at most limit.
pub async fn list(
    c: &impl GenericClient,
    state: Option<&str>,
    limit: i64,
) -> Result<Vec<Value>, tokio_postgres::Error> {
    Ok(c.query(
        "SELECT batch_id, state, lines, (extract(epoch FROM uploaded_at) * 1000000)::bigint,
                    (extract(epoch FROM finished_at) * 1000000)::bigint,
                    seq, state = 'queued' AND NOT released
               FROM batches WHERE ($1::text IS NULL OR state = $1)
              ORDER BY seq DESC NULLS LAST, uploaded_at DESC LIMIT $2",
        &[&state, &limit],
    )
    .await?
    .iter()
    .map(|r| {
        json!({
            "batch_id": r.get::<_, Uuid>(0),
            "state": r.get::<_, String>(1),
            "lines": r.get::<_, i64>(2),
            "uploaded_at": ts(r.get(3)).map(|t| t.to_string()),
            "finished_at": ts(r.get(4)).map(|t| t.to_string()),
            "seq": r.get::<_, Option<i64>>(5),
            "waiting": r.get::<_, bool>(6),
        })
    })
    .collect())
}
