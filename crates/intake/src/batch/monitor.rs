//! The batch gauges (spec, "Metrics"): batches by state, open and parked partitions, and how
//! long the most stalled started partition has gone without its first pending line moving. A partition
//! counts for the stall only once its message has been read (`read_ct > 0`: a pass in progress,
//! or one that ended without finishing it), so partitions merely queued behind others in a
//! normal backlog never raise it.
use crate::batch::metrics as m;
use crate::direct::Connect;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio_postgres::Client;
use uuid::Uuid;

pub const EVERY: Duration = Duration::from_secs(5);

/// Each open partition's first pending line and since when it has been that line.
#[derive(Debug, Default)]
pub struct Stall {
    heads: HashMap<(Uuid, i16), (Option<i64>, Instant)>,
}

impl Stall {
    /// Record `heads` at `now`; the longest time any of them has not moved.
    pub fn observe(&mut self, now: Instant, heads: &[((Uuid, i16), Option<i64>)]) -> Duration {
        let mut next = HashMap::new();
        let mut longest = Duration::ZERO;
        for (key, head) in heads {
            let since = match self.heads.get(key) {
                Some((h, since)) if h == head => *since,
                _ => now,
            };
            longest = longest.max(now - since);
            next.insert(*key, (*head, since));
        }
        self.heads = next;
        longest
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Gauges {
    pub batches: Vec<(String, i64)>,
    pub partitions_open: i64,
    /// Partitions parked in the TSQ: each one waits for an operator, so alert above 0.
    pub partitions_parked: i64,
    pub stalled: Duration,
}

pub async fn sample(
    c: &Client,
    stall: &mut Stall,
    now: Instant,
) -> Result<Gauges, tokio_postgres::Error> {
    let mut batches: Vec<(String, i64)> = ["queued", "finished", "expired"]
        .iter()
        .map(|s| (s.to_string(), 0))
        .collect();
    for r in c
        .query("SELECT state, count(*) FROM batches GROUP BY state", &[])
        .await?
    {
        let (s, n): (String, i64) = (r.get(0), r.get(1));
        if let Some(e) = batches.iter_mut().find(|(k, _)| *k == s) {
            e.1 = n;
        }
    }
    let open = c
        .query(
            "SELECT p.batch_id, p.partition,
                    (SELECT min(l.line) FROM batch_line l
                      WHERE l.batch_id = p.batch_id AND l.partition = p.partition AND l.status IS NULL),
                    EXISTS (SELECT 1 FROM pgmq.q_batch q
                             WHERE q.message = jsonb_build_object('batch_id', p.batch_id, 'partition', p.partition)
                               AND q.read_ct > 0)
               FROM batch_partition p WHERE p.state = 'open'",
            &[],
        )
        .await?;
    // only started partitions: a partition queued behind others has no pass to stall
    let heads: Vec<((Uuid, i16), Option<i64>)> = open
        .iter()
        .filter(|r| r.get::<_, bool>(3))
        .map(|r| ((r.get(0), r.get(1)), r.get(2)))
        .collect();
    let stalled = stall.observe(now, &heads);
    let partitions_parked: i64 = c
        .query_one(
            "SELECT count(*) FROM batch_partition WHERE state = 'parked'",
            &[],
        )
        .await?
        .get(0);
    Ok(Gauges {
        batches,
        partitions_open: open.len() as i64,
        partitions_parked,
        stalled,
    })
}

/// Sample every `every` on its own connection (`connect(1)`), reconnecting quietly.
pub async fn run(connect: Connect, every: Duration, mut stop: watch::Receiver<bool>) {
    let mut stall = Stall::default();
    let mut conn: Option<Client> = None;
    while !*stop.borrow() {
        if conn.as_ref().is_none_or(|c| c.is_closed()) {
            conn = connect(1)
                .await
                .map_err(|e| tracing::warn!("batch monitor: {e}"))
                .ok();
        }
        if let Some(c) = &conn {
            match sample(c, &mut stall, Instant::now()).await {
                Ok(g) => {
                    for (state, n) in &g.batches {
                        metrics::gauge!(m::BATCHES, "state" => state.clone()).set(*n as f64);
                    }
                    metrics::gauge!(m::PARTITIONS_OPEN).set(g.partitions_open as f64);
                    metrics::gauge!(m::PARTITIONS_PARKED).set(g.partitions_parked as f64);
                    metrics::gauge!(m::PARTITION_STALLED).set(g.stalled.as_secs_f64());
                }
                Err(e) => {
                    tracing::warn!("batch monitor: {e}");
                    conn = None;
                }
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(every) => {}
            r = stop.changed() => if r.is_err() { return },
        }
    }
}
