//! Reading, marking and deleting the ledger's outbox rows (plan 2's `outbox` table).
use std::time::Duration;
use tokio::sync::watch;
use tokio_postgres::Client;

/// An outbox row to publish.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub id: i64,
    pub account_id: i64,
    /// The event as PostgreSQL prints the `jsonb` payload.
    pub payload: String,
}

/// Up to `limit` unsent rows, in id order (the `outbox_unsent` index).
///
/// A row whose transaction commits after a later id was read is not skipped: it is still
/// unsent, so a later call reads it. An account's rows are written under its row lock, so
/// their ids are in version order, and a later version is visible only once every earlier
/// one is.
pub async fn unsent(c: &Client, limit: i64) -> Result<Vec<Row>, tokio_postgres::Error> {
    Ok(c.query(
        "SELECT id, account_id, payload::text FROM outbox
             WHERE sent_at IS NULL ORDER BY id LIMIT $1",
        &[&limit],
    )
    .await?
    .iter()
    .map(|r| Row {
        id: r.get(0),
        account_id: r.get(1),
        payload: r.get(2),
    })
    .collect())
}

/// Mark rows sent, after Kafka acknowledged every one of them.
pub async fn mark_sent(c: &Client, rows: &[Row]) -> Result<(), tokio_postgres::Error> {
    let ids: Vec<i64> = rows.iter().map(|r| r.id).collect();
    c.execute(
        "UPDATE outbox SET sent_at = clock_timestamp() WHERE id = ANY($1)",
        &[&ids],
    )
    .await?;
    Ok(())
}

/// Ids a cleanup looks at past the smallest one, at most: about 130 ms of primary key. A
/// backlog of old sent rows larger than this is deleted over several cleanups.
pub const CLEANUP_SCAN: i64 = 1_000_000;
/// The backlog's count stops here: counting every unsent row of a long outage would take
/// longer than the statement timeout.
pub const BACKLOG_CAP: i64 = 100_000;

/// Delete sent rows older than `retention`, `batch` at a time, below the first row that must
/// stay (unsent, or sent within `retention`) and within [`CLEANUP_SCAN`] ids of the smallest.
/// Stops between statements when `stop` turns true. Returns the rows deleted.
///
/// The cut is read in one statement and the rows deleted in later ones, so a transaction can
/// commit an unsent row below the cut in between: [`delete_sent_below`] checks each row again.
pub async fn cleanup(
    c: &Client,
    retention: Duration,
    batch: i64,
    stop: &watch::Receiver<bool>,
) -> Result<u64, tokio_postgres::Error> {
    let keep_from: i64 = c
        .query_one(
            "SELECT coalesce(
                 (SELECT id FROM outbox
                  WHERE id < (SELECT min(id) FROM outbox) + $2
                    AND (sent_at IS NULL
                         OR sent_at >= clock_timestamp() - make_interval(secs => $1))
                  ORDER BY id LIMIT 1),
                 least((SELECT min(id) FROM outbox) + $2, (SELECT max(id) + 1 FROM outbox)),
                 0)",
            &[&retention.as_secs_f64(), &CLEANUP_SCAN],
        )
        .await?
        .get(0);
    delete_sent_below(c, keep_from, retention, batch, stop).await
}

/// Delete rows with an id below `below` that were sent longer than `retention` ago, `batch` at
/// a time, until none is left or `stop` turns true. An unsent row is never deleted, whatever
/// `below` is. Returns the rows deleted.
pub async fn delete_sent_below(
    c: &Client,
    below: i64,
    retention: Duration,
    batch: i64,
    stop: &watch::Receiver<bool>,
) -> Result<u64, tokio_postgres::Error> {
    let mut total = 0;
    while !*stop.borrow() {
        let n = c
            .execute(
                "DELETE FROM outbox WHERE id IN (
                     SELECT id FROM outbox
                     WHERE id < $1
                       AND sent_at < clock_timestamp() - make_interval(secs => $3)
                     ORDER BY id LIMIT $2)",
                &[&below, &batch, &retention.as_secs_f64()],
            )
            .await?;
        total += n;
        if n == 0 {
            break;
        }
    }
    Ok(total)
}

/// The relay's lag: unsent rows, counted up to [`BACKLOG_CAP`], and the age in seconds of the
/// first unsent row by id. Both start at the `outbox_unsent` index's first entry; while a
/// snapshot older than recent marks exists anywhere on the primary, the index still holds the
/// entries of rows marked since, and both (and [`unsent`]) walk them (see the plan's
/// deployment preconditions).
pub async fn backlog(c: &Client) -> Result<(i64, Option<f64>), tokio_postgres::Error> {
    let r = c
        .query_one(
            "SELECT (SELECT count(*) FROM (
                         SELECT 1 FROM outbox WHERE sent_at IS NULL LIMIT $1) u),
                    (SELECT extract(epoch FROM clock_timestamp() - created_at)::float8
                     FROM outbox WHERE sent_at IS NULL ORDER BY id LIMIT 1)",
            &[&BACKLOG_CAP],
        )
        .await?;
    Ok((r.get(0), r.get(1)))
}
