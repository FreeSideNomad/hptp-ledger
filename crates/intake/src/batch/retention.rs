//! Retention (spec, "Results, counts and retention"): `BATCH_RETENTION_DAYS` after
//! `finished`, a batch's lines, partitions and failed accounts are deleted in slices, and it is
//! marked `expired`. Its messages in the `batch` queue go first: a message the Done path left
//! for its reader (its delete found it read again) would otherwise point at a deleted partition,
//! and every pass on it would end `Global`. (A finished batch has no parked partition, so no
//! open TSQ entry.) A sweep cut short is
//! finished by the next one: the batch stays `finished` until its last step.
use crate::db;
use ledger::LedgerError;
use ledger::clock::{self, Clock};
use ledger::prepared::Prepared;
use tokio_postgres::Client;
use uuid::Uuid;

pub const SLICE: i64 = 10_000;

/// Expire every batch finished more than `days` ago by `clock`; how many.
pub async fn sweep(c: &Client, clock: Clock, days: u32, slice: i64) -> Result<usize, LedgerError> {
    let now = clock::now(c, &Prepared::off(), clock).await?;
    let due = c
        .query(
            "SELECT batch_id FROM batches
              WHERE state = 'finished'
                AND finished_at < $1::text::timestamptz - make_interval(days => $2)",
            &[&now.to_string(), &(days as i32)],
        )
        .await?;
    for r in &due {
        let id: Uuid = r.get(0);
        c.execute(
            &format!(
                "DELETE FROM pgmq.q_{} WHERE message->>'batch_id' = $1::text",
                db::batch_queue().name()
            ),
            &[&id.to_string()],
        )
        .await?;
        while c
            .execute(
                "DELETE FROM batch_line WHERE ctid = ANY (ARRAY(
                     SELECT ctid FROM batch_line WHERE batch_id = $1 LIMIT $2))",
                &[&id, &slice],
            )
            .await?
            > 0
        {}
        c.execute("DELETE FROM batch_partition WHERE batch_id = $1", &[&id])
            .await?;
        c.execute(
            "DELETE FROM batch_failed_accounts WHERE batch_id = $1",
            &[&id],
        )
        .await?;
        c.execute(
            "UPDATE batches SET state = 'expired' WHERE batch_id = $1 AND state = 'finished'",
            &[&id],
        )
        .await?;
    }
    Ok(due.len())
}
