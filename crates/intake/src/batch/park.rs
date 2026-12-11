//! Parking a partition (spec, "The batch worker", step 3, and "Failed passes and outages"):
//! the goal is not to handle every failure automatically, but to leave the batch consistent and
//! let an operator resume it. A partition whose passes keep ending abnormally (a panic, a global
//! error) is parked whole: its message goes to reliable-command's TSQ, hidden for good, so its
//! FIFO group waits; no line is failed. The operator resumes it with [`resume`].
use crate::batch::pass::Job;
use crate::db;
use reliable_command::queue::{Message, Queue};
use reliable_command::tsq;
use tokio_postgres::Client;
use uuid::Uuid;

/// Park `job`'s partition, under its lease: the state first, so a park cut short before the
/// TSQ entry is parked again by the message's next reader. The TSQ entry's id; `None` if the
/// message was read again meanwhile (its next reader parks it).
pub async fn park(
    c: &mut Client,
    q: &Queue,
    msg: &Message,
    job: &Job,
    failed_passes: i32,
) -> Result<Option<i64>, tokio_postgres::Error> {
    c.execute(
        "UPDATE batch_partition SET state = 'parked'
          WHERE batch_id = $1 AND partition = $2 AND state = 'open'",
        &[&job.batch_id, &job.partition],
    )
    .await?;
    let reason = format!("{failed_passes} failed passes in a row");
    let entry = tsq::put(c, q, msg, &reason).await?;
    tracing::error!(
        "batch {} partition {} parked in the TSQ ({reason}); resume it with \
         POST /batches/{}/partitions/{}/resume",
        job.batch_id,
        job.partition,
        job.batch_id,
        job.partition
    );
    Ok(entry)
}

/// One more pass of `job`'s partition ended abnormally. Run on a fresh connection, best-effort.
pub async fn count_failed_pass(c: &Client, job: &Job) -> Result<u64, tokio_postgres::Error> {
    c.execute(
        "UPDATE batch_partition SET failed_passes = failed_passes + 1
          WHERE batch_id = $1 AND partition = $2 AND state = 'open'",
        &[&job.batch_id, &job.partition],
    )
    .await
}

/// What a resume found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resume {
    Resumed,
    NotParked,
    NotFound,
}

/// The operator's resume: the partition goes back to `open` with no failed passes, then its
/// open TSQ entry is retried (`tsq::retry`: visible again, at the head of its FIFO group).
/// Running it again after a failure part-way finishes the job. Waits at most 15 s for the
/// partition's lease (`lock_timeout`, then the error `55P03`, which the API answers with 503);
/// the wait stays under the read connections' 20 s `statement_timeout`, whose `57014` would
/// otherwise answer 500 first.
pub async fn resume(
    c: &mut Client,
    batch_id: Uuid,
    partition: i16,
) -> Result<Resume, tokio_postgres::Error> {
    let Some(row) = c
        .query_opt(
            "SELECT state FROM batch_partition WHERE batch_id = $1 AND partition = $2",
            &[&batch_id, &partition],
        )
        .await?
    else {
        return Ok(Resume::NotFound);
    };
    let reopened = row.get::<_, String>(0) == "parked" && {
        // a park under way holds the partition's lease until its TSQ entry is written: wait for
        // it, so the entry is there to retry below (the parked head keeps every other pass of
        // this partition out, so the wait is short)
        // bounded: past it, `55P03` and the partition stays parked; the operator tries again
        let tx = c.transaction().await?;
        tx.batch_execute("SET LOCAL lock_timeout = '15s'").await?;
        tx.execute(
            "SELECT pg_advisory_xact_lock(hashtext('batch_partition'), $1::int4)",
            &[&i32::from(partition)],
        )
        .await?;
        let n = tx
            .execute(
                "UPDATE batch_partition SET state = 'open', failed_passes = 0
                  WHERE batch_id = $1 AND partition = $2 AND state = 'parked'",
                &[&batch_id, &partition],
            )
            .await?;
        tx.commit().await?;
        n == 1
    };
    let q = db::batch_queue();
    let want = Job {
        batch_id,
        partition,
    };
    let mut retried = false;
    for item in tsq::list(&*c, &q).await? {
        if serde_json::from_value::<Job>(item.message).ok() == Some(want) {
            retried |= tsq::retry(c, &q, item.id).await?;
        }
    }
    Ok(if reopened || retried {
        Resume::Resumed
    } else {
        Resume::NotParked
    })
}
