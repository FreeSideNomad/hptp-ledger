//! The upload's step 3: the spooled lines loaded in one short transaction, ordered with every
//! other load by the commit lock; at its commit the release rule runs (one batch at a time: `release_next`).
use crate::batch::fifo_group;
use crate::batch::spool::Spooled;
use crate::db::BATCH_QUEUE;
use bytes::BytesMut;
use futures::SinkExt;
use jiff::Timestamp;
use ledger::LedgerError;
use ledger::clock::{self, Clock};
use ledger::prepared::Prepared;
use reliable_command::queue::GROUP_HEADER;
use serde_json::{Value, json};
use tokio::io::AsyncReadExt;
use tokio_postgres::{Client, GenericClient};
use uuid::Uuid;

/// A committed batch, as its upload's answer names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Committed {
    pub batch_id: Uuid,
    pub lines: i64,
    pub sha256: [u8; 32],
    pub uploaded_at: Timestamp,
}

pub enum Loaded {
    /// This upload committed it.
    New(Committed),
    /// Another upload of the same id committed first.
    Existing(Committed),
}

#[derive(Debug)]
pub enum LoadError {
    Db(tokio_postgres::Error),
    Ledger(LedgerError),
    Io(std::io::Error),
}

impl From<tokio_postgres::Error> for LoadError {
    fn from(e: tokio_postgres::Error) -> Self {
        LoadError::Db(e)
    }
}
impl From<LedgerError> for LoadError {
    fn from(e: LedgerError) -> Self {
        LoadError::Ledger(e)
    }
}
impl From<std::io::Error> for LoadError {
    fn from(e: std::io::Error) -> Self {
        LoadError::Io(e)
    }
}

/// Step 1's check, and the load's check again under the id's lock.
pub async fn committed(
    c: &impl GenericClient,
    batch_id: Uuid,
) -> Result<Option<Committed>, tokio_postgres::Error> {
    let row = c
        .query_opt(
            "SELECT lines, file_sha256, (extract(epoch FROM uploaded_at) * 1000000)::bigint
               FROM batches WHERE batch_id = $1",
            &[&batch_id],
        )
        .await?;
    Ok(row.map(|r| {
        let sha: Vec<u8> = r.get(1);
        Committed {
            batch_id,
            lines: r.get(0),
            sha256: sha.try_into().expect("a SHA-256 is 32 bytes"),
            uploaded_at: Timestamp::from_microsecond(r.get(2)).expect("a stored instant"),
        }
    }))
}

/// Load `s` as batch `batch_id` (spec, "Upload", step 3). A failure rolls everything back.
pub async fn load(
    c: &mut Client,
    clock: Clock,
    batch_id: Uuid,
    s: &Spooled,
) -> Result<Loaded, LoadError> {
    let tx = c.transaction().await?;
    tx.batch_execute("SET LOCAL statement_timeout = '300s'")
        .await?;
    tx.execute(
        "SELECT pg_advisory_xact_lock(hashtext('batch:' || $1::text))",
        &[&batch_id.to_string()],
    )
    .await?;
    if let Some(found) = committed(&tx, batch_id).await? {
        tx.rollback().await?;
        return Ok(Loaded::Existing(found));
    }
    let partitions = i32::try_from(s.partitions.len()).expect("at most 64");
    tx.execute(
        "INSERT INTO batches (batch_id, state, lines, file_sha256, open_partitions)
         VALUES ($1, 'queued', $2, $3, $4)",
        &[&batch_id, &s.lines, &s.sha256.as_slice(), &partitions],
    )
    .await?;
    let sink = tx
        .copy_in("COPY batch_line (batch_id, line, partition, account_id, txn_id, body) FROM STDIN")
        .await?;
    let mut sink = std::pin::pin!(sink);
    let mut file = tokio::fs::File::open(s.file.path()).await?;
    loop {
        let mut buf = BytesMut::with_capacity(64 * 1024);
        if file.read_buf(&mut buf).await? == 0 {
            break;
        }
        sink.send(buf.freeze()).await?;
    }
    let copied = sink.as_mut().finish().await?;
    assert_eq!(copied as i64, s.lines, "the spool holds every checked line");
    tx.execute(
        "INSERT INTO batch_partition (batch_id, partition, state)
         SELECT $1, p, 'open' FROM unnest($2::int2[]) AS p",
        &[&batch_id, &s.partitions],
    )
    .await?;
    tx.execute(
        "SELECT pg_advisory_xact_lock(hashtext('batch_commit'))",
        &[],
    )
    .await?;
    let uploaded_at = clock::now(&tx, &Prepared::off(), clock).await?;
    tx.execute(
        "UPDATE batches SET uploaded_at = $2::text::timestamptz, seq = nextval('batch_seq')
          WHERE batch_id = $1",
        &[&batch_id, &uploaded_at.to_string()],
    )
    .await?;
    // one batch at a time: this batch, or an older one left waiting, is released only if no
    // batch is released and unfinished
    release_next(&tx).await?;
    tx.commit().await?;
    Ok(Loaded::New(Committed {
        batch_id,
        lines: s.lines,
        sha256: s.sha256,
        uploaded_at,
    }))
}

/// One message `{batch_id, partition}` per partition, each on its partition's FIFO group.
pub async fn send(
    c: &impl GenericClient,
    batch_id: Uuid,
    partitions: &[i16],
) -> Result<(), tokio_postgres::Error> {
    let msgs: Vec<Value> = partitions
        .iter()
        .map(|p| json!({"batch_id": batch_id, "partition": p}))
        .collect();
    let headers: Vec<Value> = partitions
        .iter()
        .map(|p| json!({ GROUP_HEADER: fifo_group(*p) }))
        .collect();
    c.query(
        "SELECT pgmq.send_batch($1::text, $2::jsonb[], $3::jsonb[])",
        &[&BATCH_QUEUE, &msgs, &headers],
    )
    .await?;
    Ok(())
}

/// The release rule (spec, "One batch at a time"): if no batch is `queued` and released, the
/// `queued`, unreleased batch with the lowest `seq` is released and its messages sent; its id.
/// The load and the finish both call it, only under the commit lock, so two transactions never
/// both release, and a state with batches waiting and none released heals at the next call.
pub async fn release_next(c: &impl GenericClient) -> Result<Option<Uuid>, tokio_postgres::Error> {
    let Some(row) = c
        .query_opt(
            "UPDATE batches SET released = true
              WHERE batch_id = (SELECT batch_id FROM batches
                                 WHERE state = 'queued' AND NOT released ORDER BY seq LIMIT 1)
                AND NOT EXISTS (SELECT 1 FROM batches WHERE state = 'queued' AND released)
             RETURNING batch_id",
            &[],
        )
        .await?
    else {
        return Ok(None);
    };
    let id: Uuid = row.get(0);
    let partitions: Vec<i16> = c
        .query(
            "SELECT partition FROM batch_partition WHERE batch_id = $1 ORDER BY partition",
            &[&id],
        )
        .await?
        .iter()
        .map(|r| r.get(0))
        .collect();
    send(c, id, &partitions).await?;
    Ok(Some(id))
}
