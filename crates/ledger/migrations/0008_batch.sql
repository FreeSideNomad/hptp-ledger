-- Batch intake (docs/design/batch-intake.md, "Storage"): files of postings, decided in groups
-- by the batch workers. No foreign keys: the load COPYs up to 1,000,000 lines at once, and
-- retention deletes children before their batch.
CREATE TABLE batches (
    batch_id uuid PRIMARY KEY,
    state text NOT NULL CHECK (state IN ('queued', 'finished', 'expired')),
    lines bigint NOT NULL CHECK (lines > 0),
    file_sha256 bytea NOT NULL,
    uploaded_at timestamptz,
    open_partitions integer NOT NULL CHECK (open_partitions >= 0),
    finished_at timestamptz
);
CREATE INDEX batches_state ON batches (state, finished_at);

CREATE TABLE batch_partition (
    batch_id uuid NOT NULL,
    partition smallint NOT NULL CHECK (partition BETWEEN 0 AND 63),
    state text NOT NULL CHECK (state IN ('open', 'done', 'parked')),
    -- passes in a row that ended abnormally (a caught panic, a global error); reset by a pass
    -- that decides a line; at BATCH_MAX_FAILED_PASSES the partition is parked in the TSQ
    failed_passes integer NOT NULL DEFAULT 0,
    PRIMARY KEY (batch_id, partition)
);

CREATE TABLE batch_line (
    batch_id uuid NOT NULL,
    line bigint NOT NULL,
    partition smallint NOT NULL,
    account_id bigint NOT NULL,
    txn_id uuid NOT NULL,
    body jsonb NOT NULL,
    status text CHECK (status IN ('accepted', 'rejected', 'txn_id_conflict', 'not_found', 'failed')),
    result jsonb,
    PRIMARY KEY (batch_id, line)
);
CREATE UNIQUE INDEX batch_line_txn ON batch_line (batch_id, txn_id);
CREATE INDEX batch_line_status ON batch_line (batch_id, status);
CREATE INDEX batch_line_pending ON batch_line (batch_id, partition, line) WHERE status IS NULL;

CREATE TABLE batch_failed_accounts (
    batch_id uuid NOT NULL,
    account_id bigint NOT NULL,
    line bigint NOT NULL,
    reason text NOT NULL,
    PRIMARY KEY (batch_id, account_id)
);
