-- The GL's own database (plan 8). Idempotent: run at every start.
CREATE SCHEMA IF NOT EXISTS gl;

-- Each account's progress (contract 4's AccountProgress, serialised).
CREATE TABLE IF NOT EXISTS gl.account (
    account_id bigint PRIMARY KEY,
    transit_id integer,
    progress   jsonb NOT NULL
);

-- The last day written per transit.
CREATE TABLE IF NOT EXISTS gl.transit (
    transit_id      integer PRIMARY KEY,
    written_through date NOT NULL
);

-- The postings of days not yet written, keyed as the ledger's ledger_entry.
CREATE TABLE IF NOT EXISTS gl.line (
    account_id      bigint  NOT NULL,
    sequence        bigint  NOT NULL,
    transit_id      integer NOT NULL,
    booking_date    date    NOT NULL,
    value_date      date    NOT NULL,
    posting_type    text    NOT NULL,
    amount          numeric NOT NULL,
    adjustment      boolean NOT NULL,
    parent_sequence bigint,
    txn_id          uuid,
    PRIMARY KEY (account_id, sequence)
);
-- gl-perf: a record past ~2 KB is compressed out of line (TOAST) on every upsert, and the
-- 8-day window keeps every hash an account had in that time; lz4 is several times faster than
-- the default pglz. A server built without lz4 keeps pglz.
DO $$ BEGIN
    ALTER TABLE gl.account ALTER COLUMN progress SET COMPRESSION lz4;
EXCEPTION WHEN feature_not_supported THEN
    RAISE NOTICE 'lz4 is not supported: gl.account.progress keeps the default compression';
END $$;

CREATE INDEX IF NOT EXISTS line_transit_day ON gl.line (transit_id, booking_date);
