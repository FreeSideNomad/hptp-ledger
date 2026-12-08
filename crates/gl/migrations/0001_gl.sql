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
CREATE INDEX IF NOT EXISTS line_transit_day ON gl.line (transit_id, booking_date);
