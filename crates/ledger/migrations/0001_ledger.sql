-- The platform clock: NULL instant until a simulation sets it; production reads clock_timestamp().
CREATE TABLE platform_clock (
    one boolean PRIMARY KEY DEFAULT true CHECK (one),
    instant timestamptz
);
INSERT INTO platform_clock DEFAULT VALUES;

-- A transit (branch): its accounts' dates are calendar days in its time zone.
CREATE TABLE transit (
    id integer PRIMARY KEY,
    time_zone text NOT NULL
);

CREATE TABLE account (
    id bigserial PRIMARY KEY,
    transit_id integer NOT NULL REFERENCES transit (id),
    product text NOT NULL,
    product_version integer NOT NULL,
    opened_on date NOT NULL,
    open_day date NOT NULL,
    engine_state jsonb NOT NULL,
    -- the open day's day-end, computed after the last change (engine Pending); internal
    pending jsonb,
    -- the last event version; events are numbered from 1
    version bigint NOT NULL,
    -- the open day whose day-end could not be computed
    day_end_failed date,
    -- day_end_failed has been published for day_end_failed
    failure_announced boolean NOT NULL DEFAULT false,
    CHECK (pending IS NULL OR day_end_failed IS NULL),
    CHECK (day_end_failed IS NOT NULL OR NOT failure_announced)
);
CREATE INDEX account_transit_open_day ON account (transit_id, open_day);
CREATE INDEX account_flagged ON account (transit_id, day_end_failed) WHERE day_end_failed IS NOT NULL;

CREATE TABLE ledger_entry (
    account_id bigint NOT NULL REFERENCES account (id),
    sequence bigint NOT NULL,
    booking_date date NOT NULL,
    value_date date NOT NULL,
    txn_type smallint NOT NULL,
    amount numeric(38, 10) NOT NULL,
    system_generated boolean NOT NULL,
    parent_sequence bigint,
    adjustment boolean NOT NULL,
    txn_id uuid,
    PRIMARY KEY (account_id, sequence)
);
CREATE INDEX ledger_entry_value_date ON ledger_entry (account_id, value_date);

CREATE TABLE outbox (
    id bigserial PRIMARY KEY,
    event_id text NOT NULL UNIQUE,
    account_id bigint NOT NULL,
    transit_id integer NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    sent_at timestamptz
);
CREATE INDEX outbox_unsent ON outbox (id) WHERE sent_at IS NULL;

-- One row per decided command: the command as received and its outcome, for idempotent retries.
CREATE TABLE command_outcome (
    txn_id uuid PRIMARY KEY,
    command jsonb NOT NULL,
    outcome jsonb NOT NULL,
    decided_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
