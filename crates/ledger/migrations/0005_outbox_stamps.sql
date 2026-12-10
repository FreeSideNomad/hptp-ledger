-- Profiling stamps: when the api accepted the command and when the worker began handling it.
-- Debezium's EventRouter adds them to the Kafka record as the headers `hptp-accepted-at` and
-- `hptp-handled-at` (null for events no command caused: the sweep's rolls, cancellations).
ALTER TABLE outbox ADD COLUMN accepted_at timestamptz;
ALTER TABLE outbox ADD COLUMN handled_at timestamptz;
