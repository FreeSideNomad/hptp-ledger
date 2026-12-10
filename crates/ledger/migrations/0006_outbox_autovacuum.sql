-- The profiling runs: the outbox churns (the ledger inserts each event and deletes it in the
-- same transaction, 0002), so autovacuum visits it after every 1,000 dead or inserted rows
-- rather than a share of the table, and without the cost delay. The command queue (pgmq.q_ledger_commands)
-- gets the same settings from intake::db::migrate right after the queue is created: it does not
-- exist yet when these migrations run on a fresh database.
ALTER TABLE outbox SET (
    autovacuum_vacuum_scale_factor = 0,
    autovacuum_vacuum_threshold = 1000,
    autovacuum_vacuum_cost_delay = 0,
    autovacuum_vacuum_insert_scale_factor = 0
);
