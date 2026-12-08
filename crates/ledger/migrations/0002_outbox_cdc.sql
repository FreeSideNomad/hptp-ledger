-- Debezium publishes the outbox (plan 5): the ledger inserts each event and deletes it in the
-- same transaction, and Debezium reads the insert from the WAL through this publication, which
-- publishes inserts only. Nothing marks a row sent any more.
DROP INDEX outbox_unsent;
ALTER TABLE outbox DROP COLUMN sent_at;
-- The event's bytes as the ledger serialised them, published and hashed unchanged (contract 1).
ALTER TABLE outbox ALTER COLUMN payload TYPE text USING payload::text;
CREATE PUBLICATION ledger_outbox FOR TABLE outbox WITH (publish = 'insert');
