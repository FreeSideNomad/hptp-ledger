-- Batches drain one at a time, in commit order (docs/design/batch-intake.md, "Mixed measurement",
-- "One batch at a time"). `seq` is set at the load's commit, under the commit lock, so its order
-- is commit order. `released`: the batch's partition messages were sent, by the release rule
-- (`release_next`, at a load or a finish, under the commit lock). Batches loaded
-- before this migration were sent at their load: released (batches queued at the migration may
-- still drain together; new ones wait for them). New rows default to not released.
CREATE SEQUENCE batch_seq;
ALTER TABLE batches
    ADD COLUMN seq bigint,
    ADD COLUMN released boolean NOT NULL DEFAULT true;
ALTER TABLE batches ALTER COLUMN released SET DEFAULT false;
CREATE INDEX batches_waiting ON batches (seq) WHERE state = 'queued' AND NOT released;
