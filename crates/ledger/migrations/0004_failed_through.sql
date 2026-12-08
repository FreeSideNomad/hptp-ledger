-- The last day announced as failed for the account, never cleared (contract 4): a failed
-- account is announced again after every midnight it stays failed, and is done for every day
-- up to this one.
ALTER TABLE account ADD COLUMN failed_through date;
UPDATE account SET failed_through = day_end_failed WHERE failure_announced;
