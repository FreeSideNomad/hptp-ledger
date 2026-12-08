-- The event chain (plan 2b, contract 1): the SHA-256, in lowercase hex, of the account's last
-- event's bytes. Each new event carries it as prev_hash. NULL until the account's first event
-- after this migration, which then carries prev_hash null and starts the chain.
ALTER TABLE account ADD COLUMN last_hash text;
