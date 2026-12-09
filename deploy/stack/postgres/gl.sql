-- The GL's own database (plan 8). The ledger's database is POSTGRES_DB; its schema and the
-- publication come from the ledger's migration at start, and the init service adds the
-- repair role once that has run.
CREATE DATABASE gl;
