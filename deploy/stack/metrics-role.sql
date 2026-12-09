-- The role postgres_exporter connects as (applied by metrics-up; safe to run again).
-- Run in the ledger's database as a superuser: psql -v pw=... -f metrics-role.sql
-- pg_stat_database, pg_stat_user_tables and pg_replication_slots are readable by any role, so
-- the role is a plain login: no pg_monitor, no table privileges, no pg_stat_activity detail.
SELECT format('CREATE ROLE hptp_metrics LOGIN PASSWORD %L', :'pw')
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'hptp_metrics') \gexec
ALTER ROLE hptp_metrics WITH LOGIN PASSWORD :'pw' NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;
