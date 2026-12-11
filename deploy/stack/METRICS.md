# Metrics for the load harness UI (plan 10b, Task 3)

Prometheus scrapes the ledger (its `api`, `batch-worker` and `sweep` containers), the four consumers, PostgreSQL, Kafka and Kafka Connect at one
second, for the UI's queries (`ui/src/prom/queries.ts`). The UI, served by the `load` service on
`http://127.0.0.1:8090/`, reaches Prometheus through its own `/prom/*` (`PROM_URL`,
`http://prometheus:9090` in the stack). It is an override of plan 10's
stack (`compose.yaml`, `README.md`), so the baseline runs (`throughput`) leave it out.

## Start

    make metrics             # from the repository root: the stack, `load` (the UI) and metrics
    deploy/stack/metrics-up  # the same without `load`

`make metrics` runs `metrics-up` with the Makefile's settings (the product, the clone for `load`,
the commit, and `--build` only when `../transaction-rules-0.2` exists) and the `load` profile, so
it can follow `make up` or replace it; it prints Prometheus's address, `http://127.0.0.1:9090`.
`metrics-up` runs `docker compose -f compose.yaml -f metrics.compose.yaml --profile metrics up -d --build`,
creates the exporter's PostgreSQL role (`metrics-role.sql`, through `docker compose exec postgres
psql`; a volume initialised under the override already has it, from `metrics-role.sh`, an initdb
script the override mounts into postgres), waits for Prometheus on `127.0.0.1:9090` and for its active targets, and prints them (job, instance, health). Settings, all optional:
`METRICS_PG_PASSWORD` (default `hptp_metrics`), `METRICS_PG_DB` (the ledger's database, default
`ledger`), `POSTGRES_USER` (default `postgres`), `PROMETHEUS_PORT` (Prometheus's host port, default
9090), `COMPOSE_PROJECT_NAME` (default `hptp-stack`: a profiling run's own stack, with its own ports). The default role password is public in this
repository: set `METRICS_PG_PASSWORD` if PostgreSQL is ever reachable beyond the compose network.
`metrics-up` exits non-zero if, within about 30 s, fewer than 10 active targets report or any is not up
(it names those), or the `ledger` job does not have exactly `WORKER_CONTAINERS + 1 + API_EXTRA + 1` targets. It judges `GET /api/v1/targets?state=active` (`metrics-targets-ok`, tested by
`sh scripts/tests/metrics-targets.sh`), not the `up` series, which still shows an earlier stack's
workers at 0 while the kept Prometheus volume's lookback lasts. `METRICS_UP_FLAGS`
replaces `--build`; `METRICS_WITH_LOAD=1` adds the `load` profile (it needs `HPTP_REPO_DIR`).

Without metrics, leave `metrics.compose.yaml` out of the `-f` list. What the override relies on in
`compose.yaml` (the service names, the brokers' `kafka-N:9092` listener, the PostgreSQL superuser
and database) is listed at the top of `metrics.compose.yaml`. `make down` removes Prometheus and
the exporters with the rest (`--remove-orphans`); Prometheus's volume `hptp-stack_prometheus-data`
stays (`docker volume rm hptp-stack_prometheus-data` drops it).

## Metrics through a reset and faults

The harness drives compose itself: a fault restarts a service, `POST /stack/reset` runs `down -v`
and `up -d`. The override gives `load` `COMPOSE_FILE` (compose.yaml and this override, as the
clone's paths in the container) and `COMPOSE_PROFILES=metrics`; with `COMPOSE_FILE` set the harness
leaves out its own `-f compose.yaml`, so its compose calls name the override and the profile too.
A reset therefore brings the stack back with the metrics on: Prometheus and the exporters
recreated (Prometheus's data is reset with the rest), the platform with `METRICS_ADDR`, Connect
with its agent, and the exporter's role created again by `metrics-role.sh` on the new volume.
`make preflight`, `smoke` and `soak` pass the same two variables to their one-off `load` container
while Prometheus runs. `HOST_LOAD=1` does not: there, a fault's restart or a reset turns the
metrics off until the next `make metrics`.

## Kafka Connect and the JMX agent

`quay.io/debezium/connect:3.7.1.Final` (the version `crates/cdc/tests/support` uses) has the switch
but not the agent. Its `/docker-entrypoint.sh` sets `-javaagent:$KAFKA_HOME/libs/jmx_prometheus_javaagent*.jar=9404:$KAFKA_HOME/config/metrics.yaml`
when `ENABLE_JMX_EXPORTER=true`, but the image holds neither that jar nor `config/metrics.yaml`
(`/kafka/libs` has only `jolokia-jvm-1.7.2.jar`). So `connect.Dockerfile` adds
`jmx_prometheus_javaagent-1.0.1.jar` (SHA-256 verified, computed from the Maven Central download; its published SHA-1 matches) and the
override sets `ENABLE_JMX_EXPORTER=true` and mounts `connect-jmx.yml` as `config/metrics.yaml`.
The rules keep only the connector's streaming `TotalNumberOfEventsSeen` and
`MilliSecondsBehindSource` (and three companions), named `debezium_metrics_<Attribute>`.

## Metric names the UI relies on

postgres_exporter v0.21.1 (`replication_slots` collector): `pg_replication_slots_slot_current_wal_lsn`
and `pg_replication_slots_slot_confirmed_flush_lsn`, labels `slot_name`, `slot_type`.
`stat_database` gives `pg_stat_database_xact_commit`, `stat_user_tables` gives
`pg_stat_user_tables_n_live_tup`; kafka_exporter gives `kafka_topic_partition_current_offset`.

## Check by hand

1. Every target is up:

       curl -s localhost:9090/api/v1/query --data-urlencode 'query=up' | jq '.data.result[] | {job: .metric.job, up: .value[1]}'

   Eight jobs, each 1: `ledger`, `archiver`, `gl`, `readstore`, `recon`, `postgres`, `kafka`, `connect`.
   The `ledger` job has one target per container of the ledger's roles (plan 11): `sweep:9100`, and
   the `api`, each `api-extra` and each `batch-worker` container by its address (`dns_sd_configs` on the
   service names), so with `WORKER_CONTAINERS=N` and `API_EXTRA=M` it has N + M + 2 targets, each its
   own `instance`.
   If `connect` is the one at 0 or `debezium_metrics_*` is empty, run
   `docker compose exec connect curl -s localhost:9404/metrics | grep debezium_metrics` and adjust
   the pattern in `connect-jmx.yml` to the bean names shown (the rule was written from Debezium's
   documented names and not run against a live connector).
2. Every query of `src/prom/queries.ts` returns a result during a `smoke` run: run
   `hptp-load run harness/profiles/smoke.toml`, and meanwhile send each query of the file to
   `localhost:9090/api/v1/query` (the UI sends the same ones); none may come back empty.
