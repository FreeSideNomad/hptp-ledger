# Metrics for the load harness UI (plan 10b, Task 3)

Prometheus scrapes the ledger, the four consumers, PostgreSQL, Kafka and Kafka Connect at one
second, for the UI's queries (`hptp-load-ui/src/prom/queries.ts`). It is an override of plan 10's
stack (`compose.yaml`, `README.md`), so the baseline runs (`throughput`) leave it out.

## Start

    deploy/stack/metrics-up

It runs `docker compose -f compose.yaml -f metrics.compose.yaml --profile metrics up -d --build`,
creates the exporter's PostgreSQL role (`metrics-role.sql`, through `docker compose exec postgres
psql`), waits for Prometheus on `127.0.0.1:9090` and prints the `up` query. Settings, all optional:
`METRICS_PG_PASSWORD` (default `hptp_metrics`), `METRICS_PG_DB` (the ledger's database, default
`ledger`), `POSTGRES_USER` (default `postgres`).

Without metrics, leave `metrics.compose.yaml` out of the `-f` list. The service names, the
brokers' `kafka-N:9092` listener and the PostgreSQL superuser are assumed from plan 10 Task 9;
the list is at the top of `metrics.compose.yaml`.

## Kafka Connect and the JMX agent

`quay.io/debezium/connect:3.7.1.Final` (the version `crates/cdc/tests/support` uses) has the switch
but not the agent. Its `/docker-entrypoint.sh` sets `-javaagent:$KAFKA_HOME/libs/jmx_prometheus_javaagent*.jar=9404:$KAFKA_HOME/config/metrics.yaml`
when `ENABLE_JMX_EXPORTER=true`, but the image holds neither that jar nor `config/metrics.yaml`
(`/kafka/libs` has only `jolokia-jvm-1.7.2.jar`). So `connect.Dockerfile` adds
`jmx_prometheus_javaagent-1.0.1.jar` (SHA-1 verified: Maven Central publishes no SHA-256) and the
override sets `ENABLE_JMX_EXPORTER=true` and mounts `connect-jmx.yml` as `config/metrics.yaml`.
The rules keep only the connector's streaming `TotalNumberOfEventsSeen` and
`MilliSecondsBehindSource` (and three companions), named `debezium_metrics_<Attribute>`.

## Check by hand

1. Every target is up:

       curl -s localhost:9090/api/v1/query --data-urlencode 'query=up' | jq '.data.result[] | {job: .metric.job, up: .value[1]}'

   Eight jobs, each 1: `ledger`, `archiver`, `gl`, `readstore`, `recon`, `postgres`, `kafka`, `connect`.
   If `connect` is the one at 0 or `debezium_metrics_*` is empty, run
   `docker compose exec connect curl -s localhost:9404/metrics | grep debezium_metrics` and adjust
   the pattern in `connect-jmx.yml` to the bean names shown (the rule was written from Debezium's
   documented names and not run against a live connector).
2. Every query of `src/prom/queries.ts` returns a result during a `smoke` run: run
   `hptp-load run harness/profiles/smoke.toml`, and meanwhile send each query of the file to
   `localhost:9090/api/v1/query` (the UI sends the same ones); none may come back empty.
