#!/bin/sh
# An initdb script (metrics.compose.yaml mounts it into postgres): the exporter's role in the
# ledger's database, the first time the volume is initialised.
set -eu
psql -v ON_ERROR_STOP=1 -q --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -v pw="${METRICS_PG_PASSWORD:-hptp_metrics}" -f /metrics/metrics-role.sql
