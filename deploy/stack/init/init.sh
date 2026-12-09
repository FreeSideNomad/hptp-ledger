#!/usr/bin/env bash
# The deployed stack's one-shot init (deploy/stack/compose.yaml), run once `migrate` has exited
# 0 (compose's depends_on): the repair role contract 3 names, pg_stat_statements in the ledger's
# database (plan 11's baseline reads it), and the connector registered and running.
# The consumers start after it exits 0. Safe to run again (`docker compose up` restarts it).
#
# Runs in the PostgreSQL image (psql); HTTP through bash's /dev/tcp, as that image has no curl.
set -euo pipefail

PG="postgres://${POSTGRES_USER}:${POSTGRES_PASSWORD}@postgres:5432/ledger"

# http METHOD HOST PORT PATH [BODY]: sets CODE (the status code) and BODY (after the headers)
http() {
  local body="${5:-}" reply status
  CODE="" BODY=""
  exec 3<>"/dev/tcp/$2/$3" || return 1
  printf '%s %s HTTP/1.1\r\nHost: %s\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: %s\r\n\r\n%s' \
    "$1" "$4" "$2" "${#body}" "$body" >&3
  reply=$(cat <&3)
  exec 3<&-
  status=${reply%%$'\r'*}
  CODE=$(echo "$status" | cut -d' ' -f2)
  BODY=${reply#*$'\r\n\r\n'}
}

# wait LIMIT WHAT COMMAND...: retries COMMAND each second, up to LIMIT seconds
wait_for() {
  local limit=$1 what=$2
  shift 2
  for _ in $(seq "$limit"); do
    if "$@" >/dev/null 2>&1; then
      echo "init: $what"
      return 0
    fi
    sleep 1
  done
  echo "init: $what: not within ${limit} s" >&2
  return 1
}

# the repair role (contract 3): SELECT on account and ledger_entry only
psql "$PG" -v ON_ERROR_STOP=1 -q -v pw="$LEDGER_REPAIR_PASSWORD" <<'SQL'
SELECT format('CREATE ROLE ledger_repair LOGIN PASSWORD %L', :'pw')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'ledger_repair') \gexec
GRANT SELECT ON account, ledger_entry TO ledger_repair;
SQL
echo "init: the repair role"

# the image preloads the library (shared_preload_libraries); the view needs the extension
psql "$PG" -v ON_ERROR_STOP=1 -q -c 'CREATE EXTENSION IF NOT EXISTS pg_stat_statements'
echo "init: pg_stat_statements"

connect_up() { http GET connect 8083 / && [ "$CODE" = 200 ]; }
wait_for 300 "Kafka Connect answers" connect_up

http GET connect 8083 /connectors/ledger-outbox
if [ "$CODE" = 404 ]; then
  http POST connect 8083 /connectors "$(cat /init/ledger-outbox.json)"
  if [ "$CODE" != 201 ] && [ "$CODE" != 409 ]; then
    echo "init: registering the connector: $CODE $BODY" >&2
    exit 1
  fi
  echo "init: the connector registered"
fi

running() {
  http GET connect 8083 /connectors/ledger-outbox/status || return 1
  local s=${BODY//[[:space:]]/}
  [[ "$s" == *'"connector":{"state":"RUNNING"'* ]] && [[ "$s" == *'"tasks":[{"id":0,"state":"RUNNING"'* ]]
}
wait_for 180 "the connector and its task run" running

slot_active() {
  [ "$(psql "$PG" -tAc "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'ledger_outbox' AND active")" = 1 ]
}
wait_for 180 "the replication slot is active" slot_active
echo "init: done"
