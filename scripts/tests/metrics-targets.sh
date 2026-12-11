#!/bin/sh
# Tests for deploy/stack/metrics-targets-ok, the judgement `make metrics` (deploy/stack/metrics-up)
# makes of Prometheus's active targets, with fixture JSON in the shape of
# `GET /api/v1/targets?state=active`. Not part of `cargo test`: run it by hand.
#
#   sh scripts/tests/metrics-targets.sh
#
# Needs jq; no Docker. JUDGE names another judge to run the same cases against (it reads the
# fixture on stdin).
set -u

here=$(cd "$(dirname "$0")/../.." && pwd -P)
judge=${JUDGE:-$here/deploy/stack/metrics-targets-ok}
failures=0

# targets JSON from lines of "job instance health"
fixture() {
    printf '{"status":"success","data":{"activeTargets":['
    sep=
    while read -r job inst health; do
        [ -n "$job" ] || continue
        printf '%s{"labels":{"job":"%s","instance":"%s"},"health":"%s","lastError":""}' \
            "$sep" "$job" "$inst" "$health"
        sep=,
    done
    printf '],"droppedTargets":[]}}\n'
}

# the ten targets of a healthy stack: eight jobs, the ledger's with api, sweep and one batch-worker
healthy='prometheus localhost:9090 up
kafka-exporter kafka-exporter:9308 up
postgres postgres_exporter:9187 up
cadvisor cadvisor:8080 up
node node-exporter:9100 up
ledger api:9464 up
ledger sweep:9464 up
ledger 172.20.0.14:9464 up
load load:9464 up
redpanda kafka-1:9644 up'

run_case() {
    name=$1
    OUT=$(printf '%s\n' "$2" | fixture | EXPECT_LEDGER=${3:-} "$judge" 2>&1)
    RC=$?
    printf -- '--- %s: rc %s\n' "$name" "$RC"
}

check() {
    if eval "$2"; then
        printf '    ok    %s\n' "$1"
    else
        printf '    FAIL  %s\n' "$1"
        failures=$((failures + 1))
        printf '%s\n' "$OUT" | sed 's/^/      | /' | tail -15
    fi
}

run_case "all up" "$healthy"
check "exits 0" '[ "$RC" -eq 0 ]'
check "prints the table" 'printf "%s\n" "$OUT" | grep -q "^ledger	172.20.0.14:9464	up$"'

run_case "one active target down" "$(printf '%s\n' "$healthy" | sed 's/^ledger 172.20.0.14:9464 up$/ledger 172.20.0.14:9464 down/')"
check "exits 1" '[ "$RC" -eq 1 ]'
check "names it" 'printf "%s\n" "$OUT" | grep -q "not up: ledger 172.20.0.14:9464 (down)"'

run_case "fewer than 10" "$(printf '%s\n' "$healthy" | sed '$d')"
check "exits 1" '[ "$RC" -eq 1 ]'
check "says how many" 'printf "%s\n" "$OUT" | grep -q "9 reported"'

run_case "one target not scraped yet" "$(printf '%s\n' "$healthy" | sed 's/^load load:9464 up$/load load:9464 unknown/')"
check "not ok" '[ "$RC" -ne 0 ]'
check "names it" 'printf "%s\n" "$OUT" | grep -q "not up: load load:9464 (unknown)"'

# EXPECT_LEDGER: the expected count of job `ledger` targets (WORKER_CONTAINERS + 1 + API_EXTRA + 1)
run_case "ledger count as expected" "$healthy" 3
check "exits 0" '[ "$RC" -eq 0 ]'

run_case "too few ledger targets" "$healthy" 4
check "exits 1" '[ "$RC" -eq 1 ]'
check "says how many" 'printf "%s\n" "$OUT" | grep -q "3 ledger target(s), expected 4"'

run_case "too many ledger targets (an api scraped twice)" "$(printf '%s\nledger api:9100 up\n' "$healthy")" 3
check "exits 1" '[ "$RC" -eq 1 ]'
check "says how many" 'printf "%s\n" "$OUT" | grep -q "4 ledger target(s), expected 3"'

run_case "no targets" ""
check "not ok" '[ "$RC" -ne 0 ]'

if [ "$failures" -eq 0 ]; then
    echo "all passed"
else
    echo "$failures check(s) failed"
    exit 1
fi
