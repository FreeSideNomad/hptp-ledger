#!/bin/sh
# Tests for scripts/run-local.sh's credential probe and pull limits, against the local Docker
# daemon, with a fake credential helper that never answers (as Docker Desktop's does when the
# macOS Keychain waits on a dialog). Each case pipes the script into bash, as the README's
# one-liner does. Not part of `cargo test`: run it by hand.
#
#   sh scripts/tests/run-local-limits.sh
#
# Needs Docker and git; pulls nothing big (the stalled pulls never start). Leaves nothing
# behind but its scratch directory, which it removes.
set -u

here=$(cd "$(dirname "$0")/../.." && pwd -P)
script="$here/scripts/run-local.sh"
ref=$(git -C "$here" rev-parse --abbrev-ref HEAD)
scratch=$(mktemp -d "${TMPDIR:-/tmp}/run-local-limits.XXXXXX")
trap 'pkill -f docker-credential-hang 2>/dev/null; rm -rf "$scratch"' EXIT
failures=0

# a credential helper that never answers, and a Docker configuration that names it
mkdir -p "$scratch/bin" "$scratch/cfg"
cat >"$scratch/bin/docker-credential-hang" <<'EOF'
#!/bin/sh
exec sleep 100000
EOF
chmod +x "$scratch/bin/docker-credential-hang"
real_cfg=${DOCKER_CONFIG:-$HOME/.docker}
context=$(docker context show 2>/dev/null || echo default)
printf '{"credsStore":"hang","currentContext":"%s"}\n' "$context" >"$scratch/cfg/config.json"
for d in contexts cli-plugins buildx; do
    [ -e "$real_cfg/$d" ] && ln -s "$real_cfg/$d" "$scratch/cfg/$d"
done

# run the script piped into bash, with the hanging helper; $1 names the case, the rest are
# settings. Sets OUT (its output), RC and SECS.
run_case() {
    name=$1
    shift
    rm -rf "$scratch/clone"
    start=$(date +%s)
    OUT=$(cat "$script" | env PATH="$scratch/bin:$PATH" DOCKER_CONFIG="$scratch/cfg" \
        HPTP_DIR="$scratch/clone" HPTP_REPO="$here" HPTP_REF="$ref" HPTP_PULL_PLATFORM=0 \
        "$@" bash 2>&1)
    RC=$?
    SECS=$(($(date +%s) - start))
    printf -- '--- %s: rc %s in %ss\n' "$name" "$RC" "$SECS"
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

no_stray_helper() { ! pgrep -f docker-credential-hang >/dev/null 2>&1; }

# 1. The probe: a credential helper that never answers stops the script within about 20 s,
#    with the Keychain hint, before any pull (no terminal to ask on, no fallback asked for).
run_case "probe, no fallback"
check "stops" '[ "$RC" != 0 ]'
check "within 20 s" '[ "$SECS" -le 20 ]'
check "names the credential helper" 'printf "%s" "$OUT" | grep -q "docker-credential-hang"'
check "prints the Keychain hint" 'printf "%s" "$OUT" | grep -q "Keychain"'
check "pulls nothing" '! printf "%s" "$OUT" | grep -q "pulling the images"'
check "leaves no helper running" 'no_stray_helper'

# 2. The fallback: with HPTP_CREDSTORE_FALLBACK=1 the script goes on with a temporary
#    configuration without the credential store, and pulls (HPTP_PULL_ONLY=1: then stops).
run_case "probe, fallback" HPTP_CREDSTORE_FALLBACK=1 HPTP_PULL_ONLY=1
check "succeeds" '[ "$RC" = 0 ]'
check "says it uses a temporary configuration" 'printf "%s" "$OUT" | grep -q "temporary Docker configuration"'
check "pulls the images" 'printf "%s" "$OUT" | grep -q "the images are pulled"'
check "leaves the configuration it was given unchanged" 'grep -q "\"credsStore\":\"hang\"" "$scratch/cfg/config.json"'
check "leaves no helper running" 'no_stray_helper'

# 3. The pull limit itself: with the probe off, a pull stuck on the helper prints nothing, and
#    is stopped after HPTP_PULL_STALL seconds without output; the docker CLI and its helper
#    are killed, not waited on (they don't stop on SIGTERM while the helper hangs).
docker image rm busybox:1.36.1 >/dev/null 2>&1
run_case "stalled pull" HPTP_CREDSTORE_PROBE=0 HPTP_PULL_STALL=10 HPTP_PULL_ONLY=1 HPTP_PULL_PLATFORM=1
check "stops" '[ "$RC" != 0 ]'
check "within 30 s" '[ "$SECS" -le 30 ]'
check "calls it a stall" 'printf "%s" "$OUT" | grep -q "no progress"'
check "prints the Keychain hint" 'printf "%s" "$OUT" | grep -q "Keychain"'
check "leaves no helper running" 'no_stray_helper'
check "leaves no docker pull running" '! pgrep -f "docker pull .*kafka-native" >/dev/null 2>&1'

echo
if [ "$failures" = 0 ]; then echo "all passed"; else echo "$failures failed"; exit 1; fi
