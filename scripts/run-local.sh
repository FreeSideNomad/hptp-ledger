#!/bin/sh
# Get the latest hptp-ledger and run its stack (deploy/stack) on this machine with Docker:
#
#   curl -fsSL https://raw.githubusercontent.com/FreeSideNomad/hptp-ledger/main/scripts/run-local.sh | bash
#
# It clones the repository into $HPTP_DIR (default ~/hptp-ledger), or fast-forwards a clean
# clone, pulls the published images, starts the stack and its `load` service (the load
# harness's web UI and control API) without building anything, waits for them, checks the
# stack's Kafka settings, and prints the UI's URL. Only Docker (with Compose) and git are needed: the
# harness runs from the image. Safe to run again. Runs under sh, bash and zsh. Stop the stack
# with `make down` in $HPTP_DIR (always: a plain `docker compose down` leaves `load` running).
#
# The `load` service mounts /var/run/docker.sock: it restarts and resets the stack itself, so
# it has full control of this machine's Docker. Acceptable for a local test stack only.
#
# Settings (environment):
#   HPTP_DIR            the clone                    (default ~/hptp-ledger)
#   HPTP_REPO           the repository to clone      (default the GitHub repository)
#   HPTP_REF            the branch                   (default main)
#   HPTP_PULL_TIMEOUT   seconds allowed per image pull in all (default 1800)
#   HPTP_PULL_STALL     seconds a pull may go without any output before it counts as stuck
#                       (default 60; five times that once its download has started)
#   HPTP_PULL_PLATFORM  0: use the hptp-ledger image already on this machine, don't pull it
#   HPTP_PULL_ONLY      1: stop once the images are pulled
#   HPTP_SMOKE          1: run the smoke profile once the stack is up (about 5 minutes)
#   HPTP_CREDSTORE_PROBE     0: don't check Docker's credential helper before pulling
#   HPTP_CREDSTORE_FALLBACK  1: if the credential helper does not answer, carry on with a
#                       temporary Docker configuration without it (without asking)
#
# This script never changes Docker's own configuration. If Docker's credential helper (Docker
# Desktop's, on the macOS Keychain) does not answer, it can use a temporary configuration
# without the helper for its own pulls: the images are public.

set -eu

HPTP_DIR=${HPTP_DIR:-$HOME/hptp-ledger}
HPTP_REPO=${HPTP_REPO:-https://github.com/FreeSideNomad/hptp-ledger.git}
HPTP_REF=${HPTP_REF:-main}
HPTP_PULL_TIMEOUT=${HPTP_PULL_TIMEOUT:-1800}
HPTP_PULL_STALL=${HPTP_PULL_STALL:-60}
HPTP_PULL_PLATFORM=${HPTP_PULL_PLATFORM:-1}
HPTP_PULL_ONLY=${HPTP_PULL_ONLY:-0}
HPTP_SMOKE=${HPTP_SMOKE:-0}
HPTP_CREDSTORE_PROBE=${HPTP_CREDSTORE_PROBE:-1}
HPTP_CREDSTORE_FALLBACK=${HPTP_CREDSTORE_FALLBACK:-0}
# seconds the credential helper has to answer the probe
CREDSTORE_PROBE_LIMIT=15
PLATFORM_IMAGE=ghcr.io/freesidenomad/hptp-ledger:latest
STACK_FILE=deploy/stack/compose.yaml
STACK_PRODUCT_PATH=/app/products/everyday_savings.v2.json

say() { printf '==> %s\n' "$*"; }
fail() { printf 'run-local: %s\n' "$*" >&2; exit 1; }

# `docker compose` for the stack and its `load` service, with the ledger's product pinned and
# the clone named as the Makefile does (the `load` container mounts it at this same path)
# and its HEAD passed to the load containers (each run records it beside the image's commit)
stack() {
    env PRODUCT_PATH="$STACK_PRODUCT_PATH" HPTP_REPO_DIR="$HPTP_DIR" \
        HPTP_CLONE_COMMIT="${CLONE_COMMIT:-unknown}" \
        docker compose -f "$STACK_FILE" --profile load "$@"
}
# hptp-load in a one-off container of the `load` service, on the stack's network. -T and
# </dev/null: under `curl ... | bash` this script is bash's standard input, which an
# interactive `compose run` would read (and so swallow the rest of the script).
load() { stack run --rm --no-deps -T --entrypoint hptp-load load "$@" </dev/null; }

# A process and all its descendants, children first (listed before any is killed: a child
# whose parent dies is re-parented and could no longer be found).
tree() {
    for child in $(pgrep -P "$1" 2>/dev/null); do
        tree "$child"
    done
    echo "$1"
}

# Send signal $1 to each pid in the newline-separated list $2 (read line by line: zsh does
# not split an unquoted variable into words)
signal_all() {
    printf '%s\n' "$2" | while read -r p; do
        [ -z "$p" ] || kill "-$1" "$p" 2>/dev/null || true
    done
}

# Stop a process and its descendants: TERM, up to 3 s, then KILL. Never waits unbounded: the
# docker CLI ignores TERM while its credential helper hangs, and the helper ignores it too.
stop_tree() {
    pids=$(tree "$1")
    signal_all TERM "$pids"
    n=0
    while [ "$n" -lt 30 ] && kill -0 "$1" 2>/dev/null; do
        sleep 0.1
        n=$((n + 1))
    done
    signal_all KILL "$pids"
    n=0
    while [ "$n" -lt 20 ] && kill -0 "$1" 2>/dev/null; do
        sleep 0.1
        n=$((n + 1))
    done
    # reaps it: it is gone (or a zombie) by now, so this returns at once
    if ! kill -0 "$1" 2>/dev/null; then wait "$1" 2>/dev/null || true; fi
}

# Run a command, its output to the file $3, for at most $1 seconds in all and at most $2
# seconds without any new output (five times that once it has written something). Returns
# its status, 124 past the total limit, 125 when it stalled. macOS has no `timeout`.
run_watched() {
    limit=$1
    stall=$2
    log=$3
    shift 3
    : >"$log"
    "$@" >"$log" 2>&1 </dev/null &
    pid=$!
    waited=0
    quiet=0
    size=0
    while kill -0 "$pid" 2>/dev/null; do
        if [ "$waited" -ge "$limit" ]; then
            stop_tree "$pid"
            return 124
        fi
        now=$(wc -c <"$log" | tr -d ' ')
        if [ "$now" != "$size" ]; then
            size=$now
            quiet=0
        fi
        allowed=$stall
        [ "$size" = 0 ] || allowed=$((stall * 5))
        if [ "$quiet" -ge "$allowed" ]; then
            stop_tree "$pid"
            return 125
        fi
        sleep 1
        waited=$((waited + 1))
        quiet=$((quiet + 1))
    done
    wait "$pid"
}

# Run a command for at most $1 seconds; 124 when it was stopped.
with_limit() {
    wl_limit=$1
    shift
    wl_log=$(mktemp "${TMPDIR:-/tmp}/run-local.XXXXXX")
    wl_rc=0
    run_watched "$wl_limit" "$wl_limit" "$wl_log" "$@" || wl_rc=$?
    cat "$wl_log"
    rm -f "$wl_log"
    [ "$wl_rc" = 125 ] && wl_rc=124
    return "$wl_rc"
}

# Docker's configuration directory, and its credential store (`credsStore`), if any
docker_config_dir() { echo "${DOCKER_CONFIG:-$HOME/.docker}"; }
creds_store() {
    f="$(docker_config_dir)/config.json"
    [ -f "$f" ] || return 0
    sed -n 's/.*"credsStore"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' "$f" | head -n 1
}

# A temporary Docker configuration for this script: the current one's context and plugins,
# without its credential store. Docker's own configuration is not changed.
use_config_without_store() {
    from=$(docker_config_dir)
    TMP_DOCKER_CONFIG=$(mktemp -d "${TMPDIR:-/tmp}/run-local-docker.XXXXXX")
    trap 'rm -rf "$TMP_DOCKER_CONFIG"' EXIT
    context=$(sed -n 's/.*"currentContext"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' \
        "$from/config.json" 2>/dev/null | head -n 1)
    if [ -n "$context" ]; then
        printf '{"currentContext":"%s"}\n' "$context" >"$TMP_DOCKER_CONFIG/config.json"
    else
        echo '{}' >"$TMP_DOCKER_CONFIG/config.json"
    fi
    for d in contexts cli-plugins buildx; do
        if [ -e "$from/$d" ]; then ln -s "$from/$d" "$TMP_DOCKER_CONFIG/$d"; fi
    done
    DOCKER_CONFIG=$TMP_DOCKER_CONFIG
    export DOCKER_CONFIG
    say "using a temporary Docker configuration without the credential store for this script's"
    say "pulls ($TMP_DOCKER_CONFIG); $from/config.json is unchanged"
}

# Ask Docker's credential helper what a pull would: does it answer at all? Docker Desktop's
# waits on the macOS Keychain, sometimes behind a dialog, and every pull waits with it.
probe_creds_store() {
    store=$(creds_store)
    [ -n "$store" ] || return 0
    helper="docker-credential-$store"
    command -v "$helper" >/dev/null 2>&1 || return 0
    say "checking Docker's credential helper ($helper)"
    probe_rc=0
    with_limit "$CREDSTORE_PROBE_LIMIT" sh -c \
        "printf 'https://index.docker.io/v1/\n' | $helper get" >/dev/null 2>&1 || probe_rc=$?
    [ "$probe_rc" = 124 ] || return 0
    printf 'run-local: %s did not answer in %ss: every docker pull would wait on it\n' \
        "$helper" "$CREDSTORE_PROBE_LIMIT" >&2
    keychain_hint
    if [ "$HPTP_CREDSTORE_FALLBACK" = 1 ]; then
        use_config_without_store
        return 0
    fi
    if { : </dev/tty; } 2>/dev/null; then
        printf 'Carry on with a temporary Docker configuration without it (public images only)? [Y/n] ' >/dev/tty
        answer=""
        read -r answer </dev/tty || answer=n
        case "$answer" in
        "" | y | Y | yes | YES)
            use_config_without_store
            return 0
            ;;
        esac
    fi
    fail "stopped before pulling; run again with HPTP_CREDSTORE_FALLBACK=1 to use a temporary configuration without the credential helper"
}

keychain_hint() {
    cat >&2 <<'EOF'

A docker pull that never starts is usually Docker's credential helper waiting: Docker
Desktop's waits on the macOS Keychain (`"credsStore": "desktop"` in ~/.docker/config.json),
sometimes behind a Keychain dialog. Either approve the dialog ("Always Allow") and run this
again, or run it with HPTP_CREDSTORE_FALLBACK=1: it then pulls with a temporary Docker
configuration without the credential helper (the images are public, no login is needed):

    curl -fsSL https://raw.githubusercontent.com/FreeSideNomad/hptp-ledger/main/scripts/run-local.sh | HPTP_CREDSTORE_FALLBACK=1 bash

This script never changes your Docker configuration.
EOF
}

# The whole script is one function, called on its last line: under `curl ... | bash`, bash
# reads it to the end before running any of it.
main() {
    # ---- 1. the tools and the daemon
    for tool in git docker; do
        command -v "$tool" >/dev/null 2>&1 || fail "$tool is not installed (needed: Docker Desktop with Compose, and git)"
    done
    docker compose version >/dev/null 2>&1 || fail "docker compose is not available (install Docker Desktop, or the Compose plugin)"
    with_limit 30 docker info >/dev/null 2>&1 || fail "the Docker daemon does not answer: start Docker Desktop and try again"
    [ "$HPTP_CREDSTORE_PROBE" = 0 ] || probe_creds_store

    # ---- 2. the code
    if [ -d "$HPTP_DIR/.git" ]; then
        cd "$HPTP_DIR"
        [ -z "$(git status --porcelain)" ] || fail "$HPTP_DIR has local changes; commit or remove them first (this script never touches a dirty tree)"
        say "updating $HPTP_DIR ($HPTP_REF)"
        git fetch --quiet origin "$HPTP_REF"
        if [ "$(git rev-parse --abbrev-ref HEAD)" != "$HPTP_REF" ]; then
            git checkout --quiet "$HPTP_REF" 2>/dev/null || git checkout --quiet -b "$HPTP_REF" "origin/$HPTP_REF"
        fi
        git merge --quiet --ff-only "origin/$HPTP_REF" || fail "$HPTP_DIR has diverged from origin/$HPTP_REF; fast-forward it by hand"
    elif [ -e "$HPTP_DIR" ]; then
        fail "$HPTP_DIR exists and is not a git clone; set HPTP_DIR to another directory"
    else
        say "cloning $HPTP_REPO ($HPTP_REF) into $HPTP_DIR"
        git clone --quiet --branch "$HPTP_REF" "$HPTP_REPO" "$HPTP_DIR"
        cd "$HPTP_DIR"
    fi
    # the clone's absolute path: the `load` container mounts it at the same path
    HPTP_DIR=$(pwd -P)
    CLONE_COMMIT=$(git rev-parse HEAD)
    if [ "$HPTP_REF" != main ]; then
        printf 'run-local: WARNING: HPTP_REF is %s, but the image is %s (built from main):\n' \
            "$HPTP_REF" "$PLATFORM_IMAGE" >&2
        printf '           the code run is main'"'"'s, the profiles and stack settings %s'"'"'s;\n' "$HPTP_REF" >&2
        printf '           each run records both commits (results.json, commits)\n' >&2
    fi
    [ -f "$STACK_FILE" ] || fail "$HPTP_DIR has no $STACK_FILE: this version of hptp-ledger has no local stack yet"

    # ---- 3. the images (each pull with a time limit), then the stack, without building
    say "pulling the images"
    images=$(stack config --images | sort -u)
    printf '%s\n' "$images" | while read -r image; do
        [ -n "$image" ] || continue
        if [ "$image" = "$PLATFORM_IMAGE" ] && [ "$HPTP_PULL_PLATFORM" = 0 ]; then
            docker image inspect "$image" >/dev/null 2>&1 || fail "HPTP_PULL_PLATFORM=0 but $image is not on this machine"
            say "  $image (kept as it is on this machine)"
            continue
        fi
        say "  $image"
        pull_rc=0
        pull_log=$(mktemp "${TMPDIR:-/tmp}/run-local-pull.XXXXXX")
        run_watched "$HPTP_PULL_TIMEOUT" "$HPTP_PULL_STALL" "$pull_log" docker pull "$image" || pull_rc=$?
        if [ "$pull_rc" = 124 ]; then
            printf 'run-local: pulling %s took longer than %ss in all\n' "$image" "$HPTP_PULL_TIMEOUT" >&2
            rm -f "$pull_log"
            exit 1
        elif [ "$pull_rc" = 125 ]; then
            printf 'run-local: pulling %s made no progress for %ss: stopped\n' "$image" "$HPTP_PULL_STALL" >&2
            [ -s "$pull_log" ] || keychain_hint
            rm -f "$pull_log"
            exit 1
        elif [ "$pull_rc" != 0 ]; then
            sed 's/^/    /' "$pull_log" >&2
            rm -f "$pull_log"
            fail "could not pull $image"
        fi
        rm -f "$pull_log"
    done
    say "the images are pulled"
    [ "$HPTP_PULL_ONLY" != 1 ] || return 0

    say "starting the stack and its load service"
    stack up -d --no-build

    say "waiting for the ledger's migrations, the stack's one-shot init, and the ledger's api and sweep"
    for one in migrate init; do
        i=0
        until [ "$(stack ps -a --format '{{.State}} {{.ExitCode}}' "$one")" = "exited 0" ]; do
            case "$(stack ps -a --format '{{.State}}' "$one")" in
            exited) fail "$one failed; see: docker compose -f $STACK_FILE logs $one" ;;
            esac
            i=$((i + 1))
            [ "$i" -lt 300 ] || fail "$one did not finish in 300 s; see: docker compose -f $STACK_FILE logs $one"
            sleep 1
        done
    done
    for svc in api sweep; do
        i=0
        until [ "$(docker inspect --format '{{.State.Health.Status}}' "$(stack ps -q "$svc")" 2>/dev/null)" = healthy ]; do
            i=$((i + 1))
            [ "$i" -lt 300 ] || fail "$svc is not healthy after 300 s; see: docker compose -f $STACK_FILE logs $svc"
            sleep 1
        done
    done

    i=0
    until [ "$(docker inspect --format '{{.State.Health.Status}}' "$(stack ps -q load)" 2>/dev/null)" = healthy ]; do
        i=$((i + 1))
        [ "$i" -lt 60 ] || fail "the load service is not healthy after 60 s; see: docker compose -f $STACK_FILE --profile load logs load"
        sleep 1
    done

    # ---- 4. preflight, from the image, on the stack's own network
    say "preflight: the Kafka broker and topic settings"
    load preflight || fail "preflight found differences (above)"

    # ---- 5. where it runs
    port() { sed -n "s/^$1=//p" deploy/stack/.env; }
    echo
    say "the stack is up"
    echo "    the UI   http://127.0.0.1:$(port LOAD_PORT)/"
    echo "    (the load harness's control API is on the same address: GET /stack, POST /runs;"
    echo "    the other services' ports are in $HPTP_DIR/deploy/stack/.env)"
    echo
    echo "Run the smoke profile (about 5 minutes; one run per stack):  cd $HPTP_DIR && make smoke"
    echo "Stop it with:  cd $HPTP_DIR && make down"
    if [ "$HPTP_SMOKE" = 1 ]; then
        echo
        say "the smoke profile (about 5 minutes)"
        load run harness/profiles/smoke.toml || fail "the smoke run did not pass (above; results in $HPTP_DIR/runs)"
    fi
}

main "$@"
