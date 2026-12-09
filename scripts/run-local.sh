#!/bin/sh
# Get the latest hptp-ledger and run its stack (deploy/stack) on this machine with Docker:
#
#   curl -fsSL https://raw.githubusercontent.com/FreeSideNomad/hptp-ledger/main/scripts/run-local.sh | bash
#
# It clones the repository into $HPTP_DIR (default ~/hptp-ledger), or fast-forwards a clean
# clone, pulls the published images, starts the stack without building anything, waits for
# it, checks its Kafka settings, and prints where it runs. Safe to run again. Runs under sh,
# bash and zsh. Stop the stack with `make down` (or `docker compose -f deploy/stack/compose.yaml
# down -v`) in $HPTP_DIR.
#
# Settings (environment):
#   HPTP_DIR            the clone                    (default ~/hptp-ledger)
#   HPTP_REPO           the repository to clone      (default the GitHub repository)
#   HPTP_REF            the branch                   (default main)
#   HPTP_PULL_TIMEOUT   seconds allowed per image pull (default 600)
#   HPTP_PULL_PLATFORM  0: use the hptp-ledger image already on this machine, don't pull it
#   HPTP_SERVE          0: don't start the control API even when cargo is installed
#
# This script never changes Docker's own configuration.

set -eu

HPTP_DIR=${HPTP_DIR:-$HOME/hptp-ledger}
HPTP_REPO=${HPTP_REPO:-https://github.com/FreeSideNomad/hptp-ledger.git}
HPTP_REF=${HPTP_REF:-main}
HPTP_PULL_TIMEOUT=${HPTP_PULL_TIMEOUT:-600}
HPTP_PULL_PLATFORM=${HPTP_PULL_PLATFORM:-1}
HPTP_SERVE=${HPTP_SERVE:-1}
PLATFORM_IMAGE=ghcr.io/freesidenomad/hptp-ledger:latest
STACK_FILE=deploy/stack/compose.yaml
STACK_PRODUCT_PATH=/app/products/everyday_savings.v2.json

say() { printf '==> %s\n' "$*"; }
fail() { printf 'run-local: %s\n' "$*" >&2; exit 1; }

# `docker compose` for the stack, with the ledger's product pinned as the Makefile pins it
stack() { env PRODUCT_PATH="$STACK_PRODUCT_PATH" docker compose -f "$STACK_FILE" "$@"; }

# Run a command for at most $1 seconds (macOS has no `timeout`); 124 when it was stopped.
with_limit() {
    limit=$1
    shift
    "$@" &
    pid=$!
    waited=0
    while kill -0 "$pid" 2>/dev/null; do
        if [ "$waited" -ge "$limit" ]; then
            kill "$pid" 2>/dev/null || true
            wait "$pid" 2>/dev/null || true
            return 124
        fi
        sleep 1
        waited=$((waited + 1))
    done
    wait "$pid"
}

keychain_hint() {
    cat >&2 <<'EOF'

A docker pull that never starts is often Docker Desktop's credential helper waiting on the
macOS Keychain (`"credsStore": "desktop"` in ~/.docker/config.json), sometimes behind a
Keychain dialog. Approve the dialog ("Always Allow"), or run this script with a Docker
configuration that has no credential store, for example:

    mkdir -p ~/.docker-nokeychain
    echo '{"currentContext":"desktop-linux"}' > ~/.docker-nokeychain/config.json
    ln -sfn ~/.docker/contexts ~/.docker-nokeychain/contexts
    ln -sfn ~/.docker/cli-plugins ~/.docker-nokeychain/cli-plugins
    DOCKER_CONFIG=~/.docker-nokeychain bash run-local.sh

The images are public, so no login is needed. This script does not change your Docker
configuration.
EOF
}

# ---- 1. the tools and the daemon
for tool in git docker; do
    command -v "$tool" >/dev/null 2>&1 || fail "$tool is not installed (needed: Docker Desktop with Compose, and git)"
done
docker compose version >/dev/null 2>&1 || fail "docker compose is not available (install Docker Desktop, or the Compose plugin)"
with_limit 30 docker info >/dev/null 2>&1 || fail "the Docker daemon does not answer: start Docker Desktop and try again"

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
    with_limit "$HPTP_PULL_TIMEOUT" docker pull --quiet "$image" >/dev/null || pull_rc=$?
    if [ "$pull_rc" = 124 ]; then
        printf 'run-local: pulling %s took longer than %ss\n' "$image" "$HPTP_PULL_TIMEOUT" >&2
        keychain_hint
        exit 1
    elif [ "$pull_rc" != 0 ]; then
        fail "could not pull $image"
    fi
done

say "starting the stack"
stack up -d --no-build

say "waiting for the ledger and the stack's one-shot init"
i=0
until [ "$(stack ps -a --format '{{.State}} {{.ExitCode}}' init)" = "exited 0" ]; do
    case "$(stack ps -a --format '{{.State}}' init)" in
    exited) fail "init failed; see: docker compose -f $STACK_FILE logs init" ;;
    esac
    i=$((i + 1))
    [ "$i" -lt 300 ] || fail "init did not finish in 300 s; see: docker compose -f $STACK_FILE logs init"
    sleep 1
done
i=0
until [ "$(docker inspect --format '{{.State.Health.Status}}' "$(stack ps -q ledger)")" = healthy ]; do
    i=$((i + 1))
    [ "$i" -lt 300 ] || fail "the ledger is not healthy after 300 s; see: docker compose -f $STACK_FILE logs ledger"
    sleep 1
done

# ---- 4. preflight, from the image, on the stack's own network
say "preflight: the Kafka broker and topic settings"
docker run --rm --network hptp-stack_default --entrypoint hptp-load "$PLATFORM_IMAGE" \
    preflight --brokers kafka-1:9092,kafka-2:9092,kafka-3:9092 || fail "preflight found differences (above)"

# The control API (hptp-load serve) runs on this machine: it drives docker compose itself.
control=""
# Building it needs cargo and the transaction-rules engine beside the clone (see README.md).
if [ "$HPTP_SERVE" != 0 ] && command -v cargo >/dev/null 2>&1 && command -v make >/dev/null 2>&1 \
    && [ -d ../transaction-rules-0.2 ]; then
    say "starting the control API (builds hptp-load with cargo the first time)"
    make up UP_FLAGS=--no-build >/dev/null
    control="http://127.0.0.1:8090"
fi

# ---- 5. where it runs
port() { sed -n "s/^$1=//p" deploy/stack/.env; }
echo
say "the stack is up"
echo "    ledger command API   http://127.0.0.1:$(port LEDGER_PORT)"
echo "    ledger operator API  http://127.0.0.1:$(port OPERATOR_PORT)"
if [ -n "$control" ]; then
    echo "    load control API     $control   (make smoke runs the smoke profile)"
else
    echo "    load control API     not started: it needs Rust and the transaction-rules engine"
    echo "                         (README.md, Building); then run 'make up UP_FLAGS=--no-build' in $HPTP_DIR"
fi
echo
echo "Stop it with:  cd $HPTP_DIR && make down"
