#!/bin/sh
# Get the latest hptp-ledger and run its stack (deploy/stack) on this machine with Docker:
#
#   curl -fsSL https://raw.githubusercontent.com/FreeSideNomad/hptp-ledger/main/scripts/run-local.sh | bash
#
# It clones the repository into $HPTP_DIR (default ~/hptp-ledger), or fast-forwards a clean
# clone, pulls the published images, starts the stack and its `load` service (the load
# harness's control API) without building anything, waits for them, checks the stack's Kafka
# settings, and prints where it runs. Only Docker (with Compose) and git are needed: the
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
#   HPTP_PULL_TIMEOUT   seconds allowed per image pull (default 600)
#   HPTP_PULL_PLATFORM  0: use the hptp-ledger image already on this machine, don't pull it
#   HPTP_SMOKE          1: run the smoke profile once the stack is up (about 5 minutes)
#
# This script never changes Docker's own configuration.

set -eu

HPTP_DIR=${HPTP_DIR:-$HOME/hptp-ledger}
HPTP_REPO=${HPTP_REPO:-https://github.com/FreeSideNomad/hptp-ledger.git}
HPTP_REF=${HPTP_REF:-main}
HPTP_PULL_TIMEOUT=${HPTP_PULL_TIMEOUT:-600}
HPTP_PULL_PLATFORM=${HPTP_PULL_PLATFORM:-1}
HPTP_SMOKE=${HPTP_SMOKE:-0}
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

# The whole script is one function, called on its last line: under `curl ... | bash`, bash
# reads it to the end before running any of it.
main() {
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
        with_limit "$HPTP_PULL_TIMEOUT" docker pull --quiet "$image" >/dev/null || pull_rc=$?
        if [ "$pull_rc" = 124 ]; then
            printf 'run-local: pulling %s took longer than %ss\n' "$image" "$HPTP_PULL_TIMEOUT" >&2
            keychain_hint
            exit 1
        elif [ "$pull_rc" != 0 ]; then
            fail "could not pull $image"
        fi
    done

    say "starting the stack and its load service"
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
    until [ "$(docker inspect --format '{{.State.Health.Status}}' "$(stack ps -q ledger)" 2>/dev/null)" = healthy ]; do
        i=$((i + 1))
        [ "$i" -lt 300 ] || fail "the ledger is not healthy after 300 s; see: docker compose -f $STACK_FILE logs ledger"
        sleep 1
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
    echo "    ledger command API   http://127.0.0.1:$(port LEDGER_PORT)"
    echo "    ledger operator API  http://127.0.0.1:$(port OPERATOR_PORT)"
    echo "    load control API     http://127.0.0.1:$(port LOAD_PORT)   (GET /stack, POST /runs)"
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
