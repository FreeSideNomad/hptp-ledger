#!/usr/bin/env bash
# Frees disk space that Docker accumulates during builds and container tests.
#
# Safe to run while other builds and tests are running: it removes only
#   - stopped Testcontainers containers older than an hour,
#   - volumes no container uses (Docker 23+ removes anonymous volumes only),
#   - dangling images,
#   - build cache older than a day.
# It never stops a container and never removes an image a container uses.
# Rust build folders are not touched; it only warns when free space is low.
#
# Runs at most once per THROTTLE_MIN minutes (default 15). Pass --force to skip
# the throttle. Exits 0 when Docker is not running.

set -u

THROTTLE_MIN="${HPTP_CLEANUP_THROTTLE_MIN:-15}"
LOW_SPACE_GB="${HPTP_CLEANUP_LOW_SPACE_GB:-30}"
STATE_DIR="${XDG_CACHE_HOME:-$HOME/.cache}/hptp"
STAMP="$STATE_DIR/docker-cleanup.stamp"
LOCK="$STATE_DIR/docker-cleanup.lock"
LOG="$STATE_DIR/docker-cleanup.log"

mkdir -p "$STATE_DIR" 2>/dev/null || exit 0

if [ "${1:-}" != "--force" ] && [ -f "$STAMP" ] \
   && [ -n "$(find "$STAMP" -mmin "-$THROTTLE_MIN" 2>/dev/null)" ]; then
  exit 0
fi

# One run at a time across sessions (mkdir is atomic).
if ! mkdir "$LOCK" 2>/dev/null; then
  # A lock older than 30 minutes belongs to a run that died.
  if [ -n "$(find "$LOCK" -maxdepth 0 -mmin +30 2>/dev/null)" ]; then
    rmdir "$LOCK" 2>/dev/null; mkdir "$LOCK" 2>/dev/null || exit 0
  else
    exit 0
  fi
fi
trap 'rmdir "$LOCK" 2>/dev/null' EXIT
touch "$STAMP"

# Run a command with a time limit (macOS has no `timeout`; perl's alarm
# survives exec, so the command is killed by SIGALRM when time runs out).
limit() {
  local secs=$1; shift
  perl -e 'alarm shift; exec @ARGV or die "exec: $!"' "$secs" "$@"
}

{
  echo "== $(date '+%Y-%m-%d %H:%M:%S') docker-cleanup"
  if ! command -v docker >/dev/null || ! limit 10 docker info >/dev/null 2>&1; then
    echo "docker not reachable; nothing done"
  else
    limit 120 docker container prune -f \
      --filter "label=org.testcontainers.managed-by=testcontainers" \
      --filter "until=1h" | tail -1
    limit 120 docker volume prune -f | tail -1
    limit 120 docker image prune -f | tail -1
    limit 300 docker builder prune -f --filter "until=24h" | tail -1
  fi

  free_gb=$(df -g "$HOME" 2>/dev/null | awk 'NR==2 {print $4}')
  if [ -n "${free_gb:-}" ] && [ "$free_gb" -lt "$LOW_SPACE_GB" ]; then
    echo "WARNING: only ${free_gb} GB free. Large Rust build folders:"
    for t in "$HOME"/research/*/target "$HOME"/research/*-wt/*/target; do
      [ -d "$t" ] && du -sh "$t" 2>/dev/null
    done
  else
    echo "free space: ${free_gb:-?} GB"
  fi
} >>"$LOG" 2>&1

# Keep the log short.
tail -n 400 "$LOG" >"$LOG.tmp" 2>/dev/null && mv "$LOG.tmp" "$LOG"
exit 0
