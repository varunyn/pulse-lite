#!/bin/sh
# One-command eval run for docker deployments of hermes-pulse-lite.
# Copies evals/ into the live daily plugin dir (repo is not mounted in the
# container), runs the suite inside the container as uid 1000, copies
# last_run.json back to this repo, and removes the temporary copy.
# Usage: evals/run.sh [run-name] [trials]
set -eu

EVALS_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
REPO_DIR=$(dirname "$EVALS_DIR")
DEPLOY_DIR=$(dirname "$REPO_DIR")
LIVE_DIR="$DEPLOY_DIR/.hermes/profiles/daily/plugins/pulse-lite"

if [ ! -d "$LIVE_DIR" ]; then
    echo "error: live plugin dir not found at $LIVE_DIR (run from a docker deployment checkout)" >&2
    exit 1
fi

RUN_NAME=${1:-$(date +%Y%m%d-%H%M%S)}
TRIALS=${2:-3}

GIT_SHA=$(git -C "$REPO_DIR" rev-parse --short HEAD 2>/dev/null || echo unknown)
STAGE_DIR=$(mktemp -d "$LIVE_DIR/.evals.XXXXXX")
# The evaluation process runs as the Hermes user, who may differ from the host user.
chmod 0770 "$STAGE_DIR"
cleanup() { rm -rf "$STAGE_DIR"; }
trap cleanup EXIT

cp -r "$EVALS_DIR/"*.py "$EVALS_DIR/datasets" "$STAGE_DIR/"
cd "$DEPLOY_DIR"
status=0
docker compose exec -T -e PULSE_LITE_GIT_SHA="$GIT_SHA" -u 1000 \
    -w /opt/data/profiles/daily/plugins/pulse-lite hermes \
    python3 "${STAGE_DIR##*/}/run_evals.py" --run-name "$RUN_NAME" --trials "$TRIALS" || status=$?
if [ -f "$STAGE_DIR/last_run.json" ]; then
    cp "$STAGE_DIR/last_run.json" "$EVALS_DIR/last_run.json"
    echo "last_run.json copied to $EVALS_DIR/last_run.json"
fi
exit "$status"
