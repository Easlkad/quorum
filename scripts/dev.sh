#!/usr/bin/env bash
# Runs a local three-node cluster, each node under its own supervisor, and the
# demo page on http://localhost:8086. Ctrl-C stops everything.
#
#   scripts/dev.sh [data-dir]
set -euo pipefail
cd "$(dirname "$0")/.."
data=${1:-$(mktemp -d)}
bin=$data/bin
mkdir -p "$bin"
exe=""
case "$(go env GOOS)" in windows) exe=.exe ;; esac
go build -o "$bin/quorum$exe" ./cmd/quorum
go build -o "$bin/quorumdemo$exe" ./cmd/quorumdemo

export QUORUM_TOKEN=dev-token
peers="1=http://127.0.0.1:7101,2=http://127.0.0.1:7102,3=http://127.0.0.1:7103"
pids=()
cleanup() {
  kill "${pids[@]}" 2>/dev/null || true
  # A killed supervisor leaves its node running on Windows.
  if [ -n "$exe" ]; then taskkill //F //IM "quorum$exe" >/dev/null 2>&1 || true; fi
}
trap cleanup EXIT INT TERM
for id in 1 2 3; do
  "$bin/quorum$exe" supervise -admin "127.0.0.1:720$id" -- \
    -id "$id" -peers "$peers" -listen "127.0.0.1:710$id" -data "$data/node$id" >"$data/node$id.log" 2>&1 &
  pids+=($!)
done
QUORUM_NODES=$peers \
QUORUM_ADMINS="1=http://127.0.0.1:7201,2=http://127.0.0.1:7202,3=http://127.0.0.1:7203" \
  "$bin/quorumdemo$exe" -addr 127.0.0.1:8086 &
pids+=($!)
echo "demo on http://localhost:8086, node logs in $data"
wait
