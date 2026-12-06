#!/usr/bin/env bash
# Shared helpers for the demo scripts. Not meant to be run on its own.
#
# Nothing in these scripts deletes data. A demo gets empty topics by using a
# brand-new namespace (a prefix for the topic names), not by wiping Kafka.

set -euo pipefail

# Work from the project folder, wherever the script was called from.
# The quotes matter: the path may contain spaces.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

API="http://localhost:8090"
REPORT="out/report.json"
SIM_LOG="out/simulator.log"
SIM_PID=""

say() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }

# Start every service against new, empty topics.
fresh_start() {
  # Example: demo-193501. The time of day makes each run's namespace unique.
  export PITWALL_NS="${PITWALL_NS:-demo-$(date +%H%M%S)}"
  say "Starting Pitwall with empty topics (namespace ${PITWALL_NS})"
  mkdir -p out
  make build >/dev/null
  docker compose up -d --build --wait
}

# Start the simulator in the background. Settings can be overridden, e.g.
#   CARS=200 DURATION=30s scripts/demo-processor-crash.sh
start_sim() {
  say "Starting ${CARS:-1000} simulated cars for ${DURATION:-90s}"
  bin/simulator --cars "${CARS:-1000}" --rate "${RATE:-1}" --duration "${DURATION:-90s}" \
    --drain-timeout "${DRAIN:-30s}" --report "$REPORT" >"$SIM_LOG" 2>&1 &
  SIM_PID=$!
}

# Wait for the simulator to finish and show its last line.
wait_sim() {
  say "Waiting for the simulator to finish"
  wait "$SIM_PID"
  tail -1 "$SIM_LOG"
}

# Reads one number out of the API's stats JSON, for example: api_stat lag
api_stat() {
  curl -s "$API/api/stats" | sed -E "s/.*\"$1\":([0-9.]+).*/\1/"
}

# One line of live numbers from the API.
show_stats() {
  curl -s "$API/api/stats" || true
  echo
}

# Compare what the cars sent with what the processors applied.
run_verify() {
  say "Verifying: every acknowledged message applied exactly once?"
  bin/verify --report "$REPORT" --api "$API" --timeout "${VERIFY_TIMEOUT:-120s}"
}

finish() {
  say "Done. The dashboard for this run is at $API  (run 'make up' to return to the default namespace)"
}
