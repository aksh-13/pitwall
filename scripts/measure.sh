#!/usr/bin/env bash
# Measures two things on this machine and writes them to out/measurements.md:
#
#   1. Latency at the default load (1,000 cars, 1 message per second each):
#      the time from a car creating an event to a processor applying it.
#   2. Throughput: the highest event rate the pipeline still keeps up with.
#
# For these runs the simulator runs inside Docker, next to the other services.
# That way the car's clock and the processor's clock are the same clock, and
# the traffic does not pass through Docker's slower Mac-to-container port
# forwarding.

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

OUT="out/measurements.md"
RATES="${RATES:-1 5 10 20 40 80}"   # messages per car per second to try
CARS="${CARS:-1000}"
STEP_SECONDS="${STEP_SECONDS:-30}"
# After a start the processors spend a few seconds claiming their partitions.
# Wait for that to finish, so the numbers describe steady running, not startup.
SETTLE_SECONDS="${SETTLE_SECONDS:-20}"
export CARS

# run_sim_in_docker <rate> <seconds>: runs the simulator container to the end.
run_sim_in_docker() {
  export RATE="$1" DURATION="${2}s"
  docker compose --profile sim up -d --build simulator >/dev/null 2>&1
}

wait_for_sim() {
  docker compose --profile sim wait simulator >/dev/null
}

# percentile <fraction>: reads both processors' delay histograms, adds them
# together, and prints the upper edge of the bucket holding that percentile.
percentile() {
  curl -s localhost:9101/metrics localhost:9102/metrics |
    awk -v want="$1" '
      /^pitwall_processor_delay_ms_bucket/ {
        le = $1; sub(/.*le="/, "", le); sub(/".*/, "", le)
        if (!(le in seen)) { order[++n] = le; seen[le] = 1 }
        count[le] += $2
      }
      END {
        total = count["+Inf"]
        if (total == 0) { print "no data"; exit }
        for (i = 1; i <= n; i++) {
          if (count[order[i]] >= want * total) {
            print (order[i] == "+Inf" ? "over 10000 ms" : "at most " order[i] " ms"); exit
          }
        }
      }'
}

mkdir -p out

# ---- 1. Latency at the default load ---------------------------------------
export PITWALL_NS="measure-latency-$(date +%H%M%S)"
fresh_start
sleep "$SETTLE_SECONDS"
say "Latency: ${CARS} cars at 1 message per second for 60 seconds"
run_sim_in_docker 1 60
wait_for_sim
sleep 3
P50="$(percentile 0.50)"
P99="$(percentile 0.99)"
echo "p50 ${P50}, p99 ${P99}"

# ---- 2. Throughput --------------------------------------------------------
BEST="none"
FIRST_FAIL="none"
ROWS=""
for rate in $RATES; do
  export PITWALL_NS="measure-rate${rate}-$(date +%H%M%S)"
  fresh_start
  sleep "$SETTLE_SECONDS"
  say "Throughput: ${CARS} cars at ${rate} messages per second each for ${STEP_SECONDS} seconds"
  run_sim_in_docker "$rate" "$STEP_SECONDS"

  # Near the end of the run, look at how far behind the processors are.
  sleep $((STEP_SECONDS - 5))
  LAG="$(api_stat lag)"
  EPS="$(api_stat events_per_sec | cut -d. -f1)"
  wait_for_sim
  ACKED="$(sed -n 's/.*"total_acked": *\([0-9]*\).*/\1/p' "$REPORT" | head -1)"
  SENT_PER_SEC=$((ACKED / STEP_SECONDS))

  # "Keeps up" means two things: while under load the processors were never
  # more than about three seconds behind, and afterwards every event checked out.
  VERDICT="fell behind"
  if [ "$LAG" -le $((SENT_PER_SEC * 3)) ] && bin/verify --report "$REPORT" --api "$API" --timeout 20s >out/measure-verify.log 2>&1; then
    VERDICT="kept up"
    BEST="$SENT_PER_SEC"
  elif [ "$FIRST_FAIL" = "none" ]; then
    FIRST_FAIL="$SENT_PER_SEC"
  fi
  ASKED=$((rate * CARS))
  echo "rate ${rate}: asked ${ASKED}/s, sent ${SENT_PER_SEC}/s, applied ${EPS}/s, lag near the end ${LAG}: ${VERDICT}"
  ROWS="${ROWS}| ${ASKED} | ${SENT_PER_SEC} | ${EPS} | ${LAG} | ${VERDICT} |"$'\n'
done

# ---- Write the results -----------------------------------------------------
CHIP="$(sysctl -n machdep.cpu.brand_string 2>/dev/null || echo unknown)"
CORES="$(sysctl -n hw.ncpu 2>/dev/null || echo '?')"
MEM_GB=$(( $(sysctl -n hw.memsize 2>/dev/null || echo 0) / 1073741824 ))
DOCKER_CPUS="$(docker info --format '{{.NCPU}}' 2>/dev/null || echo '?')"
DOCKER_MEM_GB="$(docker info --format '{{.MemTotal}}' 2>/dev/null | awk '{printf "%.1f", $1 / 1073741824}')"
DOCKER="${DOCKER_CPUS} CPUs, ${DOCKER_MEM_GB} GB memory"

{
  echo "# Pitwall measurements"
  echo
  echo "Taken on $(date '+%Y-%m-%d %H:%M') by scripts/measure.sh."
  echo
  echo "- Machine: ${CHIP}, ${CORES} cores, ${MEM_GB} GB memory"
  echo "- Docker was given: ${DOCKER}"
  echo "- Everything ran on this one machine: 3 Kafka brokers, 2 gateways, 2 processors, 1 API, and the simulator."
  echo
  echo "## Latency at the default load"
  echo
  echo "${CARS} cars, 1 message per second each, for 60 seconds."
  echo "Measured from the moment a car creates an event to the moment a processor applies it."
  echo "The histogram has fixed buckets, so each figure is the upper edge of a bucket."
  echo
  echo "| Percentile | Latency |"
  echo "|---|---|"
  echo "| p50 (half of all events) | ${P50} |"
  echo "| p99 (99 in 100 events) | ${P99} |"
  echo
  echo "## Throughput"
  echo
  echo "${CARS} cars for ${STEP_SECONDS} seconds at each rate. \"Kept up\" means the processors were at most about"
  echo "three seconds behind near the end of the run, and verify then passed for every car (count and message fingerprint)."
  echo
  echo "| Events per second asked for | Events per second the simulator sent | Applied per second, sampled once near the end | Lag near the end | Result |"
  echo "|---|---|---|---|---|"
  printf '%s' "$ROWS"
  echo
  if [ "$FIRST_FAIL" = "none" ]; then
    echo "- The pipeline kept up with at least ${BEST} events per second."
    echo "- No rate tried fell behind, so this run did not find the pipeline's ceiling. Where \"sent\" is below"
    echo "  \"asked for\", the simulator was the limit, not the pipeline."
  else
    echo "- Highest rate that kept up: ${BEST} events per second."
    echo "- First rate that fell behind: ${FIRST_FAIL} events per second."
  fi
  echo "- This is create-to-apply latency. The twin and any alert reach Kafka, and so the dashboard, up to one"
  echo "  flush interval (1 second) later."
} >"$OUT"

say "Wrote $OUT"
cat "$OUT"
