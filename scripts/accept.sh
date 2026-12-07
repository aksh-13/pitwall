#!/usr/bin/env bash
# Runs the nine automated acceptance checks, one after another, and exits
# non-zero unless every one of them passes. Takes about 40 minutes.
#
#   1. unit tests pass
#   2. the system starts: 3 brokers healthy, 1,000 cars online, 2 processors
#   3. a killed and restarted processor loses nothing
#   4. a surviving processor takes over
#   5. cars survive a dead gateway
#   6. the system survives a dead Kafka broker
#   7. a frozen processor that wakes up cannot corrupt anything
#   8. ten minutes of random faults lose nothing
#   9. the measurement script runs and rewrites out/measurements.md
#
# Every check runs even if an earlier one failed, so one run shows the whole
# picture. Two more checks (the docs match the numbers, and an independent
# review) need a reader and are not automated.
#
# Nothing here deletes data. Each step uses a new namespace, so Kafka's volumes
# grow with every run until you run "make clean".

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
set +e # keep going after a failed check; results are collected below

mkdir -p out
STAMP="$(date +%m%d-%H%M%S)"
MARKER="out/.accept-start"
touch "$MARKER"

RESULTS=""
FAILED=0
TOTAL=9

# record <number> <name> <pass|fail> <detail>
record() {
  local mark="PASS"
  if [ "$3" != "pass" ]; then
    mark="FAIL"
    FAILED=$((FAILED + 1))
  fi
  RESULTS="${RESULTS}$(printf '%s  %s  %-28s %s' "$mark" "$1" "$2" "$4")"$'\n'
  say "Check $1 ($2): $mark  $4"
}

# run_passed <log file>: true when the run's verify line reports a clean pass.
run_passed() {
  grep -q '^PASS: .*lost 0, double-counted 0, wrong-set 0' "$1"
}

# ---- 1. unit tests ----------------------------------------------------------
say "Check 1: unit tests"
if make test >out/accept-1-tests.log 2>&1; then
  record 1 "unit tests" pass "see out/accept-1-tests.log"
else
  record 1 "unit tests" fail "see out/accept-1-tests.log"
fi

# ---- 2. the system starts and shows the fleet -------------------------------
# In a subshell, so its namespace does not leak into the demos below.
(
  export PITWALL_NS="accept-${STAMP}"
  fresh_start >out/accept-2-start.log 2>&1 || exit 1
  REPORT="out/accept-2-report.json" SIM_LOG="out/accept-2-sim.log" DURATION=40s start_sim >/dev/null
  sleep 25
  CARS_SEEN="$(api_stat cars)"
  ONLINE="$(api_stat online)"
  PROCS="$(api_stat processors)"
  BROKERS="$(docker compose ps --format '{{.Service}} {{.Health}}' | grep -c '^kafka-[123] healthy')"
  wait "$SIM_PID"
  echo "brokers ${BROKERS}, cars ${CARS_SEEN}, online ${ONLINE}, processors ${PROCS}" >out/accept-2-stats.txt
  [ "$BROKERS" = "3" ] && [ "$CARS_SEEN" = "1000" ] && [ "$ONLINE" = "1000" ] && [ "$PROCS" = "2" ]
)
if [ $? -eq 0 ]; then
  record 2 "starts, shows the fleet" pass "$(cat out/accept-2-stats.txt 2>/dev/null)"
else
  record 2 "starts, shows the fleet" fail "$(cat out/accept-2-stats.txt 2>/dev/null || echo 'did not start; see out/accept-2-start.log')"
fi

# ---- 3 to 7. the kill demos -------------------------------------------------
NUM=3
for demo in processor-crash processor-failover gateway-failover broker-failover zombie; do
  LOG="out/accept-${NUM}-${demo}.log"
  say "Check ${NUM}: demo ${demo}"
  bash "scripts/demo-${demo}.sh" >"$LOG" 2>&1
  CODE=$?
  if [ $CODE -eq 0 ] && run_passed "$LOG"; then
    record "$NUM" "demo ${demo}" pass "$(grep '^PASS:' "$LOG" | tail -1)"
  else
    record "$NUM" "demo ${demo}" fail "$(grep -E '^(PASS|FAIL):|^verify:' "$LOG" | tail -1) (exit ${CODE}, see ${LOG})"
  fi
  NUM=$((NUM + 1))
done

# ---- 8. chaos ---------------------------------------------------------------
say "Check 8: ten minutes of random faults"
MINUTES="${CHAOS_MINUTES:-10}" bash scripts/chaos.sh >out/accept-8-chaos.log 2>&1
CODE=$?
FAULTS="$(grep -o 'healed: .*' out/chaos-actions.log 2>/dev/null | tail -1 | sed 's/healed: //')"
SEED_LINE="$(grep -o 'seed [0-9]*' out/chaos-actions.log 2>/dev/null | head -1)"
if [ $CODE -eq 0 ] && run_passed out/accept-8-chaos.log; then
  record 8 "chaos" pass "${SEED_LINE}, ${FAULTS}; $(grep '^PASS:' out/accept-8-chaos.log | tail -1)"
else
  record 8 "chaos" fail "${SEED_LINE}, ${FAULTS}; $(grep -E '^(PASS|FAIL):|^verify:' out/accept-8-chaos.log | tail -1) (exit ${CODE}, see out/accept-8-chaos.log)"
fi

# ---- 9. measurements --------------------------------------------------------
say "Check 9: measurements (about ten minutes)"
bash scripts/measure.sh >out/accept-9-measure.log 2>&1
CODE=$?
if [ $CODE -eq 0 ] && [ out/measurements.md -nt "$MARKER" ]; then
  record 9 "measurements" pass "out/measurements.md rewritten"
else
  record 9 "measurements" fail "exit ${CODE}, see out/accept-9-measure.log"
fi

# ---- summary ----------------------------------------------------------------
docker compose --profile sim stop >/dev/null 2>&1

{
  echo "Pitwall acceptance run, $(date '+%Y-%m-%d %H:%M')"
  echo
  printf '%s' "$RESULTS"
  echo
  if [ "$FAILED" -eq 0 ]; then
    echo "ALL ${TOTAL} AUTOMATED CHECKS PASS"
    echo "Still to do by hand: check the numbers in the docs against out/measurements.md."
  else
    echo "${FAILED} CHECK(S) FAILED. Fix the cause, then run this again from the start."
  fi
} | tee out/acceptance.txt

[ "$FAILED" -eq 0 ]
