#!/usr/bin/env bash
# Chaos test: break random things for a while, then check nothing was lost.
#
# While 1,000 cars send telemetry, this script waits 5 to 15 seconds, injects
# a fault, lets it play out, heals it, and goes again. One fault at a time.
# There are six kinds of fault:
#
#   1. kill a processor (SIGKILL) and restart it
#   2. freeze a processor past Kafka's 10 second timeout, then wake it (a zombie)
#   3. cut a processor off the network for a while, then reconnect it
#   4. kill a gateway and restart it
#   5. kill a Kafka broker, restart it, and wait until it has caught up
#   6. kill a processor and a gateway at the same moment
#
# The kinds are dealt like a shuffled deck of cards: all six come up once, in
# random order, before any repeats. So a run of six or more faults is
# guaranteed to include every kind. Which processor, gateway or broker is hit,
# and for how long, is random.
#
# After each fault the script checks it really happened (the container is
# really stopped, frozen or off the network) and says so if it did not.
#
# The run passes only if verify passes AND every kind of fault took effect at
# least once.
#
#   MINUTES=10 bash scripts/chaos.sh      # default
#   MINUTES=60 bash scripts/chaos.sh      # a one-hour soak
#   SEED=1234 bash scripts/chaos.sh       # replay the same sequence of faults
#
# The seed is printed at the start. Replaying a seed gives the same sequence
# on the same version of bash; other versions generate different numbers.

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

MINUTES="${MINUTES:-10}"
SEED="${SEED:-$(date +%s)}"
RANDOM=$SEED
ACTIONS="out/chaos-actions.log"
# A report file of its own, so an older run's report can never be checked by mistake.
REPORT="out/chaos-report-${SEED}.json"

FAULTS=0
NO_EFFECT=0
EFFECT_1=0 EFFECT_2=0 EFFECT_3=0 EFFECT_4=0 EFFECT_5=0 EFFECT_6=0

# pick <low> <high>: sets PICK to a random whole number from low to high
# inclusive. It sets a variable instead of printing, because $(...) would run
# it in a copy of the shell and the random sequence would never move on.
pick() { PICK=$(($1 + RANDOM % ($2 - $1 + 1))); }

note() {
  printf '%s  %s\n' "$(date +%H:%M:%S)" "$*" | tee -a "$ACTIONS"
}

# run <command...>: runs a docker command and writes it down if it fails.
run() {
  if ! "$@" >/dev/null 2>&1; then
    note "    command failed: $*"
  fi
}

state_of() { docker compose ps -a --format '{{.State}}' "$1" 2>/dev/null | head -1; }

# confirm <kind> <service> <expected state>: checks the fault really happened.
confirm() {
  local actual
  actual="$(state_of "$2")"
  if [ "$actual" = "$3" ]; then
    eval "EFFECT_$1=1"
  else
    NO_EFFECT=$((NO_EFFECT + 1))
    note "    NO EFFECT: $2 is '${actual}', expected '$3'"
  fi
}

# Wait until a restarted broker answers and has caught up on every partition.
# Until then a second broker must not be taken down.
wait_broker_in_sync() {
  local i behind
  for i in $(seq 1 60); do
    if [ "$(docker compose ps --format '{{.Health}}' "kafka-$1" 2>/dev/null)" = "healthy" ]; then
      if behind="$(docker compose exec -T "kafka-$1" /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server localhost:19092 --describe --under-replicated-partitions 2>/dev/null)" && [ -z "$behind" ]; then
        return 0
      fi
    fi
    sleep 2
  done
  note "    WARNING: kafka-$1 had not caught up after two minutes"
}

kill_processor() {
  local n secs
  pick 1 2
  n=$PICK
  pick 5 15
  secs=$PICK
  note "kill processor-$n, restart after ${secs}s"
  run docker compose kill -s SIGKILL "processor-$n"
  confirm 1 "processor-$n" exited
  sleep "$secs"
  run docker compose start "processor-$n"
}

freeze_processor() {
  local n secs
  pick 1 2
  n=$PICK
  pick 15 25
  secs=$PICK
  note "freeze processor-$n for ${secs}s (zombie)"
  run docker compose pause "processor-$n"
  confirm 2 "processor-$n" paused
  sleep "$secs"
  run docker compose unpause "processor-$n"
}

cut_processor_network() {
  local n secs container network
  pick 1 2
  n=$PICK
  pick 15 25
  secs=$PICK
  note "cut processor-$n off the network for ${secs}s"
  # Look the container and its network up, so this works whatever the
  # compose project is called.
  container="$(docker compose ps -q "processor-$n" 2>/dev/null | head -1)"
  network="$(docker inspect -f '{{range $name, $_ := .NetworkSettings.Networks}}{{$name}} {{end}}' "$container" 2>/dev/null | awk '{print $1}')"
  if [ -z "$container" ] || [ -z "$network" ]; then
    NO_EFFECT=$((NO_EFFECT + 1))
    note "    NO EFFECT: processor-$n is not running on a network right now"
    return
  fi
  run docker network disconnect "$network" "$container"
  if [ "$(docker inspect -f '{{len .NetworkSettings.Networks}}' "$container" 2>/dev/null)" = "0" ]; then
    EFFECT_3=1
  else
    NO_EFFECT=$((NO_EFFECT + 1))
    note "    NO EFFECT: processor-$n is still on the network"
  fi
  sleep "$secs"
  run docker network connect --alias "processor-$n" "$network" "$container"
}

kill_gateway() {
  local n secs
  pick 1 2
  n=$PICK
  pick 5 15
  secs=$PICK
  note "kill gateway-$n, restart after ${secs}s"
  run docker compose kill -s SIGKILL "gateway-$n"
  confirm 4 "gateway-$n" exited
  sleep "$secs"
  run docker compose start "gateway-$n"
}

kill_broker() {
  local n secs
  pick 1 3
  n=$PICK
  pick 10 20
  secs=$PICK
  note "kill broker kafka-$n, restart after ${secs}s"
  run docker compose kill -s SIGKILL "kafka-$n"
  confirm 5 "kafka-$n" exited
  sleep "$secs"
  run docker compose start "kafka-$n"
  wait_broker_in_sync "$n"
}

kill_processor_and_gateway() {
  local p g secs
  pick 1 2
  p=$PICK
  pick 1 2
  g=$PICK
  pick 5 15
  secs=$PICK
  note "kill processor-$p and gateway-$g together, restart after ${secs}s"
  run docker compose kill -s SIGKILL "processor-$p" "gateway-$g"
  if [ "$(state_of "processor-$p")" = "exited" ] && [ "$(state_of "gateway-$g")" = "exited" ]; then
    EFFECT_6=1
  else
    NO_EFFECT=$((NO_EFFECT + 1))
    note "    NO EFFECT: processor-$p and gateway-$g were not both stopped"
  fi
  sleep "$secs"
  run docker compose start "processor-$p" "gateway-$g"
}

# The deck of fault kinds. shuffle puts the six in a random order.
DECK=(1 2 3 4 5 6)
DECK_POS=6
shuffle() {
  local i j tmp
  for ((i = 5; i > 0; i--)); do
    pick 0 "$i"
    j=$PICK
    tmp=${DECK[$i]}
    DECK[$i]=${DECK[$j]}
    DECK[$j]=$tmp
  done
}

fresh_start
set +e # a fault command that fails must not end the run
: >"$ACTIONS"
note "chaos run: ${MINUTES} minutes, seed ${SEED}, namespace ${PITWALL_NS}"

DURATION="${MINUTES}m" DRAIN=180s start_sim

# Stop injecting faults a minute before the cars stop, so the system is whole
# when the simulator drains.
STOP_AT=$(($(date +%s) + MINUTES * 60 - 60))
while [ "$(date +%s)" -lt "$STOP_AT" ]; do
  pick 5 15
  sleep "$PICK"
  [ "$(date +%s)" -lt "$STOP_AT" ] || break
  if [ "$DECK_POS" -ge 6 ]; then
    shuffle
    DECK_POS=0
  fi
  KIND=${DECK[$DECK_POS]}
  DECK_POS=$((DECK_POS + 1))
  case "$KIND" in
    1) kill_processor ;;
    2) freeze_processor ;;
    3) cut_processor_network ;;
    4) kill_gateway ;;
    5) kill_broker ;;
    6) kill_processor_and_gateway ;;
  esac
  FAULTS=$((FAULTS + 1))
done

say "Injected ${FAULTS} faults. Making sure everything is running again"
docker compose up -d --wait >/dev/null 2>&1
KINDS=$((EFFECT_1 + EFFECT_2 + EFFECT_3 + EFFECT_4 + EFFECT_5 + EFFECT_6))
note "healed: ${FAULTS} faults injected, ${NO_EFFECT} had no effect, ${KINDS} of 6 fault kinds took effect"

say "Waiting for the simulator to finish"
wait "$SIM_PID"
tail -1 "$SIM_LOG"

VERIFY_TIMEOUT=300s run_verify
VERIFIED=$?
note "verify exit ${VERIFIED} (seed ${SEED})"
say "Faults injected: ${FAULTS}. The list is in ${ACTIONS}"

if [ "$VERIFIED" -ne 0 ]; then
  say "CHAOS FAILED: verify did not pass. Replay with SEED=${SEED}"
  exit 1
fi
if [ "$KINDS" -lt 6 ]; then
  say "CHAOS INCOMPLETE: only ${KINDS} of 6 fault kinds took effect, so this run is not full evidence. Run for longer"
  exit 2
fi
finish
