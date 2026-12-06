#!/usr/bin/env bash
# Demo 3: one of the two gateways is killed for good.
#
# What it proves: a car keeps every message until a gateway acknowledges it.
# The cars that were connected to the dead gateway reconnect to the other one
# and resend whatever was never acknowledged. A message that had reached Kafka
# just before the gateway died, but was not yet acknowledged, is now in Kafka
# twice, and the processor drops the second copy by timestamp. Nothing lost,
# nothing counted twice.
#
# This demo sends 10 messages per car per second, not 1. A duplicate needs a
# message to be in Kafka but unacknowledged at the instant of the kill, and
# that window is a few milliseconds. At 1 message per second the count of
# duplicates was zero in every run I tried; at 10 one run dropped 27 and
# another dropped none. Zero is still a pass: it means no message happened to
# be in that window.

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

: "${RATE:=10}" "${DURATION:=60s}"

fresh_start

start_sim
sleep 20
show_stats

say "Killing gateway-1 with SIGKILL and leaving it dead"
docker compose kill -s SIGKILL gateway-1
docker compose stop gateway-1

say "About half the cars were on gateway-1. They now reconnect to gateway-2 and resend"
sleep 10
show_stats
echo "Duplicates the processors dropped so far, one line per processor (zero is possible):"
curl -s localhost:9101/metrics localhost:9102/metrics | grep '^pitwall_processor_duplicates_total' || true

wait_sim
run_verify
finish
