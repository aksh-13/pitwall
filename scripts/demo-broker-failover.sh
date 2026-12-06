#!/usr/bin/env bash
# Demo 4: one of the three Kafka brokers is killed mid-run.
#
# What it shows: every partition has a copy on each broker, and a write is
# confirmed once every in-sync copy has it. When a broker dies, the partitions it
# was leading elect a new leader from the two that remain, and everything
# carries on. Some processors or gateways may hit an error during the
# switch; they restart or reconnect, and the final check still has to pass.

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

fresh_start

start_sim
sleep 20
show_stats

say "Killing broker kafka-2 with SIGKILL and leaving it dead"
docker compose kill -s SIGKILL kafka-2
docker compose stop kafka-2

say "Two of three brokers remain. Writes need at least two copies in sync, and two is what is left"
sleep 20
show_stats

wait_sim
run_verify

say "Bringing kafka-2 back so the cluster is whole again"
docker compose start kafka-2
finish
