#!/usr/bin/env bash
# Demo 2: two processors share the work, and one is killed for good.
#
# What it proves: Kafka notices the dead processor (after about 10 seconds of
# silence) and hands its three partitions to the survivor. The survivor
# reloads the twins for those partitions from the twins topic and carries on
# from the dead processor's last committed offset.

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

fresh_start

start_sim
sleep 20
show_stats

say "Killing processor-2 with SIGKILL and leaving it dead"
docker compose kill -s SIGKILL processor-2
# 'stop' marks it as deliberately stopped, so Docker does not restart it.
docker compose stop processor-2

say "Waiting 20 seconds for Kafka to hand processor-2's partitions to processor-1"
sleep 20
show_stats
docker compose logs --tail 5 processor-1

wait_sim
run_verify
finish
