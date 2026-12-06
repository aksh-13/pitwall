#!/usr/bin/env bash
# Demo 1: the only processor is killed mid-run and restarted.
#
# What it proves: the processor keeps nothing that Kafka does not also have.
# When it comes back it reloads every car's twin from the twins topic, resumes
# from its last committed offset, and catches up. No event is lost and none is
# counted twice.

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

fresh_start

say "Stopping processor-2 so that exactly one processor is running"
docker compose stop processor-2

start_sim
sleep 20
show_stats

say "Killing processor-1 with SIGKILL (no chance to clean up)"
docker compose kill -s SIGKILL processor-1

say "Processor is down for 15 seconds. Cars keep sending; Kafka keeps their messages; lag grows"
sleep 15
show_stats

say "Starting processor-1 again"
docker compose start processor-1

wait_sim
run_verify
finish
