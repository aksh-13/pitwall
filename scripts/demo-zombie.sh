#!/usr/bin/env bash
# Demo 5: a processor is frozen, loses its partitions, and then wakes up.
#
# This is the "zombie" problem. The frozen processor does not know it was
# replaced. It still has events in memory and will try to commit them. If it
# could, it would overwrite the new owner's newer state.
#
# What it shows: it cannot. Each partition has one transactional identity.
# When the other processor took over, it claimed those identities, and Kafka
# now refuses any transaction from the old holder. The zombie's commit fails,
# it exits, Docker restarts it, and it rejoins cleanly.

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

fresh_start

start_sim
sleep 20
show_stats

say "Freezing processor-2 (docker pause). It stops mid-thought and sends no heartbeats"
docker compose pause processor-2

say "After about 10 seconds Kafka gives its partitions to processor-1. Waiting 25 seconds"
sleep 25
show_stats

say "Waking processor-2. It still believes it owns its old partitions"
docker compose unpause processor-2
sleep 10

echo "What processor-2 logged when it tried to carry on:"
docker compose logs processor-2 2>&1 | grep -i -E "fatal|fenced" | tail -3 || true
echo "(No line above means it noticed it had been replaced before it tried to commit.)"

wait_sim
run_verify
finish
