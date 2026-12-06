# Pitwall commands. Run them from this folder: make <name>

.PHONY: up down clean build test demo-processor-crash demo-processor-failover demo-gateway-failover demos

# The three failure demos. Each starts from empty topics (a new namespace),
# runs 1,000 cars for 90 seconds, kills something, and ends with verify.
demo-processor-crash:
	bash scripts/demo-processor-crash.sh

demo-processor-failover:
	bash scripts/demo-processor-failover.sh

demo-gateway-failover:
	bash scripts/demo-gateway-failover.sh

demos: demo-processor-crash demo-processor-failover demo-gateway-failover

# Measure latency and throughput on this machine. Takes about ten minutes and
# writes out/measurements.md.
.PHONY: measure
measure:
	bash scripts/measure.sh

# Run the six automated acceptance checks back to back. Takes
# about 20 minutes, writes out/acceptance.txt, and fails unless all six pass.
.PHONY: accept
accept:
	bash scripts/accept.sh

# Compile the programs that run on your Mac (not in Docker) into bin/.
build:
	cd go && go build -o ../bin/ ./cmd/...

# Run every unit test.
test:
	cd go && go test ./... -race
	@if [ -f processor/Cargo.toml ]; then cd processor && cargo test; fi

# Start everything and wait until it is healthy.
up:
	docker compose up -d --build --wait

# Stop everything. Kafka's data is kept.
down:
	docker compose down

# Stop everything AND delete all Kafka data (every namespace, every past run).
# Nothing else in this project deletes data; run this yourself when you want
# the disk space back.
clean:
	docker compose down -v --remove-orphans
