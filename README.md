# Pitwall

A fleet telemetry pipeline built with Go, Rust and Kafka. A thousand simulated cars stream status messages to two Go gateways, the gateways write them to a three-broker Kafka cluster, and two Rust processors turn the stream into live state for every car plus alerts, committed with exactly-once Kafka transactions. A Go API serves a dashboard.

The point of the project is what happens when something dies. Scripts kill processors, gateways and brokers mid-run, freeze a processor until it becomes a zombie, and inject random faults for as long as you ask. A checker then compares, car by car, exactly which messages the car was told are safe with exactly which ones the processors applied.

```
simulator (Go) --WebSocket--> gateway (Go, x2) --> Kafka topic <ns>_V (keyed by VIN)
                                                   (3 brokers, 3 copies of everything)
                                                        |
                                               processor (Rust, x2)
                                                |               |
                                    Kafka <ns>_twins     Kafka <ns>_alerts
                                   (latest state per car)       |
                                                |               |
                                              api (Go) + dashboard
```

![The Pitwall dashboard during a run: 1,000 cars as a grid of squares coloured by battery level, with alerts listed below](docs/dashboard.jpg)

New to Kafka or to this project? Read [docs/EXPLAINED.md](docs/EXPLAINED.md) first. It defines every term and walks through each failure step by step.

## What each part does

| Part | Language | Job |
|---|---|---|
| `go/cmd/simulator` | Go | Pretends to be the cars. Each car keeps a message until a gateway acknowledges it, and resends after a reconnect. |
| `go/cmd/gateway` | Go | Accepts WebSocket connections. Writes each message to Kafka and acknowledges only after every in-sync replica has it. Holds no state. |
| `processor` | Rust | Reads telemetry, keeps a digital twin per car, raises overheat and low-battery alerts. Commits twins, alerts and its read position in one Kafka transaction per partition. |
| `go/cmd/api` | Go | Reads committed twins and alerts from Kafka, serves JSON and the dashboard. |
| `go/cmd/verify` | Go | After a run, checks every car's count and message fingerprint against what the processors applied. |

## Run it

You need Docker, Go 1.27 or newer, and `make`. Docker builds the processor itself, so Rust is only needed for `make test`. That also needs `cmake` and a C++ compiler on your machine, because the Rust Kafka client compiles a C library.

```bash
make up          # start 3 Kafka brokers, 2 gateways, 2 processors and the API
make build       # compile the simulator and verify into bin/
bin/simulator --cars 1000 --duration 120s
```

Open http://localhost:8090 while the simulator runs. Each square is a car, coloured by battery level. Red squares with a `!` have an active alert. Click a square for that car's details.

The first `make up` takes a few minutes because it compiles the Kafka client for the processor.

```bash
make test        # all unit tests, Go and Rust
make accept      # tests, a startup check, five failure demos, ten minutes of chaos and the measurements; about 40 minutes
make down        # stop everything, keep Kafka's data
make clean       # stop everything and delete all Kafka data
```

## The failure demos

Each demo runs 1,000 cars, breaks something about 20 seconds in, and finishes with `verify`.

| Command | What it breaks | What it shows |
|---|---|---|
| `make demo-processor-crash` | Kills the only processor, restarts it 15 seconds later | The processor rebuilds its state from Kafka and catches up |
| `make demo-processor-failover` | Kills one of two processors for good | Kafka hands its partitions to the survivor, which takes over its cars |
| `make demo-gateway-failover` | Kills one of two gateways for good | Cars reconnect to the other gateway and resend; the processor drops any duplicates that causes |
| `make demo-broker-failover` | Kills one of three Kafka brokers | The other two already hold every message; new leaders are elected and the run carries on |
| `make demo-zombie` | Freezes a processor for 25 seconds, then wakes it | Its partitions moved to the other processor meanwhile. Kafka refuses the woken processor's commit, it exits and rejoins cleanly |

The gateway demo runs at 10 messages per car per second instead of 1, because a duplicate only appears when a message is in Kafka but unacknowledged at the instant of the kill. The script prints the count, and zero is possible.

A passing run ends like this:

```
PASS: cars 1000, acked 88998, applied 88998, lost 0, double-counted 0, wrong-set 0
```

`acked` is what the cars were told is safe. `applied` is what the processors counted. `wrong-set` counts cars whose totals match but whose message fingerprints do not. The check is per car, so a loss on one car cannot be hidden by a double count on another.

Demos never delete anything. Each one uses a new namespace, a prefix on the topic names, so it starts with empty topics. Old runs stay in Kafka until `make clean`.

You can run `bin/verify` by hand after any simulator run, but it only makes sense on a namespace that has seen exactly one run. Applied counts add up across runs, so a second run in the same namespace reports "double-counted". To start clean yourself, pick a new namespace: `PITWALL_NS=myrun make up`.

## Chaos testing

```bash
make chaos                  # ten minutes of random faults
MINUTES=60 make chaos       # a one-hour soak
SEED=1234 make chaos        # replay the same sequence of faults
```

While the cars send telemetry, the script waits a few seconds, injects a fault, lets it play out, heals it, and goes again. There are six kinds: kill a processor, freeze a processor past Kafka's timeout, cut a processor off the network, kill a gateway, kill a broker, and kill a processor and a gateway together. The kinds are dealt like a shuffled deck, so every kind runs before any repeats, and the script checks that each fault really took effect. A run passes only if `verify` passes and all six kinds took effect. The list of faults goes to `out/chaos-actions.log` along with the seed, so a failing run can be replayed.

One 60-minute run, seed 1796587385, injected 113 faults, 18 or 19 of each kind, and every one took effect. The cars had 3,598,997 messages acknowledged and the processors applied 3,598,997. Verify found 0 lost, 0 double-counted, 0 cars with the wrong set of messages and 0 duplicate alerts.

## How it stays correct

Five rules do the work.

1. **A car keeps a message until it is acknowledged.** A gateway acknowledges only after Kafka confirms the write. If the gateway dies in between, the car resends. If Kafka refuses a message, the gateway stops storing that connection's later messages and hangs up, so the car resends them all in order.
2. **All of a car's messages share one Kafka key, its VIN.** They stay in one partition, in order, read by one processor.
3. **The processor drops any message whose timestamp is not newer than the last one it applied for that car.** A car resending a message it already delivered becomes harmless.
4. **The processor commits twins, alerts and its read position in one transaction.** Kafka applies all three or none, so after a crash they always describe the same moment. Nothing is skipped. Work since the last commit is redone, but its first attempt was cancelled and is invisible to anyone reading committed data.
5. **Each partition has one transactional identity, and the current owner holds it.** Taking over a partition raises that identity's producer epoch, and Kafka refuses commits carrying the old one. Each transaction also carries the processor's consumer group generation, which a rebalance raises, so a processor that lost a partition while frozen is refused even before the new owner has claimed the identity.

[docs/EXPLAINED.md](docs/EXPLAINED.md) explains why each rule is needed and what breaks without it.

## How verify checks

For every car, verify compares two pairs of numbers.

- **Counts.** Messages the car had acknowledged against events the processor applied.
- **Fingerprints.** The simulator keeps a running sum of a scrambled version of each acknowledged message's ID. The processor keeps the same kind of sum over the events it applied, stored in the car's twin. Equal sums mean the same set of messages, each applied once.

A count alone cannot tell "all correct" from "one message lost and another applied twice". The fingerprint can, because a missing ID and a repeated ID change the sum by different amounts.

Verify also fails if the API saw any alert ID more than once. The API reads only committed alerts, so a repeat would mean an alert was committed twice.

## Measured on one laptop

`make measure` produced these on an Apple M4 laptop with 10 cores, with Docker given 9 CPUs and 5.8 GB. Everything ran on that one machine: three brokers, two gateways, two processors, the API and the simulator. The full output is in `out/measurements.md` after you run it yourself.

| What | Result |
|---|---|
| Latency at 1,000 events per second, median | at most 10 ms |
| Latency at 1,000 events per second, 99th percentile | at most 500 ms |
| Highest rate tried that the pipeline kept up with | over 50,000 events per second |

Latency is create-to-apply, from the moment a car creates an event to the moment a processor applies it to that car's twin. The dashboard sees the change up to one second later, because the processor commits once a second. The figures are bucket edges from a histogram, so read them as "at most". They describe steady running. After a processor dies, events for its partitions wait about 10 seconds for Kafka to notice, plus a second or two while the survivor claims the partitions and reloads the twins.

The throughput figure is a floor, not a ceiling. The script asked the simulator for 80,000 events per second. In three runs the simulator managed between 52,555 and 59,720. The pipeline kept up each time and verify passed for every car, across 1.6 to 1.8 million events per run. I did not find the rate where the pipeline falls behind.

## Record format

Telemetry on Kafka uses the `Payload` message from the public schema in Tesla's open-source [Fleet Telemetry](https://github.com/teslamotors/fleet-telemetry) server. A copy is in `proto/` under its Apache 2.0 license. That server writes vehicle data to a topic named `<namespace>_V` with the VIN as the key, and Pitwall's gateway writes the same shape.

Setting `PITWALL_TELEMETRY_TOPIC=tesla_V` points the processor at that server's default topic name. Only the input moves. Twins and alerts still go to Pitwall's own topics, which must have at least as many partitions as the telemetry topic.

This has not been tested against the real server, which needs real vehicles and certificates. Pitwall is an independent project and is not affiliated with Tesla.

Twins and alerts are JSON so you can read them straight off the topic. Read with `--isolation-level read_committed`. Kafka's console consumer shows uncommitted records by default, which includes the cancelled first attempts left behind by a crash.

## Known limits

- Everything runs on one machine. Three brokers survive a killed broker process, not a dead laptop.
- Only one broker can be down at a time. Writes need two replicas in sync, so with two brokers dead the system waits.
- Each processor commits up to six transactions back to back once a second and reads nothing meanwhile. That pause is the likely cause of the gap between median and 99th percentile latency.
- The duplicate check assumes each car sends in order. The simulator does. Real fleets do not always.
- Any failed transaction restarts the processor. That is simple and safe, and costs a few seconds each time.
- The telemetry and alert topics keep one hour of data. A processor that stays down longer than that misses what Kafka has already deleted.
- Exactly-once covers what the processor reads from and writes to Kafka. It does not cover what a reader does with an alert afterwards.
- No TLS and no authentication.

## Layout

```
go/                 simulator, gateway, api, verify
processor/          the Rust processor
proto/              telemetry schema and its license
scripts/            the failure demos, the chaos test, the measurement and acceptance scripts
docs/EXPLAINED.md   plain-language walkthrough
docker-compose.yml  three Kafka brokers and the services
```
