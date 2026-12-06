# Pitwall

A small fleet telemetry pipeline built with Go, Rust and Kafka. A thousand simulated cars stream status messages to two Go gateways, the gateways write them to Kafka, and two Rust processors turn the stream into live state for every car plus alerts. A Go API serves a dashboard.

The point of the project is what happens when something dies. Three scripts kill a processor or a gateway mid-run with SIGKILL, and a checker then compares, car by car, how many messages the car was told are safe with how many the processors applied.

```
simulator (Go) --WebSocket--> gateway (Go, x2) --> Kafka topic <ns>_V (keyed by VIN)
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
| `go/cmd/gateway` | Go | Accepts WebSocket connections. Writes each message to Kafka and acknowledges only after Kafka confirms. Holds no state. |
| `processor` | Rust | Reads telemetry, keeps a digital twin per car, raises overheat and low-battery alerts, writes twins and alerts back to Kafka. |
| `go/cmd/api` | Go | Reads twins and alerts from Kafka, serves JSON and the dashboard. |
| `go/cmd/verify` | Go | After a run, checks that every car's acknowledged count equals its applied count. |

## Run it

You need Docker, Go 1.27 or newer, and `make`. Docker builds the processor itself, so Rust is only needed for `make test`. That also needs `cmake` and a C++ compiler on your machine, because the Rust Kafka client compiles a C library.

```bash
make up          # start Kafka, 2 gateways, 2 processors and the API
make build       # compile the simulator and verify into bin/
bin/simulator --cars 1000 --duration 120s
```

Open http://localhost:8090 while the simulator runs. Each square is a car, coloured by battery level. Red squares with a `!` have an active alert. Click a square for that car's details.

The first `make up` takes a few minutes because it compiles the Kafka client for the processor.

```bash
make test        # all unit tests, Go and Rust
make accept      # tests, a startup check, all three kill demos and the measurements; about 20 minutes
make down        # stop everything, keep Kafka's data
make clean       # stop everything and delete all Kafka data
```

## The three failure demos

Each demo runs 1,000 cars, kills something about 20 seconds in, and finishes with `verify`.

| Command | What it kills | What it shows |
|---|---|---|
| `make demo-processor-crash` | The only processor, then restarts it 15 seconds later | The processor rebuilds its state from Kafka and catches up |
| `make demo-processor-failover` | One of two processors, permanently | Kafka hands its partitions to the survivor, which takes over its cars |
| `make demo-gateway-failover` | One of two gateways, permanently | Cars reconnect to the other gateway and resend; the processor drops any duplicates that causes |

The two processor demos run for 90 seconds at 1 message per car per second. The gateway demo runs for 60 seconds at 10 per second, because a duplicate only appears when a message is in Kafka but unacknowledged at the instant of the kill. At the slower rate that count is usually zero. The script prints the count either way.

A passing run ends like this:

```
PASS: cars 1000, acked 88998, applied 88998, lost 0, double-counted 0
```

`acked` is what the cars were told is safe. `applied` is what the processors counted. The check is per car, so a loss on one car cannot be hidden by a double count on another. It compares counts, not message IDs, so a loss and a double count on the same car would cancel out.

Demos never delete anything. Each one uses a new namespace, a prefix on the topic names, so it starts with empty topics. Old runs stay in Kafka until `make clean`.

You can run `bin/verify` by hand after any simulator run, but it only makes sense on a namespace that has seen exactly one run. Applied counts add up across runs, so a second run in the same namespace reports "double-counted". To start clean yourself, pick a new namespace: `PITWALL_NS=myrun make up`.

## Measured on one laptop

`make measure` produced these on an Apple M4 laptop with 10 cores, with Docker given 9 CPUs and 5.8 GB. Everything ran on that one machine, including the simulator. The full output is in `out/measurements.md` after you run it yourself.

| What | Result |
|---|---|
| Latency at 1,000 events per second, median | at most 10 ms |
| Latency at 1,000 events per second, 99th percentile | at most 250 ms |
| Highest rate tried that the pipeline kept up with | over 60,000 events per second |

Latency is create-to-apply, from the moment a car creates an event to the moment a processor applies it to that car's twin. The dashboard sees the change up to one second later, because the processor writes its results once a second. The figures are bucket edges from a histogram, so read them as "at most".

The throughput figure is a floor, not a ceiling. The script asked the simulator for 80,000 events per second. In four runs the simulator managed between 63,336 and 67,731. The pipeline kept up each time, and verify matched every car's count across about 2 million events per run. I did not find the rate where the pipeline falls behind.

Across 19 kill runs, with a processor or gateway killed by SIGKILL each time, verify found 0 lost and 0 double-counted events.

## How it stays correct

Four rules do the work.

1. **A car keeps a message until it is acknowledged.** A gateway acknowledges only after Kafka confirms the write. If the gateway dies in between, the car resends. If Kafka refuses a message, the gateway stops storing that connection's later messages and hangs up, so the car resends them all in order.
2. **All of a car's messages share one Kafka key, its VIN.** Kafka keeps them in one partition, in order, read by one processor.
3. **The processor drops any message whose timestamp is not newer than the last one it applied for that car.** Resends and reprocessing after a crash become harmless.
4. **The processor writes alerts, then twins, then commits its offsets.** A crash at any point causes repeated work, never skipped work.

[docs/EXPLAINED.md](docs/EXPLAINED.md) explains why each rule is needed and what breaks without it.

## Record format

Telemetry on Kafka uses the `Payload` message from the public schema in Tesla's open-source [Fleet Telemetry](https://github.com/teslamotors/fleet-telemetry) server. A copy is in `proto/` under its Apache 2.0 license. That server writes vehicle data to a topic named `<namespace>_V` with the VIN as the key, and Pitwall's gateway writes the same shape.

Setting `PITWALL_TELEMETRY_TOPIC=tesla_V` points the processor at that server's default topic name. Only the input moves. Twins and alerts still go to Pitwall's own topics, which must have at least as many partitions as the telemetry topic.

This has not been tested against the real server, which needs real vehicles and certificates. Pitwall is an independent project and is not affiliated with Tesla.

Twins and alerts are JSON so you can read them straight off the topic.

## Known limits

- A processor that freezes for more than 10 seconds loses its partitions. When it wakes, its next batch write can overwrite the new owner's twins. Kafka transactions would prevent this and are not used.
- The duplicate check assumes each car sends in order. The simulator does. Real fleets do not always.
- One Kafka broker, so no protection against Kafka itself failing.
- The telemetry and alert topics keep one hour of data. A processor that stays down longer than that misses what Kafka has already deleted.
- No TLS and no authentication.
- Alerts can be written twice after a crash. They carry a stable ID and the API ignores repeats.

## Layout

```
go/                 simulator, gateway, api, verify
processor/          the Rust processor
proto/              telemetry schema and its license notice
scripts/            the three demos and the measurement script
docs/EXPLAINED.md   plain-language walkthrough
docker-compose.yml  Kafka and the services
```
