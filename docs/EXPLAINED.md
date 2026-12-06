# Pitwall explained

This is the plain-language tour. Read it once top to bottom and you should be able to explain every part of the project, including what happens when things die.

## The system in five sentences

1. A thousand simulated cars each send a small status message once a second.
2. Two Go gateways receive those messages over WebSocket and write each one to Kafka.
3. Kafka stores the messages in order and hands them to two Rust processors.
4. Each processor keeps the latest known state of every car it is responsible for, raises alerts, and writes both back to Kafka.
5. A Go API reads those results from Kafka and shows them on a dashboard.

```
simulator (Go) --WebSocket--> gateway (Go, x2) --> Kafka topic <ns>_V
                                                        |
                                               processor (Rust, x2)
                                                |               |
                                    Kafka <ns>_twins     Kafka <ns>_alerts
                                                |               |
                                              api (Go) + dashboard
```

`<ns>` is the namespace, a prefix on every topic name. It defaults to `pitwall`.

## Words you need

**Topic.** A named log of messages in Kafka. Writers add to the end. Nothing is edited in place.

**Partition.** A topic is split into partitions, and each partition is its own ordered log. Pitwall uses 6 per topic. Partitions are how Kafka spreads work across machines.

**Key.** A label on a message. The program writing the message hashes the key to pick a partition, so every message with the same key goes to the same partition. Pitwall uses the car's VIN as the key, so one car's messages always land in one partition.

**Offset.** A message's position in its partition, counting from 0. "I have read up to offset 500" is a complete description of a reader's progress.

**Consumer group.** A set of readers that share a topic. Kafka gives each partition to exactly one member of the group. The two processors are one group, so each normally owns three partitions.

**Rebalance.** When a member joins or dies, Kafka reshuffles which member owns which partition. That reshuffle is a rebalance.

**Commit.** A reader saving its offset to Kafka. After a crash, whoever takes over starts from the last committed offset.

**Compaction.** A cleanup mode where Kafka keeps only the newest message for each key and throws older ones away over time. A compacted topic behaves like a table: one current row per key.

**At-least-once.** A delivery promise. Every message is processed one or more times. Never zero times. Sometimes twice.

**Idempotent.** An operation you can repeat without changing the result. Pressing an elevator button twice is idempotent.

**Digital twin.** The latest known state of one physical thing. Here it is one record per car with battery level, position, speed, temperature and alert state.

## One message's journey

1. A car creates a message with its VIN, a timestamp and six readings. It puts the message in its outbox, a list of messages nobody has confirmed yet.
2. The car sends it to a gateway over its WebSocket connection.
3. The gateway checks the message decodes and has a VIN and a timestamp.
4. The gateway writes it to the telemetry topic with the VIN as the key and waits for Kafka to confirm.
5. Only then does the gateway send the car an acknowledgement. The car removes the message from its outbox.
6. The processor that owns that partition reads the message.
7. It compares the message's timestamp with the newest one it has applied for that car. Not newer means it has seen this message before, so it drops it.
8. Otherwise it updates the car's twin in memory and checks the two alert rules.
9. About once a second the processor writes out everything that changed. Alerts first, then twins, then it commits its offsets.
10. The API reads the new twin and alert from Kafka. The dashboard, which holds an open connection to the API, redraws.

The processor measures step 1 to step 8 for every event. That is the latency number in the README. Call it create-to-apply latency. The dashboard sees the change up to a second later, after step 9.

One detail in step 9. The processor writes a car's twin to the same partition number its telemetry came from, and it names that partition explicitly. Go and Rust Kafka clients hash keys differently by default, so letting each pick a partition from the VIN would scatter a car's twin and its telemetry across different partitions. Naming the partition means a processor that owns telemetry partition 3 knows its twins are in twins partition 3.

Order matters in steps 2 to 4. A car uses one connection at a time and sends in order. The gateway writes in the order it receives. If Kafka refuses a message, the gateway gives up on every later message from that connection and hangs up, so the car resends all of them in order. Without that, message 6 could be stored ahead of a resent message 5, and step 7 would wrongly drop 5.

## What happens when things die

### The only processor is killed

1. Cars keep sending. Gateways keep writing to Kafka. Kafka keeps the messages. This project sets the telemetry topic to keep one hour, so "loses nothing" holds for outages shorter than that.
2. Nobody is reading, so lag grows. Lag is the count of messages in Kafka that no processor has committed yet. The dashboard shows it climbing.
3. The processor starts again and rejoins the group. Kafka gives it all six partitions.
4. For each partition it reads the twins topic from the start and keeps the last record per car. Now it has every twin as of its last successful write.
5. It resumes reading telemetry from its last committed offset.
6. Some of those messages it had already applied before it died. Their timestamps are not newer than the restored twins, so step 7 of the journey drops them.
7. It works through the backlog and lag falls back to zero.

### One of two processors is killed

1. For about 10 seconds the dead processor's three partitions have no reader. Lag climbs and half the cars stop updating on the dashboard. Kafka waits that long for a heartbeat before declaring a group member dead. That wait is the session timeout.
2. Kafka starts a rebalance and gives all six partitions to the survivor.
3. The survivor throws away its unwritten batch and reloads twins for all six partitions from the twins topic. In one of my runs that took 176 milliseconds for 1,000 cars, about 20 seconds into the run. It reads every twin record Kafka has not compacted away yet, so the time grows with how long the system has been running since the last compaction.
4. It reads the dead processor's three partitions from that processor's last committed offset, and continues.

The survivor runs the same code as a restart. There is one recovery path, not two.

### A gateway is killed

1. About half the cars lose their connection.
2. Each of those cars connects to the other gateway.
3. The first thing a car does on any new connection is resend its whole outbox, oldest message first.
4. A message may already have reached Kafka if the gateway died after writing it but before acknowledging it. Kafka then holds it twice.
5. The processor drops the second copy by timestamp.

That window is a few milliseconds wide. At one message per car per second it caught nothing in any of my runs, and the demo printed zero duplicates. That is why the gateway demo runs at ten messages per second. Even there it is luck. One of my runs at that rate dropped 27 duplicates and another dropped none. Both passed verify. Zero means no message happened to be in the window when the gateway died.

## Why the write order matters

The processor writes alerts, then twins, then commits. Each step waits for Kafka to confirm before the next begins. Change the order and you get a real bug.

A twin remembers "the overheat alert for this car is already active" so the processor does not raise it again every second. Suppose the twin reached Kafka first and the processor died before writing the alert. On restart the twin says the alert was raised. The message that triggered it now looks like a duplicate. The alert is never sent. A car is overheating and nobody is told.

With alerts first, the worst case is the opposite. The alert is written, the processor dies, and after the restart it writes the same alert again. Every alert carries an ID built from VIN, rule and timestamp, so the API sees the repeat and ignores it.

The commit goes last for the same reason. If the processor committed first and then died, the next owner would start after messages whose results were never written. Those events would be lost. Committing last means a crash can only cause repeated work, and repeated work is harmless here.

This also explains a number on the dashboard. During a run, lag sits near 1,000 and does not reach zero. The cars send about 1,000 messages a second and the processor commits once a second, so there is always about a second of uncommitted work.

## Why Go here, Rust there, Kafka in the middle

**Go for the gateways, the API and the simulator.** These hold many network connections that mostly wait. Go gives each connection a goroutine, which costs a few kilobytes, so 1,000 connections is ordinary code with no special framework. Tesla's own open-source Fleet Telemetry server is written in Go for the same job.

**Rust for the processor.** This is the one piece that holds state and must get it right, and it sits on the hot path where every event passes through. Rust has no garbage collector, so there are no collection pauses in the latency numbers. The compiler also forces every "this field might be missing" case to be handled, which matters when the input is whatever a car happened to send.

**Kafka in the middle.** It gives three things the design leans on. It stores messages durably, so a dead processor loses nothing. It keeps messages in order within a partition, so "newest timestamp wins" is a valid duplicate check. And a consumer group reassigns partitions when a member dies, which is the whole failover mechanism. I did not write any failover code beyond reacting to the reassignment.

## The record format

Telemetry messages use the `Payload` message from the public protobuf schema in Tesla's open-source Fleet Telemetry server. That server writes vehicle data to a topic named `<namespace>_V` with the VIN as the Kafka key, and Pitwall's gateway does the same.

Setting `PITWALL_TELEMETRY_TOPIC=tesla_V` points the processor at the topic name that server uses by default. Only the input changes. Pitwall keeps writing to its own `pitwall_twins` and `pitwall_alerts`, because that server already uses `tesla_alerts` for something else. The twins and alerts topics need at least as many partitions as the telemetry topic, since the processor writes to the matching partition number.

I have not tested this against the real server. It needs real cars and certificates. Pitwall is an independent project with no connection to Tesla.

## Where this design is weak

**A paused processor can overwrite newer state.** If a processor freezes for more than 10 seconds, Kafka gives its partitions away. When it wakes, its next batch write can put stale twins over the new owner's before it learns it lost the partitions. Kafka transactions solve this by fencing off the old writer. I left them out to keep the project explainable.

**Newest timestamp wins assumes cars send in order.** The simulator guarantees it. Real cars buffer and reconnect, and data arrives out of order. A real system needs per-field timestamps or sequence numbers.

**One broker.** If Kafka itself dies, everything stops. A real deployment runs at least three brokers with each partition copied across them.

**Restore time grows with the fleet.** The processor rereads the twins topic to recover. Compaction keeps that topic near one record per car, but for millions of cars the reread would take long enough to matter. The usual fix is a local on-disk store with the Kafka topic as its backup, which is what Kafka Streams does.

**Alerts can repeat.** The system promises each alert is written at least once. Readers must ignore repeats by ID. The API does.

**No security.** No TLS, no authentication. Tesla's server uses mutual TLS with a certificate per vehicle.

## How it is tested

- 56 Go tests and 30 Rust tests cover the rules. The gateway acknowledges only after Kafka confirms. The car resends oldest first. Duplicates are dropped. Both alert rules raise and clear at the right thresholds.
- Three demo scripts kill a real process with SIGKILL during a run with 1,000 cars. One kills the only processor and restarts it. One kills one of two processors. One kills one of two gateways.
- Each demo ends with `verify`, which compares two numbers for every car. The simulator's count of acknowledged messages must equal the processor's count of applied events. A lost message or a double count on any car fails the run.
- Verify compares counts, not message IDs. One loss and one double count on the same car would cancel out and pass. Nothing in the design produces that pair, but the check would not see it.

