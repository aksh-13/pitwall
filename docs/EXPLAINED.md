# Pitwall explained

This is the plain-language tour. Read it once top to bottom and you should be able to explain every part of the project, including what happens when things die.

## The system in five sentences

1. A thousand simulated cars each send a small status message once a second.
2. Two Go gateways receive those messages over WebSocket and write each one to Kafka.
3. Kafka, running as three brokers, stores three copies of every message and hands them to two Rust processors.
4. Each processor keeps the latest known state of every car it is responsible for, raises alerts, and commits both back to Kafka in a transaction.
5. A Go API reads those results from Kafka and shows them on a dashboard.

```
simulator (Go) --WebSocket--> gateway (Go, x2) --> Kafka topic <ns>_V
                                                   (3 brokers, 3 copies)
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

**Broker.** One Kafka server. Pitwall runs three.

**Replica.** A copy of a partition on another broker. Every partition here has three replicas, one per broker. One of them is the leader and takes the writes; the others copy it.

**In-sync replicas.** The replicas that are fully caught up with the leader. A gateway's write counts as stored once every in-sync replica has it, which normally means all three brokers. Kafka refuses the write if fewer than two replicas are in sync. That is why one broker can die with no data lost: at least one other broker already holds every confirmed message.

**Consumer group.** A set of readers that share a topic. Kafka gives each partition to exactly one member of the group. The two processors are one group, so each normally owns three partitions.

**Rebalance.** When a member joins or dies, Kafka reshuffles which member owns which partition. That reshuffle is a rebalance.

**Commit.** A reader saving its offset to Kafka. After a crash, whoever takes over starts from the last committed offset.

**Compaction.** A cleanup mode where Kafka keeps only the newest message for each key and throws older ones away over time. A compacted topic behaves like a table: one current row per key.

**Transaction.** A group of writes that Kafka applies all together or not at all. A Kafka transaction can include messages to several topics and a reader's offset commit. Readers that ask for "read committed" never see anything from a transaction that was cancelled.

**Idempotent.** An operation you can repeat without changing the result. Pressing an elevator button twice is idempotent.

**Zombie.** A process that was replaced but does not know it. It was frozen or cut off, something else took over its work, and now it is back and still acting on old information.

**Fencing.** Locking a zombie out. Kafka does it with a number called the producer epoch, kept for each transactional identity. When a new owner registers the identity, the epoch goes up, and Kafka refuses every write from anyone still holding the old one.

**Digital twin.** The latest known state of one physical thing. Here it is one record per car with battery level, position, speed, temperature and alert state.

## One message's journey

1. A car creates a message with its VIN, a timestamp and six readings. It puts the message in its outbox, a list of messages nobody has confirmed yet.
2. The car sends it to a gateway over its WebSocket connection.
3. The gateway checks the message decodes and has a VIN and a timestamp.
4. The gateway writes it to the telemetry topic with the VIN as the key and waits until every in-sync replica has it.
5. Only then does the gateway send the car an acknowledgement. The car removes the message from its outbox.
6. The processor that owns that partition reads the message.
7. It compares the message's timestamp with the newest one it has applied for that car. Not newer means it has seen this message before, so it drops it.
8. Otherwise it updates the car's twin in memory and checks the two alert rules.
9. About once a second the processor commits. For each partition it owns, one transaction carries the alerts raised, the twins that changed, and the new read position.
10. The API reads the committed twin and alert from Kafka. The dashboard, which holds an open connection to the API, redraws.

The processor measures step 1 to step 8 for every event. That is the latency number in the README. Call it create-to-apply latency. The dashboard sees the change up to a second later, after step 9.

One detail in step 9. The processor writes a car's twin to the same partition number its telemetry came from, and it names that partition explicitly. Go and Rust Kafka clients hash keys differently by default, so letting each pick a partition from the VIN would scatter a car's twin and its telemetry across different partitions. Naming the partition means a processor that owns telemetry partition 3 knows its twins are in twins partition 3.

Order matters in steps 2 to 4. A car uses one connection at a time and sends in order. The gateway writes in the order it receives. If Kafka refuses a message, the gateway gives up on every later message from that connection and hangs up, so the car resends all of them in order. Without that, message 6 could be stored ahead of a resent message 5, and step 7 would wrongly drop 5.

## Why one transaction

A processor does three things with each batch: it writes alerts, it writes twins, and it saves how far it has read. If those were three separate steps, a crash between any two would leave them disagreeing.

The first version of this project had exactly that problem and worked around it with careful ordering. A twin remembers "the overheat alert for this car is already active". If the twin reached Kafka and the processor died before the alert did, the restarted processor would believe the alert had been sent, and it never would be. So that version wrote alerts first, then twins, then the read position, and accepted that a crash could cause repeated work and repeated alerts.

Now all three go in one Kafka transaction per partition. Kafka applies them together or not at all. After a crash the committed twins, alerts and read position always describe the same moment. No alert is committed twice.

Work since the last commit, up to a second of events, is read and processed again after a crash. Its first attempt was cancelled with its transaction. Those cancelled records are still physically in the topic, but a reader that asks for committed data never sees them. Pitwall's API and the processor's restore both read that way. A tool that reads everything, which is the default for Kafka's console consumer, would show them.

The duplicate check in step 7 is still needed. It handles a different kind of repeat: a car resending a message that had already reached Kafka. Transactions cover what happens inside Kafka. They cannot know that two different messages from a car are the same reading sent twice.

## How a zombie is stopped

Each partition has one transactional identity, named after the partition and not after any processor. Whoever owns telemetry partition 3 writes as `pitwall-processor-3`.

1. Processor 2 owns partition 3 and freezes. Maybe the machine stalled, maybe the network dropped.
2. After 10 seconds without a heartbeat, Kafka gives partition 3 to processor 1.
3. Processor 1 registers the identity `pitwall-processor-3`. Kafka raises that identity's producer epoch and cancels anything processor 2 left half-finished.
4. Processor 1 reads the twins topic to its end and carries on from the last committed position.
5. Processor 2 wakes up. It still has events in memory and tries to commit them under the same identity with the old epoch.
6. Kafka refuses. The processor logs that it has been fenced, exits, and Docker restarts it. It rejoins the group with nothing in memory and rebuilds from Kafka.

There are two locks, not one. The producer epoch is the first. The second covers the gap between step 2 and step 3, when partition 3 has a new owner that has not registered the identity yet. Every transaction includes the read position, and that part carries the processor's membership number in the consumer group, called the group generation. A rebalance raises the generation. So if the zombie wakes inside that gap, its epoch is still current but its generation is stale, and Kafka rejects the transaction for that reason.

Step 3 comes before step 4 so that the twins topic has stopped changing before it is read. Registering the identity finishes or cancels whatever the previous owner had in flight, and only then is "everything committed so far" a fixed thing.

## What happens when things die

### The only processor is killed

1. Cars keep sending. Gateways keep writing to Kafka. Kafka keeps the messages. This project sets the telemetry topic to keep one hour, so "loses nothing" holds for outages shorter than that.
2. Nobody is reading, so lag grows. Lag is the count of messages in Kafka that no processor has committed yet. The dashboard shows it climbing.
3. The processor starts again and rejoins the group. Kafka gives it all six partitions.
4. For each partition it claims the transactional identity, then reads the twins topic from the start and keeps the last committed record per car.
5. It resumes reading telemetry from the last committed position. Because twins and position were committed together, the twins are exactly as of that position.
6. It works through the backlog and lag falls back to zero.

### One of two processors is killed

1. For about 10 seconds the dead processor's three partitions have no reader. Lag climbs and half the cars stop updating on the dashboard. Kafka waits that long for a heartbeat before declaring a group member dead. That wait is the session timeout.
2. Kafka starts a rebalance and gives all six partitions to the survivor.
3. The survivor throws away its uncommitted batch, claims all six identities, and reloads the twins from the twins topic.
4. It reads the dead processor's three partitions from that processor's last committed position, and continues.

The survivor runs the same code as a restart. There is one recovery path, not two.

### A gateway is killed

1. About half the cars lose their connection.
2. Each of those cars connects to the other gateway.
3. The first thing a car does on any new connection is resend its whole outbox, oldest message first.
4. A message may already have reached Kafka if the gateway died after writing it but before acknowledging it. Kafka then holds it twice.
5. The processor drops the second copy by timestamp.

That window is a few milliseconds wide. At one message per car per second it caught nothing in my runs, and the demo printed zero duplicates. That is why the gateway demo runs at ten messages per second. Even there it is luck whether a kill catches a message in the window. Zero duplicates is still a pass.

### A Kafka broker is killed

1. Every partition the dead broker was leading has two other brokers holding a full copy. Kafka picks one of them as the new leader.
2. Gateways and processors notice the change and send to the new leaders. A write needs at least two replicas in sync, and two is what is left.
3. A processor that was mid-transaction when its leader vanished may get an error. It exits, restarts and rebuilds, the same as any other failure.
4. When the broker comes back it copies what it missed from the others and rejoins.

With two brokers dead, writes stop, because two in-sync replicas are no longer possible. Nothing already stored is lost, but the system waits until a broker returns.

### Any transaction fails

The processor does not try to repair itself in place. Any failed transaction makes it exit. Docker restarts it and it rebuilds from what Kafka has committed. That costs a few seconds, and in exchange there is exactly one way the processor ever gets its state: by reading committed twins.

## Why Go here, Rust there, Kafka in the middle

**Go for the gateways, the API and the simulator.** These hold many network connections that mostly wait. Go gives each connection a goroutine, which costs a few kilobytes, so 1,000 connections is ordinary code with no special framework. Tesla's own open-source Fleet Telemetry server is written in Go for the same job.

**Rust for the processor.** This is the one piece that holds state and must get it right, and it sits on the hot path where every event passes through. Rust has no garbage collector, so there are no collection pauses in the latency numbers. The compiler also forces every "this field might be missing" case to be handled, which matters when the input is whatever a car happened to send.

**Kafka in the middle.** It gives four things the design leans on. It stores messages on three brokers, so a dead processor or a dead broker loses nothing. It keeps messages in order within a partition, so "newest timestamp wins" is a valid duplicate check. A consumer group reassigns partitions when a member dies, which is the failover mechanism. And transactions with fencing make the processor's commit all-or-nothing and lock out zombies.

## The record format

Telemetry messages use the `Payload` message from the public protobuf schema in Tesla's open-source Fleet Telemetry server. That server writes vehicle data to a topic named `<namespace>_V` with the VIN as the Kafka key, and Pitwall's gateway does the same.

Setting `PITWALL_TELEMETRY_TOPIC=tesla_V` points the processor at the topic name that server uses by default. Only the input changes. Pitwall keeps writing to its own `pitwall_twins` and `pitwall_alerts`, because that server already uses `tesla_alerts` for something else. The twins and alerts topics need at least as many partitions as the telemetry topic, since the processor writes to the matching partition number.

I have not tested this against the real server. It needs real cars and certificates. Pitwall is an independent project with no connection to Tesla.

## Where this design is weak

**It all runs on one laptop.** Three brokers on one machine survive a killed process. They do not survive the machine. Real replication means separate machines, ideally in separate buildings.

**Only one broker can be down at a time.** Writes need two copies. Lose two brokers and the system stops until one returns.

**Newest timestamp wins assumes cars send in order.** The simulator guarantees it. Real cars buffer and reconnect, and data arrives out of order. A real system needs per-field timestamps or sequence numbers.

**Recovery is a full restart.** Any failed transaction restarts the processor. That is simple and safe, and it means a brief network wobble costs a few seconds of processing.

**Committing pauses reading.** Each processor commits up to six transactions back to back, once a second, and reads nothing while it does. Events that arrive during that pause wait. That is the likely reason the 99th percentile latency is far above the median. One producer per processor, with fencing by group generation alone, would need a single transaction per commit.

**Restore time grows with the fleet.** The processor rereads the twins topic to recover. Compaction keeps that topic near one record per car, but for millions of cars the reread would take long enough to matter. The usual fix is a local on-disk store with the Kafka topic as its backup, which is what Kafka Streams does.

**Exactly-once stops at Kafka's edge.** The guarantee covers what the processor reads from Kafka and writes to Kafka. A car resending a message is outside it, which is why the timestamp check exists. Anything a reader does with an alert, such as sending an email, is also outside it.

**No security.** No TLS, no authentication. Tesla's server uses mutual TLS with a certificate per vehicle.

## How it is tested

- Unit tests in Go and Rust cover the rules. The gateway acknowledges only after Kafka confirms. The car resends oldest first. Duplicates are dropped. Both alert rules raise and clear at the right thresholds.
- Five demo scripts each break one thing during a run with 1,000 cars: kill the only processor and restart it, kill one of two processors, kill one of two gateways, kill one of three brokers, and freeze a processor until it becomes a zombie.
- A chaos script breaks random things for as long as you ask. It waits a few seconds, picks a fault, lets it play out, heals it, and goes again. There are six kinds of fault: kill a processor, freeze one, cut one off the network, kill a gateway, kill a broker, and kill a processor and a gateway together. Each is healed before the next. The kinds are dealt like a shuffled deck, so every kind comes up before any repeats, and the script checks each fault really took effect. It prints a seed so a failing run can be replayed.
- Every run ends with `verify`, which checks two numbers for every car. The count of messages the car had acknowledged must equal the count of events the processor applied. And a fingerprint of exactly which messages were acknowledged must equal a fingerprint of exactly which events were applied.
- Verify also fails if the API saw any alert ID twice. Alerts are read as committed data, so a repeat would mean an alert was committed twice.
- The fingerprint is a running sum of a scrambled version of each message's ID. A plain count cannot tell "all correct" from "one lost and another counted twice". The sum can, because a missing ID and a repeated ID change it by different amounts.
- `make accept` runs all of it: tests, a startup check, the five demos, ten minutes of chaos, and the measurements.
