//! Everything that touches Kafka.
//!
//! The processor's life, in one loop:
//!
//! 1. Ask Kafka for the next telemetry message.
//! 2. If Kafka changed which partitions we own, deal with that first.
//! 3. Apply the message to the car's twin (see `twin.rs`).
//! 4. About once a second, commit the batch. For each partition, one Kafka
//!    transaction carries the new alerts, the changed twins and the new read
//!    position. Either all three happen or none do.
//!
//! If anything goes wrong while committing, the processor exits. Docker
//! restarts it and it rebuilds its state from what Kafka has committed. There
//! is deliberately no in-place repair: one recovery path, used for everything.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use prost::Message as _;
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext, Rebalance};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::Message;
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::{ClientConfig, ClientContext, Offset, TopicPartitionList};

use crate::batch::Batch;
use crate::metrics::Metrics;
use crate::pb;
use crate::twin::{reading_from_payload, Applied, Reading, Twin};

/// How long to wait for Kafka on any one transaction step.
const TXN_STEP_TIMEOUT: Duration = Duration::from_secs(30);

// ---------------------------------------------------------------------------
// Decoding. Pure functions, unit tested below.
// ---------------------------------------------------------------------------

/// The result of trying to read one telemetry record.
pub enum Decoded {
    Reading(Reading),
    /// Not a usable telemetry message. The processor counts it and moves on;
    /// stopping would leave every later message in that partition stuck
    /// behind the bad one forever.
    Skip,
}

pub fn decode_telemetry(bytes: Option<&[u8]>) -> Decoded {
    let Some(bytes) = bytes else { return Decoded::Skip };
    match pb::Payload::decode(bytes) {
        Ok(payload) => match reading_from_payload(&payload) {
            Some(reading) => Decoded::Reading(reading),
            None => Decoded::Skip,
        },
        Err(_) => Decoded::Skip,
    }
}

/// Reads one record from the twins topic. `None` for anything that is not a
/// complete twin, so a damaged record cannot stop a restore.
pub fn decode_twin_record(bytes: Option<&[u8]>) -> Option<Twin> {
    serde_json::from_slice(bytes?).ok()
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct Config {
    pub brokers: String,
    /// Prefix for topic names and the consumer group.
    pub namespace: String,
    /// Read telemetry from this topic instead of `<namespace>_V`. Used to read
    /// a topic another system owns (for example `tesla_V`) while still
    /// writing twins and alerts to Pitwall's own topics.
    pub telemetry_topic: Option<String>,
    /// A name for this processor, written into every twin it updates.
    pub processor_id: String,
    /// How often the batch is committed.
    pub flush_interval: Duration,
}

impl Config {
    pub fn telemetry_topic(&self) -> String {
        match &self.telemetry_topic {
            Some(topic) => topic.clone(),
            None => format!("{}_V", self.namespace),
        }
    }
    pub fn twins_topic(&self) -> String {
        format!("{}_twins", self.namespace)
    }
    pub fn alerts_topic(&self) -> String {
        format!("{}_alerts", self.namespace)
    }
    pub fn group(&self) -> String {
        format!("{}-processor", self.namespace)
    }
    /// The transactional identity for one partition. It belongs to the
    /// partition, not to a processor: whichever processor owns partition 3
    /// writes as `<namespace>-processor-3`. When ownership moves, the new
    /// owner claims the identity and Kafka locks the previous holder out.
    pub fn transactional_id(&self, partition: i32) -> String {
        format!("{}-processor-{}", self.namespace, partition)
    }
}

// ---------------------------------------------------------------------------
// Rebalances
// ---------------------------------------------------------------------------

/// Kafka shares a topic's partitions among the members of a consumer group.
/// When a member joins or dies it reshuffles them: a "rebalance". Kafka tells
/// us through two callbacks, which we turn into these events.
enum RebalanceEvent {
    /// These partitions are being taken away from us.
    Revoked(Vec<i32>),
    /// These partitions are now ours.
    Assigned(Vec<i32>),
}

/// The callbacks run inside `consumer.poll()`. They only write down what
/// happened; the main loop acts on it right after `poll` returns.
struct ConsumerCtx {
    events: Arc<Mutex<VecDeque<RebalanceEvent>>>,
}

fn partitions_of(tpl: &TopicPartitionList) -> Vec<i32> {
    tpl.elements().iter().map(|e| e.partition()).collect()
}

impl ClientContext for ConsumerCtx {}

impl ConsumerContext for ConsumerCtx {
    fn pre_rebalance(&self, _consumer: &BaseConsumer<Self>, rebalance: &Rebalance) {
        if let Rebalance::Revoke(tpl) = rebalance {
            self.events.lock().unwrap().push_back(RebalanceEvent::Revoked(partitions_of(tpl)));
        }
    }
    fn post_rebalance(&self, _consumer: &BaseConsumer<Self>, rebalance: &Rebalance) {
        if let Rebalance::Assign(tpl) = rebalance {
            self.events.lock().unwrap().push_back(RebalanceEvent::Assigned(partitions_of(tpl)));
        }
    }
}

// ---------------------------------------------------------------------------
// The processor
// ---------------------------------------------------------------------------

pub struct Processor {
    cfg: Config,
    consumer: BaseConsumer<ConsumerCtx>,
    events: Arc<Mutex<VecDeque<RebalanceEvent>>>,
    /// One transactional producer per partition we own.
    producers: HashMap<i32, BaseProducer>,
    /// Twins for the partitions we currently own: partition, then VIN.
    /// A partition is in this map only after its twins have been restored.
    twins: HashMap<i32, HashMap<String, Twin>>,
    batch: Batch,
    metrics: Arc<Metrics>,
    last_flush: Instant,
}

impl Processor {
    pub fn new(cfg: Config, metrics: Arc<Metrics>) -> Result<Processor, String> {
        let events = Arc::new(Mutex::new(VecDeque::new()));
        let consumer: BaseConsumer<ConsumerCtx> = ClientConfig::new()
            .set("bootstrap.servers", &cfg.brokers)
            .set("group.id", cfg.group())
            .set("client.id", &cfg.processor_id)
            // Progress is saved inside our transactions, never on a timer.
            .set("enable.auto.commit", "false")
            // A brand-new group starts from the oldest message, not the newest.
            .set("auto.offset.reset", "earliest")
            // If this processor goes silent for 10s, Kafka gives its
            // partitions to another one.
            .set("session.timeout.ms", "10000")
            .set("heartbeat.interval.ms", "3000")
            .create_with_context(ConsumerCtx { events: events.clone() })
            .map_err(|e| format!("creating consumer: {e}"))?;

        consumer
            .subscribe(&[&cfg.telemetry_topic()])
            .map_err(|e| format!("subscribing to {}: {e}", cfg.telemetry_topic()))?;

        Ok(Processor {
            cfg,
            consumer,
            events,
            producers: HashMap::new(),
            twins: HashMap::new(),
            batch: Batch::new(),
            metrics,
            last_flush: Instant::now(),
        })
    }

    /// Runs until `stop` becomes true or something goes wrong that only a
    /// restart can fix. On an error the caller exits and Docker restarts the
    /// container, which then rebuilds its state from Kafka.
    pub fn run(&mut self, stop: &AtomicBool) -> Result<(), String> {
        eprintln!(
            "[{}] reading {} as group {}",
            self.cfg.processor_id,
            self.cfg.telemetry_topic(),
            self.cfg.group()
        );
        while !stop.load(Relaxed) {
            // The outcome is turned into an owned value straight away so the
            // borrowed message does not outlive this statement.
            let polled = self.consumer.poll(Duration::from_millis(100)).map(|r| {
                r.map(|m| (m.partition(), m.offset(), decode_telemetry(m.payload())))
            });

            // Partition changes are handled before the message, so we never
            // apply a message to twins that have not been restored yet.
            self.handle_rebalances()?;

            match polled {
                Some(Ok((partition, offset, decoded))) => self.handle(partition, offset, decoded),
                Some(Err(e)) => eprintln!("[{}] kafka: {e}", self.cfg.processor_id),
                None => {}
            }

            if self.last_flush.elapsed() >= self.cfg.flush_interval {
                self.flush()?;
                self.last_flush = Instant::now();
            }
        }
        // Asked to stop: commit what we have so the next start has less to redo.
        self.flush()
    }

    /// Applies one telemetry message.
    fn handle(&mut self, partition: i32, offset: i64, decoded: Decoded) {
        // Not a partition we own right now (a leftover from before a
        // rebalance): its new owner will handle it.
        let Some(cars) = self.twins.get_mut(&partition) else { return };

        let reading = match decoded {
            Decoded::Reading(r) => r,
            Decoded::Skip => {
                self.metrics.skipped.fetch_add(1, Relaxed);
                self.batch.record(partition, offset, None, vec![]);
                return;
            }
        };

        let is_new = !cars.contains_key(&reading.vin);
        let twin = cars.entry(reading.vin.clone()).or_insert_with(|| Twin::new(&reading.vin, partition));
        match twin.apply(&reading, &self.cfg.processor_id) {
            Applied::Duplicate => {
                self.metrics.duplicates.fetch_add(1, Relaxed);
                self.batch.record(partition, offset, None, vec![]);
            }
            Applied::Updated(alerts) => {
                self.metrics.events_applied.fetch_add(1, Relaxed);
                self.metrics.alerts.fetch_add(alerts.len() as u64, Relaxed);
                self.metrics.observe_delay_ms((now_ms() - reading.created_ms).max(0) as u64);
                self.batch.record(partition, offset, Some(twin), alerts);
            }
        }
        if is_new {
            self.metrics.twins.fetch_add(1, Relaxed);
        }
    }

    /// Acts on partitions being taken away or handed to us.
    fn handle_rebalances(&mut self) -> Result<(), String> {
        loop {
            let event = self.events.lock().unwrap().pop_front();
            match event {
                None => return Ok(()),
                Some(RebalanceEvent::Revoked(parts)) => {
                    // Throw away uncommitted work for these partitions.
                    // Nothing is lost: their offsets were not committed, so
                    // the next owner starts from the last commit and redoes it.
                    self.batch.discard_partitions(&parts);
                    for p in &parts {
                        self.producers.remove(p);
                        if let Some(cars) = self.twins.remove(p) {
                            self.metrics.twins.fetch_sub(cars.len() as i64, Relaxed);
                        }
                    }
                    eprintln!("[{}] lost partitions {parts:?}", self.cfg.processor_id);
                }
                Some(RebalanceEvent::Assigned(parts)) => {
                    let started = Instant::now();
                    // Order matters. Claim each partition's transactional
                    // identity first: that locks out the previous owner and
                    // cancels any transaction it left half-finished. Only
                    // then is "everything committed" a fixed thing to read.
                    for p in &parts {
                        let producer = self.claim(*p)?;
                        self.producers.insert(*p, producer);
                    }
                    let restored = self.restore(&parts)?;
                    let mut count = 0;
                    for (p, cars) in restored {
                        count += cars.len();
                        self.metrics.twins.fetch_add(cars.len() as i64, Relaxed);
                        self.metrics.restores.fetch_add(1, Relaxed);
                        self.twins.insert(p, cars);
                    }
                    eprintln!(
                        "[{}] got partitions {parts:?}, restored {count} twins in {:?}",
                        self.cfg.processor_id,
                        started.elapsed()
                    );
                }
            }
        }
    }

    /// Creates the transactional producer for one partition and registers it
    /// with Kafka. Registering is what "fences" the previous owner: Kafka
    /// raises a number called the producer epoch for this identity and from then
    /// on refuses every write from a producer still holding the old epoch. A processor
    /// that was frozen and wakes up later (a "zombie") cannot commit anything.
    fn claim(&self, partition: i32) -> Result<BaseProducer, String> {
        let producer: BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", &self.cfg.brokers)
            .set("client.id", &self.cfg.processor_id)
            .set("transactional.id", self.cfg.transactional_id(partition))
            // If we die mid-transaction, Kafka cancels it after this long.
            .set("transaction.timeout.ms", "15000")
            .set("message.timeout.ms", "15000")
            .set("linger.ms", "5")
            .create()
            .map_err(|e| format!("creating producer for partition {partition}: {e}"))?;
        producer
            .init_transactions(TXN_STEP_TIMEOUT)
            .map_err(|e| format!("claiming partition {partition}: {e}"))?;
        Ok(producer)
    }

    /// Rebuilds the twins for some partitions by reading the twins topic from
    /// the start. The topic holds every committed version, in order, so
    /// keeping the last one seen per VIN gives the latest state.
    ///
    /// This is the same code whether the processor just started, restarted
    /// after a crash, or took over another processor's partitions.
    fn restore(&self, parts: &[i32]) -> Result<HashMap<i32, HashMap<String, Twin>>, String> {
        let topic = self.cfg.twins_topic();
        let mut out: HashMap<i32, HashMap<String, Twin>> = parts.iter().map(|p| (*p, HashMap::new())).collect();
        if parts.is_empty() {
            return Ok(out);
        }

        // A separate, group-less consumer: it only reads, it never commits.
        let reader: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &self.cfg.brokers)
            .set("group.id", format!("{}-restore-{}", self.cfg.namespace, self.cfg.processor_id))
            .set("enable.auto.commit", "false")
            // Only see twins from transactions that committed. Twins from a
            // cancelled transaction are skipped as if never written.
            .set("isolation.level", "read_committed")
            // Ask to be told when the end of each partition is reached.
            .set("enable.partition.eof", "true")
            .create()
            .map_err(|e| format!("creating restore consumer: {e}"))?;

        let mut tpl = TopicPartitionList::new();
        for p in parts {
            tpl.add_partition_offset(&topic, *p, Offset::Beginning)
                .map_err(|e| format!("restore assignment: {e}"))?;
        }
        reader.assign(&tpl).map_err(|e| format!("restore assign: {e}"))?;

        // Read every partition to its end. Nobody else can be writing twins
        // for these partitions (we hold their identities), so the end is fixed.
        let mut unfinished: HashSet<i32> = parts.iter().copied().collect();
        let mut quiet_since = Instant::now();
        while !unfinished.is_empty() {
            match reader.poll(Duration::from_millis(500)) {
                Some(Ok(m)) => {
                    quiet_since = Instant::now();
                    if let Some(twin) = decode_twin_record(m.payload()) {
                        if let Some(cars) = out.get_mut(&m.partition()) {
                            cars.insert(twin.vin.clone(), twin);
                        }
                    }
                }
                Some(Err(KafkaError::PartitionEOF(p))) => {
                    unfinished.remove(&p);
                }
                Some(Err(e)) => {
                    if restore_error_is_fatal(&e) {
                        return Err(format!("restoring twins: {e}"));
                    }
                    // A connection hiccup. The client retries by itself; if it
                    // never recovers, the stall check below ends the restore.
                    eprintln!("[{}] restore: {e} (carrying on)", self.cfg.processor_id);
                }
                None => {
                    if quiet_since.elapsed() > Duration::from_secs(60) {
                        return Err(format!("restore stalled; partitions not finished: {unfinished:?}"));
                    }
                }
            }
        }
        Ok(out)
    }

    /// Commits the batch, one transaction per partition.
    fn flush(&mut self) -> Result<(), String> {
        for partition in self.batch.partitions() {
            self.commit_partition(partition)?;
        }
        self.batch.clear();
        Ok(())
    }

    /// Commits one partition's work as a single Kafka transaction:
    ///
    ///   - the alerts raised,
    ///   - the newest version of each twin that changed,
    ///   - the offset to resume reading from.
    ///
    /// Kafka applies all three together or none of them. So there is no
    /// moment where a twin says "alert already raised" but the alert is
    /// missing, or where the read position has moved past events whose
    /// results were never stored.
    ///
    /// Any failure is returned as an error and ends the process. The most
    /// important one is being fenced: another processor now owns this
    /// partition, and Kafka refuses our transaction. Restarting is the right
    /// reaction, because our in-memory twins are no longer the truth.
    fn commit_partition(&self, partition: i32) -> Result<(), String> {
        let Some(next) = self.batch.next_offset(partition) else { return Ok(()) };
        let producer = self
            .producers
            .get(&partition)
            .ok_or_else(|| format!("no producer for partition {partition}"))?;
        let step = |what: &str, e: KafkaError| format!("partition {partition}: {what}: {e}");

        producer.begin_transaction().map_err(|e| step("begin transaction", e))?;

        let result = (|| -> Result<(), String> {
            let alerts_topic = self.cfg.alerts_topic();
            for alert in self.batch.alerts_for(partition) {
                let json = serde_json::to_vec(&alert).map_err(|e| e.to_string())?;
                send(producer, &alerts_topic, partition, &alert.vin, &json)?;
            }
            // Twins go to the same partition number as their telemetry,
            // chosen explicitly, so restore knows exactly where to look.
            let twins_topic = self.cfg.twins_topic();
            for twin in self.batch.twins_for(partition) {
                let json = serde_json::to_vec(&twin).map_err(|e| e.to_string())?;
                send(producer, &twins_topic, partition, &twin.vin, &json)?;
            }

            let mut offsets = TopicPartitionList::new();
            offsets
                .add_partition_offset(&self.cfg.telemetry_topic(), partition, Offset::Offset(next))
                .map_err(|e| step("building offsets", e))?;
            // The read position goes into the same transaction. It carries our
            // membership number in the consumer group (the "generation"),
            // which goes up at every rebalance. This is a second lock: if we
            // lost this partition in a rebalance, Kafka rejects the
            // transaction here even if the new owner has not yet claimed
            // the partition's identity.
            let group = self
                .consumer
                .group_metadata()
                .ok_or_else(|| format!("partition {partition}: not a member of the consumer group"))?;
            producer
                .send_offsets_to_transaction(&offsets, &group, TXN_STEP_TIMEOUT)
                .map_err(|e| step("adding offsets to transaction", e))?;
            producer.commit_transaction(TXN_STEP_TIMEOUT).map_err(|e| step("commit transaction", e))
        })();

        match result {
            Ok(()) => {
                self.metrics.transactions.fetch_add(1, Relaxed);
                Ok(())
            }
            Err(e) => {
                // Best effort: tell Kafka to cancel. If we were fenced this
                // fails too, and that is fine, since the new owner already
                // cancelled our transaction when it claimed the partition.
                let _ = producer.abort_transaction(Duration::from_secs(5));
                Err(e)
            }
        }
    }
}

/// Decides whether an error seen while restoring should end the restore.
///
/// The Kafka client reports connection trouble (a broker that is down, a name
/// that does not resolve yet, a request that timed out) as errors, and then
/// recovers from them by itself by trying another broker. Those must not stop
/// a restore, or one dead broker would send processors into a restart loop.
/// Anything else is treated as real.
pub fn restore_error_is_fatal(e: &KafkaError) -> bool {
    match e {
        KafkaError::MessageConsumption(code) | KafkaError::Global(code) => !matches!(
            code,
            RDKafkaErrorCode::BrokerTransportFailure
                | RDKafkaErrorCode::AllBrokersDown
                | RDKafkaErrorCode::Resolve
                | RDKafkaErrorCode::OperationTimedOut
                | RDKafkaErrorCode::RequestTimedOut
                | RDKafkaErrorCode::NetworkException
                | RDKafkaErrorCode::LeaderNotAvailable
                | RDKafkaErrorCode::NotLeaderForPartition
        ),
        _ => true,
    }
}

/// Queues one record for an exact partition, inside the current transaction.
fn send(producer: &BaseProducer, topic: &str, partition: i32, key: &str, payload: &[u8]) -> Result<(), String> {
    let mut record = BaseRecord::to(topic).partition(partition).key(key).payload(payload);
    loop {
        match producer.send(record) {
            Ok(()) => return Ok(()),
            // The client's outgoing queue is full: let it send some, then retry.
            Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), r)) => {
                producer.poll(Duration::from_millis(50));
                record = r;
            }
            Err((e, _)) => return Err(format!("sending to {topic}[{partition}]: {e}")),
        }
    }
}

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb;
    use crate::twin::Twin;
    use prost::Message;

    fn encoded_payload(vin: &str, seconds: i64) -> Vec<u8> {
        pb::Payload {
            vin: vin.into(),
            created_at: Some(prost_types::Timestamp { seconds, nanos: 0 }),
            data: vec![],
            is_resend: false,
        }
        .encode_to_vec()
    }

    fn config(telemetry_topic: Option<&str>) -> Config {
        Config {
            brokers: "localhost:9092".into(),
            namespace: "pitwall".into(),
            telemetry_topic: telemetry_topic.map(String::from),
            processor_id: "p1".into(),
            flush_interval: std::time::Duration::from_secs(1),
        }
    }

    #[test]
    fn topic_names_come_from_the_namespace() {
        let c = config(None);
        assert_eq!(c.telemetry_topic(), "pitwall_V");
        assert_eq!(c.twins_topic(), "pitwall_twins");
        assert_eq!(c.alerts_topic(), "pitwall_alerts");
        assert_eq!(c.group(), "pitwall-processor");
    }

    #[test]
    fn telemetry_topic_override_does_not_move_the_outputs() {
        // Reading tesla_V must not make us write into tesla_alerts, which
        // Tesla's own server uses for something else.
        let c = config(Some("tesla_V"));
        assert_eq!(c.telemetry_topic(), "tesla_V");
        assert_eq!(c.twins_topic(), "pitwall_twins");
        assert_eq!(c.alerts_topic(), "pitwall_alerts");
        assert_eq!(c.group(), "pitwall-processor");
    }

    #[test]
    fn transactional_id_belongs_to_the_partition_not_the_processor() {
        // Two different processors must compute the same identity for the
        // same partition. That is what lets the new owner lock the old one out.
        let mut a = config(None);
        a.processor_id = "processor-1".into();
        let mut b = config(None);
        b.processor_id = "processor-2".into();
        assert_eq!(a.transactional_id(3), "pitwall-processor-3");
        assert_eq!(a.transactional_id(3), b.transactional_id(3));
        assert_ne!(a.transactional_id(3), a.transactional_id(4));
    }

    // While one broker is down, the Kafka client reports "could not connect"
    // errors that it then recovers from by itself. A restore must not give up
    // because of those, or a dead broker would make processors restart in a loop.
    #[test]
    fn restore_carries_on_through_connection_errors() {
        for code in [
            RDKafkaErrorCode::BrokerTransportFailure,
            RDKafkaErrorCode::AllBrokersDown,
            RDKafkaErrorCode::Resolve,
            RDKafkaErrorCode::OperationTimedOut,
        ] {
            assert!(!restore_error_is_fatal(&KafkaError::MessageConsumption(code)), "{code:?} should not stop a restore");
            assert!(!restore_error_is_fatal(&KafkaError::Global(code)), "{code:?} should not stop a restore");
        }
    }

    #[test]
    fn restore_stops_for_real_errors() {
        assert!(restore_error_is_fatal(&KafkaError::MessageConsumptionFatal(RDKafkaErrorCode::Fatal)));
        assert!(restore_error_is_fatal(&KafkaError::MessageConsumption(RDKafkaErrorCode::UnknownTopicOrPartition)));
        assert!(restore_error_is_fatal(&KafkaError::MessageConsumption(RDKafkaErrorCode::OffsetOutOfRange)));
    }

    #[test]
    fn undecodable_telemetry_is_skipped() {
        // One bad record must never stop the partition: it is skipped, not fatal.
        assert!(matches!(decode_telemetry(Some(&[0xff, 0x00, 0x13])), Decoded::Skip));
        assert!(matches!(decode_telemetry(None), Decoded::Skip));
        assert!(matches!(decode_telemetry(Some(&[])), Decoded::Skip));
    }

    #[test]
    fn telemetry_without_vin_is_skipped() {
        assert!(matches!(decode_telemetry(Some(&encoded_payload("", 1_765_000_000))), Decoded::Skip));
    }

    #[test]
    fn valid_telemetry_decodes() {
        let bytes = encoded_payload("SIM00000000000001", 1_765_000_000);
        match decode_telemetry(Some(&bytes)) {
            Decoded::Reading(r) => {
                assert_eq!(r.vin, "SIM00000000000001");
                assert_eq!(r.created_ms, 1_765_000_000_000);
            }
            Decoded::Skip => panic!("a valid payload was skipped"),
        }
    }

    #[test]
    fn malformed_twin_record_is_ignored() {
        assert!(decode_twin_record(None).is_none());
        assert!(decode_twin_record(Some(b"")).is_none());
        assert!(decode_twin_record(Some(b"{not json")).is_none());
        assert!(decode_twin_record(Some(b"{\"vin\":\"only a vin\"}")).is_none());
    }

    #[test]
    fn valid_twin_record_decodes() {
        let mut t = Twin::new("SIM00000000000001", 2);
        t.applied = 7;
        t.last_created_ms = 1234;
        let json = serde_json::to_vec(&t).unwrap();
        assert_eq!(decode_twin_record(Some(&json)), Some(t));
    }
}
