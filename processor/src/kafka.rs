//! Everything that touches Kafka.
//!
//! The processor's life, in one loop:
//!
//! 1. Ask Kafka for the next telemetry message.
//! 2. If Kafka changed which partitions we own, deal with that first.
//! 3. Apply the message to the car's twin (see `twin.rs`).
//! 4. About once a second, write out the batch: alerts, then twins, then
//!    commit how far we have read. The order is what makes a crash safe.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use prost::Message as _;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{DeliveryResult, Message};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer, ProducerContext};
use rdkafka::{ClientConfig, ClientContext, Offset, TopicPartitionList};

use crate::batch::Batch;
use crate::metrics::Metrics;
use crate::pb;
use crate::twin::{reading_from_payload, Applied, Reading, Twin};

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
    /// How often the batch is written out.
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

/// Counts writes Kafka refused, so a flush can tell whether everything it
/// sent was really stored.
struct ProducerCtx {
    failed: Arc<AtomicU64>,
}

impl ClientContext for ProducerCtx {}

impl ProducerContext for ProducerCtx {
    type DeliveryOpaque = ();
    fn delivery(&self, result: &DeliveryResult<'_>, _: ()) {
        if result.is_err() {
            self.failed.fetch_add(1, Relaxed);
        }
    }
}

// ---------------------------------------------------------------------------
// The processor
// ---------------------------------------------------------------------------

pub struct Processor {
    cfg: Config,
    consumer: BaseConsumer<ConsumerCtx>,
    producer: BaseProducer<ProducerCtx>,
    events: Arc<Mutex<VecDeque<RebalanceEvent>>>,
    failed_writes: Arc<AtomicU64>,
    /// Twins for the partitions we currently own: partition, then VIN.
    /// A partition is in this map only after its twins have been restored.
    twins: HashMap<i32, HashMap<String, Twin>>,
    batch: Batch,
    metrics: Arc<Metrics>,
    last_flush: Instant,
    commit_failures_in_a_row: u32,
}

impl Processor {
    pub fn new(cfg: Config, metrics: Arc<Metrics>) -> Result<Processor, String> {
        let events = Arc::new(Mutex::new(VecDeque::new()));
        let consumer: BaseConsumer<ConsumerCtx> = ClientConfig::new()
            .set("bootstrap.servers", &cfg.brokers)
            .set("group.id", cfg.group())
            .set("client.id", &cfg.processor_id)
            // We decide when progress is saved (after the batch is written),
            // so Kafka must not save it for us on a timer.
            .set("enable.auto.commit", "false")
            // A brand-new group starts from the oldest message, not the newest.
            .set("auto.offset.reset", "earliest")
            // If this processor goes silent for 10s, Kafka gives its
            // partitions to another one.
            .set("session.timeout.ms", "10000")
            .set("heartbeat.interval.ms", "3000")
            .create_with_context(ConsumerCtx { events: events.clone() })
            .map_err(|e| format!("creating consumer: {e}"))?;

        let failed_writes = Arc::new(AtomicU64::new(0));
        let producer: BaseProducer<ProducerCtx> = ClientConfig::new()
            .set("bootstrap.servers", &cfg.brokers)
            .set("client.id", &cfg.processor_id)
            // Retries can never store a record twice or out of order.
            .set("enable.idempotence", "true")
            .set("acks", "all")
            .set("linger.ms", "5")
            .set("message.timeout.ms", "30000")
            .create_with_context(ProducerCtx { failed: failed_writes.clone() })
            .map_err(|e| format!("creating producer: {e}"))?;

        consumer
            .subscribe(&[&cfg.telemetry_topic()])
            .map_err(|e| format!("subscribing to {}: {e}", cfg.telemetry_topic()))?;

        Ok(Processor {
            cfg,
            consumer,
            producer,
            events,
            failed_writes,
            twins: HashMap::new(),
            batch: Batch::new(),
            metrics,
            last_flush: Instant::now(),
            commit_failures_in_a_row: 0,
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
        // Asked to stop: write out what we have so the next start has less to redo.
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
                    // Throw away unwritten work for these partitions. Nothing
                    // is lost: their offsets were not committed, so the next
                    // owner starts from the last commit and redoes it.
                    self.batch.discard_partitions(&parts);
                    for p in &parts {
                        if let Some(cars) = self.twins.remove(p) {
                            self.metrics.twins.fetch_sub(cars.len() as i64, Relaxed);
                        }
                    }
                    eprintln!("[{}] lost partitions {parts:?}", self.cfg.processor_id);
                }
                Some(RebalanceEvent::Assigned(parts)) => {
                    let started = Instant::now();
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

    /// Rebuilds the twins for some partitions by reading the twins topic from
    /// the start. The topic holds every version ever written, in order, so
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
            .set("enable.partition.eof", "false")
            .create()
            .map_err(|e| format!("creating restore consumer: {e}"))?;

        // For each partition, note where its log ends right now. Reading up
        // to that point is enough: nobody else writes twins for a partition
        // we own.
        let mut ends: HashMap<i32, i64> = HashMap::new();
        let mut tpl = TopicPartitionList::new();
        for p in parts {
            let (low, high) = reader
                .fetch_watermarks(&topic, *p, Duration::from_secs(10))
                .map_err(|e| format!("reading end of {topic}[{p}]: {e}"))?;
            if high > low {
                ends.insert(*p, high);
                tpl.add_partition_offset(&topic, *p, Offset::Beginning)
                    .map_err(|e| format!("restore assignment: {e}"))?;
            }
        }
        if ends.is_empty() {
            return Ok(out); // nothing has ever been written for these partitions
        }
        reader.assign(&tpl).map_err(|e| format!("restore assign: {e}"))?;

        let mut quiet_since = Instant::now();
        while !ends.is_empty() {
            match reader.poll(Duration::from_millis(500)) {
                Some(Ok(m)) => {
                    quiet_since = Instant::now();
                    let p = m.partition();
                    if let Some(twin) = decode_twin_record(m.payload()) {
                        if let Some(cars) = out.get_mut(&p) {
                            cars.insert(twin.vin.clone(), twin);
                        }
                    }
                    if ends.get(&p).is_some_and(|end| m.offset() + 1 >= *end) {
                        ends.remove(&p);
                    }
                }
                Some(Err(e)) => return Err(format!("restoring twins: {e}")),
                None => {
                    if quiet_since.elapsed() > Duration::from_secs(30) {
                        return Err(format!("restore stalled; partitions not finished: {:?}", ends.keys()));
                    }
                }
            }
        }
        Ok(out)
    }

    /// Writes the batch out. THE ORDER MATTERS:
    ///
    /// 1. alerts, and wait until Kafka has them;
    /// 2. twins, and wait until Kafka has them;
    /// 3. commit the offsets.
    ///
    /// A twin remembers "this alert was already raised". If the twin reached
    /// Kafka before its alert and we crashed in between, the restored twin
    /// would say "already raised" and the alert would never be sent. So the
    /// alert goes first.
    ///
    /// Committing last means a crash can only make us redo work, never skip
    /// it. Redone messages are recognised as duplicates by their timestamp.
    fn flush(&mut self) -> Result<(), String> {
        if self.batch.is_empty() {
            return Ok(());
        }

        let alerts_topic = self.cfg.alerts_topic();
        for (partition, alert) in self.batch.alerts() {
            let json = serde_json::to_vec(&alert).map_err(|e| e.to_string())?;
            self.send(&alerts_topic, partition, &alert.vin, &json)?;
        }
        self.wait_for_writes("alerts")?;

        let twins_topic = self.cfg.twins_topic();
        for twin in self.batch.dirty_twins() {
            let json = serde_json::to_vec(&twin).map_err(|e| e.to_string())?;
            // Same partition number as the telemetry came from, chosen
            // explicitly. That way restore knows exactly where to look.
            self.send(&twins_topic, twin.partition, &twin.vin, &json)?;
        }
        self.wait_for_writes("twins")?;

        let mut offsets = TopicPartitionList::new();
        let telemetry_topic = self.cfg.telemetry_topic();
        for (partition, next) in self.batch.next_offsets() {
            offsets
                .add_partition_offset(&telemetry_topic, partition, Offset::Offset(next))
                .map_err(|e| format!("building commit: {e}"))?;
        }
        match self.consumer.commit(&offsets, CommitMode::Sync) {
            Ok(()) => {
                self.commit_failures_in_a_row = 0;
                self.batch.clear();
            }
            Err(e) => {
                // Usually this means a rebalance is under way. Everything is
                // already written, so nothing is lost: keep the batch and try
                // again next time. If the partitions are being taken away,
                // the batch is discarded and the new owner redoes the work.
                self.metrics.commit_errors.fetch_add(1, Relaxed);
                self.commit_failures_in_a_row += 1;
                eprintln!("[{}] commit failed (will retry): {e}", self.cfg.processor_id);
                if self.commit_failures_in_a_row >= 10 {
                    return Err(format!("commit failed 10 times in a row: {e}"));
                }
            }
        }
        Ok(())
    }

    /// Queues one record for sending to an exact partition.
    fn send(&self, topic: &str, partition: i32, key: &str, payload: &[u8]) -> Result<(), String> {
        let mut record = BaseRecord::to(topic).partition(partition).key(key).payload(payload);
        loop {
            match self.producer.send(record) {
                Ok(()) => return Ok(()),
                // The client's outgoing queue is full: let it send some, then retry.
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), r)) => {
                    self.producer.poll(Duration::from_millis(50));
                    record = r;
                }
                Err((e, _)) => return Err(format!("sending to {topic}: {e}")),
            }
        }
    }

    /// Blocks until Kafka has confirmed everything queued so far.
    fn wait_for_writes(&self, what: &str) -> Result<(), String> {
        self.producer
            .flush(Duration::from_secs(60))
            .map_err(|e| format!("writing {what}: {e}"))?;
        let failed = self.failed_writes.swap(0, Relaxed);
        if failed > 0 {
            return Err(format!("{failed} {what} records were not stored by Kafka"));
        }
        Ok(())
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
