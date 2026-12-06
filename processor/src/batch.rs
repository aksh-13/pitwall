//! A batch is everything the processor has worked out but not yet written to
//! Kafka: alerts to announce, twins that changed, and how far it has read.
//!
//! The processor collects a batch for about a second and then writes it out
//! in one go. Writing once per batch instead of once per message is much
//! cheaper, and it means only the newest version of each twin is written.

use std::collections::HashMap;

use crate::twin::{Alert, Twin};

#[derive(Default)]
pub struct Batch {
    /// Alerts in the order they were raised, with the partition they belong to.
    alerts: Vec<(i32, Alert)>,
    /// The newest version of each twin that changed, by VIN.
    twins: HashMap<String, Twin>,
    /// For each partition, the offset to resume from: last one handled, plus one.
    next: HashMap<i32, i64>,
}

impl Batch {
    pub fn new() -> Batch {
        Batch::default()
    }

    /// Notes that the message at (partition, offset) has been handled.
    /// `twin` is `None` when the message changed nothing (a duplicate, or a
    /// record that could not be decoded): then only the offset moves forward.
    pub fn record(&mut self, partition: i32, offset: i64, twin: Option<&Twin>, alerts: Vec<Alert>) {
        self.next.insert(partition, offset + 1);
        if let Some(t) = twin {
            self.twins.insert(t.vin.clone(), t.clone());
        }
        self.alerts.extend(alerts.into_iter().map(|a| (partition, a)));
    }

    pub fn alerts(&self) -> Vec<(i32, Alert)> {
        self.alerts.clone()
    }

    pub fn dirty_twins(&self) -> Vec<Twin> {
        self.twins.values().cloned().collect()
    }

    pub fn next_offsets(&self) -> Vec<(i32, i64)> {
        self.next.iter().map(|(p, o)| (*p, *o)).collect()
    }

    /// The partitions that have something to commit, in order.
    pub fn partitions(&self) -> Vec<i32> {
        let mut parts: Vec<i32> = self.next.keys().copied().collect();
        parts.sort_unstable();
        parts
    }

    /// One partition's alerts, in the order they were raised.
    pub fn alerts_for(&self, partition: i32) -> Vec<Alert> {
        self.alerts.iter().filter(|(p, _)| *p == partition).map(|(_, a)| a.clone()).collect()
    }

    /// The newest version of each twin that changed in one partition.
    pub fn twins_for(&self, partition: i32) -> Vec<Twin> {
        self.twins.values().filter(|t| t.partition == partition).cloned().collect()
    }

    /// Where to resume reading one partition, if it has anything to commit.
    pub fn next_offset(&self, partition: i32) -> Option<i64> {
        self.next.get(&partition).copied()
    }

    /// Forgets everything belonging to partitions this processor no longer
    /// owns. Their unwritten work is thrown away on purpose: whoever owns the
    /// partition next will redo it from the last committed offset.
    pub fn discard_partitions(&mut self, parts: &[i32]) {
        self.alerts.retain(|(p, _)| !parts.contains(p));
        self.twins.retain(|_, t| !parts.contains(&t.partition));
        self.next.retain(|p, _| !parts.contains(p));
    }

    /// True when there is nothing to write and nothing to commit.
    pub fn is_empty(&self) -> bool {
        self.next.is_empty()
    }

    pub fn clear(&mut self) {
        self.alerts.clear();
        self.twins.clear();
        self.next.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::twin::{Alert, Twin};

    fn twin(vin: &str, partition: i32, applied: u64) -> Twin {
        let mut t = Twin::new(vin, partition);
        t.applied = applied;
        t
    }
    fn alert(vin: &str, ms: i64) -> Alert {
        Alert { id: format!("{vin}:overheat:{ms}"), vin: vin.into(), rule: "overheat".into(), created_ms: ms, value: 61.0 }
    }

    #[test]
    fn dirty_twins_keeps_only_latest_per_vin() {
        let mut b = Batch::new();
        b.record(0, 5, Some(&twin("A", 0, 1)), vec![]);
        b.record(0, 6, Some(&twin("A", 0, 2)), vec![]);
        b.record(0, 7, Some(&twin("A", 0, 3)), vec![]);

        let dirty = b.dirty_twins();
        assert_eq!(dirty.len(), 1);
        assert_eq!(dirty[0].applied, 3, "only the newest version of a twin is worth writing");
    }

    #[test]
    fn alerts_keep_order_and_partition() {
        let mut b = Batch::new();
        b.record(2, 1, Some(&twin("A", 2, 1)), vec![alert("A", 100)]);
        b.record(4, 1, Some(&twin("B", 4, 1)), vec![alert("B", 200), alert("B", 300)]);

        let got: Vec<(i32, i64)> = b.alerts().iter().map(|(p, a)| (*p, a.created_ms)).collect();
        assert_eq!(got, vec![(2, 100), (4, 200), (4, 300)]);
    }

    #[test]
    fn next_offsets_is_last_plus_one_per_partition() {
        let mut b = Batch::new();
        for off in [5, 6, 9] {
            b.record(0, off, Some(&twin("A", 0, 1)), vec![]);
        }
        b.record(3, 2, Some(&twin("B", 3, 1)), vec![]);

        let mut next = b.next_offsets();
        next.sort();
        assert_eq!(next, vec![(0, 10), (3, 3)]);
    }

    #[test]
    fn duplicate_only_moves_offset() {
        let mut b = Batch::new();
        assert!(b.is_empty());
        b.record(1, 7, None, vec![]);

        assert!(b.dirty_twins().is_empty());
        assert!(b.alerts().is_empty());
        assert_eq!(b.next_offsets(), vec![(1, 8)]);
        assert!(!b.is_empty(), "the offset still has to be committed");
    }

    #[test]
    fn discard_drops_everything_for_partition() {
        let mut b = Batch::new();
        b.record(0, 5, Some(&twin("A", 0, 1)), vec![alert("A", 100)]);
        b.record(1, 9, Some(&twin("B", 1, 1)), vec![alert("B", 200)]);

        b.discard_partitions(&[0]);

        let dirty = b.dirty_twins();
        assert_eq!(dirty.len(), 1);
        assert_eq!(dirty[0].vin, "B");
        let alerts = b.alerts();
        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].1.vin, "B");
        assert_eq!(b.next_offsets(), vec![(1, 10)]);
    }

    // Each partition is committed in its own transaction, so the batch must be
    // able to hand out one partition's work at a time.
    #[test]
    fn per_partition_views_only_show_that_partition() {
        let mut b = Batch::new();
        b.record(1, 9, Some(&twin("B", 1, 1)), vec![alert("B", 200)]);
        b.record(0, 5, Some(&twin("A", 0, 1)), vec![alert("A", 100)]);

        assert_eq!(b.partitions(), vec![0, 1], "sorted, one entry per partition");
        let twins = b.twins_for(0);
        assert_eq!(twins.len(), 1);
        assert_eq!(twins[0].vin, "A");
        let alerts = b.alerts_for(1);
        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].vin, "B");
        assert_eq!(b.next_offset(0), Some(6));
        assert_eq!(b.next_offset(7), None);
    }

    #[test]
    fn partition_with_only_duplicates_is_still_listed() {
        let mut b = Batch::new();
        b.record(2, 3, None, vec![]);

        assert_eq!(b.partitions(), vec![2], "its offset still has to be committed");
        assert!(b.twins_for(2).is_empty());
        assert!(b.alerts_for(2).is_empty());
        assert_eq!(b.next_offset(2), Some(4));
    }

    #[test]
    fn clear_empties() {
        let mut b = Batch::new();
        b.record(0, 5, Some(&twin("A", 0, 1)), vec![alert("A", 100)]);
        b.clear();
        assert!(b.is_empty());
        assert!(b.dirty_twins().is_empty());
        assert!(b.alerts().is_empty());
        assert!(b.next_offsets().is_empty());
    }
}
