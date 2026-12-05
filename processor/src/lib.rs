//! Pitwall processor library.
//!
//! - `pb`: the telemetry message format.
//! - `twin`: the per-car state and the alert rules. Pure logic, no Kafka.
//! - `batch`: what has been processed but not yet written to Kafka. Pure logic.
//! - `kafka`: reading telemetry, restoring twins, writing results, committing.
//! - `metrics`: counters, served at /metrics.

pub mod batch;
pub mod kafka;
pub mod metrics;
pub mod pb;
pub mod twin;
