//! Counters the processor keeps about itself, served over HTTP at /metrics in
//! the plain-text format Prometheus reads.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;

/// Upper edges (in milliseconds) of the delay histogram's buckets.
pub const DELAY_BUCKETS_MS: [u64; 11] = [5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000];

#[derive(Default)]
pub struct Metrics {
    pub events_applied: AtomicU64,
    pub duplicates: AtomicU64,
    pub skipped: AtomicU64,
    pub alerts: AtomicU64,
    pub restores: AtomicU64,
    pub commit_errors: AtomicU64,
    pub twins: AtomicI64,
    /// delay = time the processor applied an event minus the time the car
    /// created it. `delay_buckets[i]` counts delays <= DELAY_BUCKETS_MS[i].
    delay_buckets: [AtomicU64; 11],
    delay_count: AtomicU64,
    delay_sum_ms: AtomicU64,
}

impl Metrics {
    pub fn observe_delay_ms(&self, ms: u64) {
        for (i, edge) in DELAY_BUCKETS_MS.iter().enumerate() {
            if ms <= *edge {
                self.delay_buckets[i].fetch_add(1, Relaxed);
            }
        }
        self.delay_count.fetch_add(1, Relaxed);
        self.delay_sum_ms.fetch_add(ms, Relaxed);
    }

    /// Renders every metric as Prometheus text.
    pub fn render(&self) -> String {
        let mut out = String::new();
        let mut counter = |name: &str, help: &str, v: u64| {
            let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} counter\n{name} {v}");
        };
        counter("pitwall_processor_events_applied_total", "Telemetry events applied to a twin.", self.events_applied.load(Relaxed));
        counter("pitwall_processor_duplicates_total", "Events dropped because they were already applied.", self.duplicates.load(Relaxed));
        counter("pitwall_processor_skipped_total", "Records that could not be decoded.", self.skipped.load(Relaxed));
        counter("pitwall_processor_alerts_total", "Alerts raised.", self.alerts.load(Relaxed));
        counter("pitwall_processor_restores_total", "Partitions whose twins were reloaded from Kafka.", self.restores.load(Relaxed));
        counter("pitwall_processor_commit_errors_total", "Offset commits that failed.", self.commit_errors.load(Relaxed));

        let name = "pitwall_processor_twins";
        let _ = writeln!(out, "# HELP {name} Twins held in memory.\n# TYPE {name} gauge\n{name} {}", self.twins.load(Relaxed));

        let name = "pitwall_processor_delay_ms";
        let _ = writeln!(out, "# HELP {name} Milliseconds from a car creating an event to the processor applying it.\n# TYPE {name} histogram");
        for (i, edge) in DELAY_BUCKETS_MS.iter().enumerate() {
            let _ = writeln!(out, "{name}_bucket{{le=\"{edge}\"}} {}", self.delay_buckets[i].load(Relaxed));
        }
        let count = self.delay_count.load(Relaxed);
        let _ = writeln!(out, "{name}_bucket{{le=\"+Inf\"}} {count}");
        let _ = writeln!(out, "{name}_sum {}", self.delay_sum_ms.load(Relaxed));
        let _ = writeln!(out, "{name}_count {count}");
        out
    }
}

/// Starts a background thread that answers GET /metrics and GET /healthz.
pub fn serve(addr: &str, metrics: Arc<Metrics>) -> Result<(), String> {
    let server = tiny_http::Server::http(addr).map_err(|e| format!("metrics server on {addr}: {e}"))?;
    std::thread::spawn(move || {
        for request in server.incoming_requests() {
            let body = match request.url() {
                "/metrics" => metrics.render(),
                "/healthz" => "ok\n".to_string(),
                _ => {
                    let _ = request.respond(tiny_http::Response::empty(404));
                    continue;
                }
            };
            let _ = request.respond(tiny_http::Response::from_string(body));
        }
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delay_buckets_are_cumulative() {
        let m = Metrics::default();
        m.observe_delay_ms(3); // counts in every bucket
        m.observe_delay_ms(30); // counts from the 50ms bucket up
        m.observe_delay_ms(20_000); // larger than every bucket: only +Inf

        let text = m.render();
        assert!(text.contains("pitwall_processor_delay_ms_bucket{le=\"5\"} 1"), "{text}");
        assert!(text.contains("pitwall_processor_delay_ms_bucket{le=\"25\"} 1"), "{text}");
        assert!(text.contains("pitwall_processor_delay_ms_bucket{le=\"50\"} 2"), "{text}");
        assert!(text.contains("pitwall_processor_delay_ms_bucket{le=\"10000\"} 2"), "{text}");
        assert!(text.contains("pitwall_processor_delay_ms_bucket{le=\"+Inf\"} 3"), "{text}");
        assert!(text.contains("pitwall_processor_delay_ms_count 3"), "{text}");
        assert!(text.contains("pitwall_processor_delay_ms_sum 20033"), "{text}");
    }

    #[test]
    fn counters_are_rendered_by_name() {
        let m = Metrics::default();
        m.events_applied.fetch_add(7, Relaxed);
        m.duplicates.fetch_add(2, Relaxed);
        let text = m.render();
        assert!(text.contains("pitwall_processor_events_applied_total 7"), "{text}");
        assert!(text.contains("pitwall_processor_duplicates_total 2"), "{text}");
        assert!(text.contains("pitwall_processor_skipped_total 0"), "{text}");
    }
}
