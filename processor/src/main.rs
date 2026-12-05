//! Pitwall processor: reads car telemetry from Kafka and keeps a live
//! "digital twin" (latest known state) for every car. See `kafka.rs` for the
//! main loop and `twin.rs` for the rules.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use processor::kafka::{Config, Processor};
use processor::metrics::{self, Metrics};

fn env(key: &str, default: &str) -> String {
    match std::env::var(key) {
        Ok(v) if !v.is_empty() => v,
        _ => default.to_string(),
    }
}

fn main() {
    let cfg = Config {
        brokers: env("KAFKA_BROKERS", "localhost:9092"),
        namespace: env("PITWALL_NS", "pitwall"),
        telemetry_topic: Some(env("PITWALL_TELEMETRY_TOPIC", "")).filter(|t| !t.is_empty()),
        // Docker sets HOSTNAME to the container's ID, which is unique per container.
        processor_id: env("PROCESSOR_ID", &env("HOSTNAME", "processor")),
        flush_interval: Duration::from_millis(env("FLUSH_INTERVAL_MS", "1000").parse().unwrap_or(1000)),
    };
    let metrics_addr = env("METRICS_ADDR", "0.0.0.0:9100");

    // SIGTERM (docker stop) and SIGINT (Ctrl-C) flip this flag, and the main
    // loop finishes its current step, writes out its batch and exits.
    let stop = Arc::new(AtomicBool::new(false));
    for signal in [signal_hook::consts::SIGTERM, signal_hook::consts::SIGINT] {
        signal_hook::flag::register(signal, stop.clone()).expect("registering signal handler");
    }

    let metrics = Arc::new(Metrics::default());
    if let Err(e) = metrics::serve(&metrics_addr, metrics.clone()) {
        eprintln!("fatal: {e}");
        std::process::exit(1);
    }

    let result = Processor::new(cfg, metrics).and_then(|mut p| p.run(&stop));
    if let Err(e) = result {
        // Exit with an error. Docker restarts the container, and the new
        // process rebuilds everything it needs from Kafka.
        eprintln!("fatal: {e}");
        std::process::exit(1);
    }
}
