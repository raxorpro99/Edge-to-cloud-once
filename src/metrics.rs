//! Prometheus text-format metrics and structured JSON logging.
//!
//! In production these map 1:1 onto OpenTelemetry instruments exported to Prometheus.
//! The metric names and labels below are the contract the dashboards and alerts rely on.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Mutex;

type Labels = Vec<(String, String)>;

fn key(labels: &[(&str, &str)]) -> Labels {
    let mut k: Labels = labels.iter().map(|(a, b)| ((*a).to_owned(), (*b).to_owned())).collect();
    k.sort();
    k
}

fn sample(out: &mut String, name: &str, labels: &Labels, value: f64) {
    let rendered: Vec<String> = labels.iter().map(|(k, v)| format!("{k}=\"{v}\"")).collect();
    if rendered.is_empty() {
        let _ = writeln!(out, "{name} {value}");
    } else {
        let _ = writeln!(out, "{name}{{{}}} {value}", rendered.join(","));
    }
}

/// A labelled series family. Counters only go up; gauges are set.
pub struct Family {
    name: &'static str,
    help: &'static str,
    kind: &'static str,
    values: Mutex<BTreeMap<Labels, f64>>,
}

impl Family {
    fn new(name: &'static str, kind: &'static str, help: &'static str) -> Self {
        Self { name, help, kind, values: Mutex::default() }
    }

    pub fn inc(&self, labels: &[(&str, &str)]) {
        *self.values.lock().unwrap().entry(key(labels)).or_default() += 1.0;
    }

    pub fn set(&self, value: f64, labels: &[(&str, &str)]) {
        self.values.lock().unwrap().insert(key(labels), value);
    }

    pub fn value(&self, labels: &[(&str, &str)]) -> f64 {
        self.values.lock().unwrap().get(&key(labels)).copied().unwrap_or(0.0)
    }

    pub fn total(&self) -> f64 {
        self.values.lock().unwrap().values().sum()
    }

    fn render(&self, out: &mut String) {
        let _ = writeln!(out, "# HELP {} {}\n# TYPE {} {}", self.name, self.help, self.name, self.kind);
        let values = self.values.lock().unwrap();
        if values.is_empty() {
            sample(out, self.name, &Vec::new(), 0.0);
        }
        for (labels, v) in values.iter() {
            sample(out, self.name, labels, *v);
        }
    }
}

pub struct Histogram {
    name: &'static str,
    help: &'static str,
    buckets: &'static [f64],
    state: Mutex<(Vec<u64>, u64, f64)>, // per-bucket counts, count, sum
}

impl Histogram {
    pub fn observe(&self, v: f64) {
        let mut s = self.state.lock().unwrap();
        for (i, upper) in self.buckets.iter().enumerate() {
            if v <= *upper {
                s.0[i] += 1;
            }
        }
        s.1 += 1;
        s.2 += v;
    }

    pub fn count(&self) -> u64 {
        self.state.lock().unwrap().1
    }

    fn render(&self, out: &mut String) {
        let s = self.state.lock().unwrap();
        let _ = writeln!(out, "# HELP {} {}\n# TYPE {} histogram", self.name, self.help, self.name);
        for (upper, c) in self.buckets.iter().zip(&s.0) {
            let _ = writeln!(out, "{}_bucket{{le=\"{upper}\"}} {c}", self.name);
        }
        let _ = writeln!(out, "{}_bucket{{le=\"+Inf\"}} {}", self.name, s.1);
        let _ = writeln!(out, "{}_sum {}\n{}_count {}", self.name, s.2, self.name, s.1);
    }
}

pub struct Metrics {
    pub events_ingested_total: Family,
    pub events_deduplicated_total: Family,
    pub edge_outbox_backlog: Family,
    pub upload_retries_total: Family,
    pub edge_rejected_total: Family,
    pub dlq_messages_total: Family,
    pub semantic_duplicates_total: Family,
    pub ingestion_latency_ms: Histogram,
}

impl Default for Metrics {
    fn default() -> Self {
        const BUCKETS: &[f64] = &[1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0];
        Self {
            events_ingested_total: Family::new(
                "events_ingested_total",
                "counter",
                "New events committed by the cloud API.",
            ),
            events_deduplicated_total: Family::new(
                "events_deduplicated_total",
                "counter",
                "Ingest requests that hit an existing (tenant_id, event_id) and replayed the original receipt.",
            ),
            edge_outbox_backlog: Family::new(
                "edge_outbox_backlog",
                "gauge",
                "Bundles on an edge device not yet ACKED.",
            ),
            upload_retries_total: Family::new(
                "upload_retries_total",
                "counter",
                "Failed edge delivery attempts scheduled for retry.",
            ),
            edge_rejected_total: Family::new(
                "edge_rejected_total",
                "counter",
                "Bundles quarantined on the edge after a non-retryable 4xx (e.g. schema drift).",
            ),
            dlq_messages_total: Family::new(
                "dlq_messages_total",
                "counter",
                "Poison pills moved to the dead letter queue.",
            ),
            semantic_duplicates_total: Family::new(
                "semantic_duplicates_total",
                "counter",
                "Queue items overlapping another item's store/camera/track/time window under a different event_id.",
            ),
            ingestion_latency_ms: Histogram {
                name: "ingestion_latency_ms",
                help: "Server-side POST /v1/events latency in milliseconds.",
                buckets: BUCKETS,
                state: Mutex::new((vec![0; BUCKETS.len()], 0, 0.0)),
            },
        }
    }
}

impl Metrics {
    pub fn render(&self) -> String {
        let mut out = String::new();
        for f in [
            &self.events_ingested_total,
            &self.events_deduplicated_total,
            &self.edge_outbox_backlog,
            &self.upload_retries_total,
            &self.edge_rejected_total,
            &self.dlq_messages_total,
            &self.semantic_duplicates_total,
        ] {
            f.render(&mut out);
        }
        self.ingestion_latency_ms.render(&mut out);
        out
    }
}

/// One JSON object per line. Correlation fields (`tenant_id`, `store_id`, `event_id`,
/// `attempt`) are emitted as top-level keys by every log call site.
pub fn init_json_logging() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    let _ = tracing_subscriber::fmt().json().flatten_event(true).with_env_filter(filter).try_init();
}
