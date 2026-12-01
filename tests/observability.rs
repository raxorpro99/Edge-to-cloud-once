//! Observability contract: metric names on /metrics and correlation fields in JSON logs.

mod common;

use std::io::Write;
use std::sync::{Arc, Mutex, OnceLock};

use common::*;

#[tokio::test]
async fn metrics_endpoint_exposes_the_contracted_series() {
    let cloud = Cloud::start().await;
    let net = cloud.network();
    net.script_posts(&[Fault::DropResponse]);
    let mut edge = cloud.agent("tenant-a", "store-001", net, FakeClock::new());
    for d in incident("store-001", "cam-1", "track-1", t0(), 30, "skip_scan") {
        edge.observe(d).unwrap();
    }
    edge.flush(true).unwrap();
    edge.drain(60.0).await.unwrap();

    let text = reqwest::get(format!("{}/metrics", cloud.base_url)).await.unwrap().text().await.unwrap();
    for line in [
        "# TYPE events_ingested_total counter",
        "events_ingested_total{tenant_id=\"tenant-a\"} 1",
        "events_deduplicated_total{tenant_id=\"tenant-a\"} 1",
        "edge_outbox_backlog{store_id=\"store-001\",tenant_id=\"tenant-a\"} 0",
        "upload_retries_total{store_id=\"store-001\",tenant_id=\"tenant-a\"} 1",
        "# TYPE dlq_messages_total counter",
        "# TYPE ingestion_latency_ms histogram",
        "ingestion_latency_ms_count 2",
    ] {
        assert!(text.contains(line), "missing {line:?} in:\n{text}");
    }
}

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().write(buf)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Process-wide capture. A thread-local subscriber is not enough: tracing caches callsite
/// interest globally, so parallel tests without a subscriber would silence ours.
fn captured_logs() -> &'static Captured {
    static CAPTURED: OnceLock<Captured> = OnceLock::new();
    CAPTURED.get_or_init(|| {
        let captured = Captured::default();
        let sink = captured.clone();
        let subscriber =
            tracing_subscriber::fmt().json().flatten_event(true).with_writer(move || sink.clone()).finish();
        tracing::subscriber::set_global_default(subscriber).expect("only this test installs a subscriber");
        captured
    })
}

#[tokio::test]
async fn logs_are_json_with_correlation_fields() {
    let captured = captured_logs();
    let cloud = Cloud::start().await;
    let net = cloud.network();
    net.script_posts(&[Fault::DropRequest]);
    let mut edge = cloud.agent("tenant-a", "store-001", net, FakeClock::new());
    for d in incident("store-001", "cam-1", "track-1", t0(), 30, "skip_scan") {
        edge.observe(d).unwrap();
    }
    let id = edge.flush(true).unwrap()[0].to_string();
    edge.drain(60.0).await.unwrap();

    let raw = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    let lines: Vec<serde_json::Value> =
        raw.lines().map(|l| serde_json::from_str(l).expect("every line is JSON")).collect();
    let find = |msg: &str| {
        lines
            .iter()
            .find(|l| l["message"] == msg && l["event_id"] == id)
            .unwrap_or_else(|| panic!("no {msg:?} in {raw}"))
    };

    let retry = find("delivery failed, will retry");
    assert_eq!(retry["tenant_id"], "tenant-a");
    assert_eq!(retry["store_id"], "store-001");
    assert_eq!(retry["event_id"], id);
    assert_eq!(retry["attempt"], 1);

    let ingested = find("event ingested");
    assert_eq!(ingested["event_id"], id);
    assert_eq!(ingested["attempt"], 2, "cloud logs carry the edge's delivery attempt");
}
