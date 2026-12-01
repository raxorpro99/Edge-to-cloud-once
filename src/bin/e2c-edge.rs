//! Edge agent run loop with a synthetic camera, for local demos against `e2c-cloud`.
//!
//! Every few seconds it emits one incident (30-60 frames of one track), then keeps calling
//! `process_due`, which closes idle bundles, delivers, retries and sends heartbeats. Kill it
//! at any time and start it again: open bundles and the outbox are recovered from disk.
//!
//! Environment:
//! * `E2C_CLOUD_URL` (default http://127.0.0.1:8080)
//! * `E2C_DATA_DIR` (default ./.data): the clip "object store" is `<dir>/objects`, shared with
//!   the cloud process as a stand-in for presigned uploads
//! * `E2C_TENANT` / `E2C_STORE` (default tenant-a / store-001), `E2C_TOKEN` (optional)
//! * `E2C_INCIDENTS` (default 10): how many incidents to generate before only draining

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use e2c::contracts::RawDetection;
use e2c::edge_agent::{Clock, EdgeAgent, EdgeConfig, HttpTransport, SystemClock};
use e2c::metrics::{Metrics, init_json_logging};
use e2c::object_storage::ObjectStorage;

#[tokio::main]
async fn main() -> Result<(), e2c::BoxError> {
    init_json_logging();
    let env = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.into());
    let (tenant, store) = (env("E2C_TENANT", "tenant-a"), env("E2C_STORE", "store-001"));
    let data_dir = std::path::PathBuf::from(env("E2C_DATA_DIR", ".data"));
    let incidents: u32 = env("E2C_INCIDENTS", "10").parse()?;

    let mut transport = HttpTransport::new(
        env("E2C_CLOUD_URL", "http://127.0.0.1:8080"),
        ObjectStorage::new(data_dir.join("objects"))?,
    );
    if let Ok(token) = std::env::var("E2C_TOKEN") {
        transport = transport.with_token(token);
    }
    let cfg = EdgeConfig::new(&tenant, &store, data_dir.join("edge").join(&tenant).join(&store));
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let mut agent = EdgeAgent::open(cfg, transport, Arc::new(Metrics::default()), clock.clone())?;
    tracing::info!(tenant_id = %tenant, store_id = %store, backlog = agent.backlog()?, "edge agent started");

    let mut emitted = 0;
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    loop {
        tick.tick().await;
        if emitted < incidents && tick_should_emit(emitted) {
            let frames = 30 + (emitted * 7) % 31; // 30 to 60 frames
            let start = Utc::now();
            for i in 0..frames {
                agent.observe(RawDetection {
                    store_id: store.clone(),
                    camera_id: format!("cam-{}", emitted % 3),
                    track_id: format!("track-{}-{emitted}", std::process::id()),
                    ts: start + chrono::Duration::milliseconds(i64::from(i) * 33),
                    label: if emitted % 2 == 0 { "skip_scan".into() } else { "shoplifting".into() },
                    confidence: 0.7 + f64::from(i % 30) / 100.0,
                    frame_ref: format!("frame-{i:04}"),
                })?;
            }
            emitted += 1;
        }
        agent.process_due().await?;
        if emitted == incidents && agent.backlog()? == 0 && agent.flush(false)?.is_empty() {
            // Nothing left open or pending: wait one window for idle bundles, then exit.
            clock.sleep(6.0).await;
            agent.process_due().await?;
            if agent.backlog()? == 0 {
                tracing::info!(incidents = emitted, "all incidents delivered, exiting");
                return Ok(());
            }
        }
    }
}

/// One incident every 2 seconds (every 4th tick).
fn tick_should_emit(emitted: u32) -> bool {
    static TICKS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let t = TICKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    t % 4 == 0 || emitted == 0
}
