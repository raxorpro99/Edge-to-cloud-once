//! Runs the cloud side locally: ingestion API + a background dispatcher loop + retention.
//!
//! Environment:
//! * `E2C_ADDR` (default 127.0.0.1:8080), `E2C_DATA_DIR` (default ./.data)
//! * `E2C_TENANT_TOKENS` e.g. `tokA=tenant-a,tokB=tenant-b` enables bearer-token auth
//! * `E2C_EVENT_RETENTION_DAYS` (default 30): how long the dedup ledger remembers an event_id

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use e2c::cloud_api::{AppState, router};
use e2c::dispatcher::{Dispatcher, DispatcherConfig};
use e2c::metrics::{Metrics, init_json_logging};

#[tokio::main]
async fn main() -> Result<(), e2c::BoxError> {
    init_json_logging();
    let env = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.into());
    let addr = env("E2C_ADDR", "127.0.0.1:8080");
    let data_dir = env("E2C_DATA_DIR", ".data");
    let retention_days: i64 = env("E2C_EVENT_RETENTION_DAYS", "30").parse()?;

    let mut state = AppState::open(&data_dir, Arc::new(Metrics::default()))?;
    if let Ok(spec) = std::env::var("E2C_TENANT_TOKENS") {
        let tokens: HashMap<String, String> = spec
            .split(',')
            .filter_map(|p| p.split_once('='))
            .map(|(t, n)| (t.trim().into(), n.trim().into()))
            .collect();
        tracing::info!(tenants = tokens.len(), "bearer-token auth enabled");
        state = state.with_tokens(tokens);
    }

    let mut dispatcher =
        Dispatcher::new(state.store.clone(), state.storage.clone(), state.metrics.clone(), DispatcherConfig::default());
    let store = state.store.clone();
    std::thread::spawn(move || {
        let mut backoff = Duration::from_millis(200);
        let mut last_prune = Instant::now() - Duration::from_secs(3600);
        loop {
            if last_prune.elapsed() >= Duration::from_secs(3600) {
                let now = chrono::Utc::now();
                match store.prune(now - chrono::Duration::days(1), now - chrono::Duration::days(retention_days)) {
                    Ok((o, e)) => tracing::info!(outbox_rows = o, events = e, "retention pass"),
                    Err(e) => tracing::error!(error = %e, "retention pass failed"),
                }
                last_prune = Instant::now();
            }
            match dispatcher.run_once() {
                Ok(_) if dispatcher.paused.is_some() => {
                    std::thread::sleep(backoff); // dependency outage: back off, spend no attempts
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                }
                Ok(0) => std::thread::sleep(Duration::from_millis(200)),
                Ok(_) => backoff = Duration::from_millis(200),
                Err(e) => {
                    tracing::error!(error = %e, "dispatcher round failed");
                    std::thread::sleep(Duration::from_secs(1));
                }
            }
        }
    });

    let listener = tokio::net::TcpListener::bind(&addr).await?;
    tracing::info!(addr = %addr, data_dir = %data_dir, "cloud api listening");
    axum::serve(listener, router(state)).await?;
    Ok(())
}
