//! Runs the cloud side locally: ingestion API + a background dispatcher loop.
//!
//! `E2C_ADDR` (default 127.0.0.1:8080) and `E2C_DATA_DIR` (default ./.data) configure it.

use std::sync::Arc;
use std::time::Duration;

use e2c::cloud_api::{AppState, router};
use e2c::dispatcher::{Dispatcher, DispatcherConfig};
use e2c::metrics::{Metrics, init_json_logging};

#[tokio::main]
async fn main() -> Result<(), e2c::BoxError> {
    init_json_logging();
    let addr = std::env::var("E2C_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".into());
    let data_dir = std::env::var("E2C_DATA_DIR").unwrap_or_else(|_| ".data".into());
    let state = AppState::open(&data_dir, Arc::new(Metrics::default()))?;

    let mut dispatcher =
        Dispatcher::new(state.store.clone(), state.storage.clone(), state.metrics.clone(), DispatcherConfig::default());
    std::thread::spawn(move || {
        loop {
            match dispatcher.run_once() {
                Ok(0) => std::thread::sleep(Duration::from_millis(200)),
                Ok(_) => {}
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
