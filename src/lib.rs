//! Reliable edge-to-cloud delivery of video-derived AI incidents.
//!
//! At-least-once transport (edge outbox + retries) combined with idempotent ingestion
//! (`UNIQUE(tenant_id, event_id)` + transactional outbox) gives an exactly-once effect in
//! the human investigator queue.

pub mod cloud_api;
pub mod contracts;
pub mod db;
pub mod dispatcher;
pub mod edge_agent;
pub mod metrics;
pub mod object_storage;

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;
