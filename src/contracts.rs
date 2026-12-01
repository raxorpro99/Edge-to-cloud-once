//! Versioned wire contracts shared by the edge agent, cloud API and dispatcher.
//!
//! Evolution rule: the major version must match exactly and minor versions are additive.
//! Readers ignore unknown fields (tolerant reader), so a `1.1` producer still talks to a
//! `1.0` consumer, while a `2.x` payload is rejected with 422 instead of half-understood.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const SCHEMA_VERSION: &str = "1.0";

#[derive(Debug, thiserror::Error, PartialEq)]
#[error("invalid `{field}`: {reason}")]
pub struct ContractError {
    pub field: &'static str,
    pub reason: String,
}

pub trait Validate {
    fn validate(&self) -> Result<(), ContractError>;
}

fn fail(field: &'static str, reason: impl Into<String>) -> Result<(), ContractError> {
    Err(ContractError { field, reason: reason.into() })
}

fn check_version(v: &str) -> Result<(), ContractError> {
    match v.split_once('.') {
        Some(("1", minor)) if !minor.is_empty() && minor.bytes().all(|b| b.is_ascii_digit()) => Ok(()),
        _ => fail("schema_version", format!("unsupported version {v:?}, expected 1.x")),
    }
}

/// Ids end up in object keys and metric labels: bounded, no slashes, no leading dot.
pub fn check_id(field: &'static str, v: &str) -> Result<(), ContractError> {
    let ok = (1..=64).contains(&v.len())
        && v.starts_with(|c: char| c.is_ascii_alphanumeric())
        && v.chars().all(|c| c.is_ascii_alphanumeric() || "_.:-".contains(c));
    if ok { Ok(()) } else { fail(field, format!("{v:?} is not a valid id")) }
}

fn check_unit(field: &'static str, v: f64) -> Result<(), ContractError> {
    if (0.0..=1.0).contains(&v) { Ok(()) } else { fail(field, "must be within [0, 1]") }
}

/// One per-frame detection emitted by the on-prem CV model.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RawDetection {
    pub store_id: String,
    pub camera_id: String,
    pub track_id: String,
    pub ts: DateTime<Utc>,
    pub label: String,
    pub confidence: f64,
    pub frame_ref: String,
}

/// 30-60 frames collapsed into one incident. `event_id` is minted once, when the bundle opens.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BundleMetadata {
    pub schema_version: String,
    pub event_id: Uuid,
    pub tenant_id: String,
    pub store_id: String,
    pub camera_id: String,
    pub track_id: String,
    pub incident_type: String,
    pub started_at: DateTime<Utc>,
    pub ended_at: DateTime<Utc>,
    pub frame_count: u32,
    pub max_confidence: f64,
    pub model_version: String,
}

impl Validate for BundleMetadata {
    fn validate(&self) -> Result<(), ContractError> {
        check_version(&self.schema_version)?;
        check_id("tenant_id", &self.tenant_id)?;
        check_id("store_id", &self.store_id)?;
        check_id("camera_id", &self.camera_id)?;
        check_id("track_id", &self.track_id)?;
        check_unit("max_confidence", self.max_confidence)?;
        if self.frame_count == 0 {
            return fail("frame_count", "must be >= 1");
        }
        if self.ended_at < self.started_at {
            return fail("ended_at", "must be >= started_at");
        }
        Ok(())
    }
}

/// Body of `POST /v1/events` (phase B). Sent only after the clip is in object storage.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IngestRequest {
    pub schema_version: String,
    pub bundle: BundleMetadata,
    pub clip_uri: String,
    pub clip_sha256: String,
    pub clip_size_bytes: u64,
}

impl Validate for IngestRequest {
    fn validate(&self) -> Result<(), ContractError> {
        check_version(&self.schema_version)?;
        self.bundle.validate()?;
        let hex_ok = self.clip_sha256.len() == 64
            && self.clip_sha256.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        if hex_ok { Ok(()) } else { fail("clip_sha256", "must be 64 lowercase hex chars") }
    }
}

/// Returned on first ingest and replayed unchanged on every duplicate delivery.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UploadReceipt {
    pub schema_version: String,
    pub receipt_id: Uuid,
    pub tenant_id: String,
    pub event_id: Uuid,
    pub clip_uri: String,
    pub ingested_at: DateTime<Utc>,
}

/// What a human reviewer sees. Produced by the dispatcher, never by the edge.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InvestigatorQueueItem {
    pub schema_version: String,
    pub queue_item_id: Uuid,
    pub tenant_id: String,
    pub event_id: Uuid,
    pub store_id: String,
    pub camera_id: String,
    pub track_id: String,
    pub incident_type: String,
    pub started_at: DateTime<Utc>,
    pub ended_at: DateTime<Utc>,
    pub frame_count: u32,
    pub max_confidence: f64,
    pub clip_uri: String,
    pub enqueued_at: DateTime<Utc>,
}
