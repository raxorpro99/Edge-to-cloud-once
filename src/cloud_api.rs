//! Cloud ingestion API (phase B) and its SQLite store.
//!
//! Exactly-once effect: `UNIQUE(tenant_id, event_id)` plus a transactional outbox. The event
//! row and its outbox row commit in one transaction, so an event is enqueued for review
//! once and only once, no matter how many times (or how concurrently) the edge retries.

use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use axum::extract::rejection::JsonRejection;
use axum::extract::{Path as UrlPath, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use rusqlite::params;
use serde_json::json;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::BoxError;
use crate::contracts::{IngestRequest, InvestigatorQueueItem, SCHEMA_VERSION, UploadReceipt, Validate};
use crate::db::Database;
use crate::metrics::Metrics;
use crate::object_storage::ObjectStorage;

const RECEIPT_NS: Uuid = Uuid::from_u128(0x6f1c_2d4e_8a0b_4c3d_9e7f_1a2b_3c4d_5e6f);

const CLOUD_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS events (
    tenant_id    TEXT NOT NULL,
    event_id     TEXT NOT NULL,
    store_id     TEXT NOT NULL,
    request_json TEXT NOT NULL,
    receipt_json TEXT NOT NULL,
    ingested_at  TEXT NOT NULL,
    UNIQUE (tenant_id, event_id)
);
-- Transactional outbox, partitioned by tenant_id (the leading index column).
CREATE TABLE IF NOT EXISTS outbox_queue (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id    TEXT NOT NULL,
    event_id     TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    status       TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','DISPATCHED','DEAD')),
    attempts     INTEGER NOT NULL DEFAULT 0,
    last_error   TEXT,
    created_at   TEXT NOT NULL,
    UNIQUE (tenant_id, event_id)
);
CREATE INDEX IF NOT EXISTS ix_outbox_tenant_pending ON outbox_queue (tenant_id, status, id);
-- Per-tenant investigator queues. The primary key makes redelivery from the dispatcher harmless.
CREATE TABLE IF NOT EXISTS investigator_queue (
    tenant_id   TEXT NOT NULL,
    event_id    TEXT NOT NULL,
    store_id    TEXT NOT NULL,
    camera_id   TEXT NOT NULL,
    track_id    TEXT NOT NULL,
    started_ms  INTEGER NOT NULL,
    ended_ms    INTEGER NOT NULL,
    item_json   TEXT NOT NULL,
    seq         INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, event_id)
);
CREATE INDEX IF NOT EXISTS ix_iq_track ON investigator_queue (tenant_id, store_id, camera_id, track_id);
CREATE TABLE IF NOT EXISTS dlq (
    tenant_id    TEXT NOT NULL,
    event_id     TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    error        TEXT NOT NULL,
    attempts     INTEGER NOT NULL,
    dead_at      TEXT NOT NULL,
    PRIMARY KEY (tenant_id, event_id)
);
";

#[derive(Debug, Clone, PartialEq)]
pub enum IngestOutcome {
    Created(UploadReceipt),
    Duplicate(UploadReceipt),
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error(transparent)]
    Db(#[from] rusqlite::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("Idempotency-Key reused with a different payload")]
    KeyReuse,
}

pub struct CloudStore {
    pub db: Database,
}

impl CloudStore {
    pub fn open(path: impl AsRef<Path>) -> rusqlite::Result<Self> {
        Ok(Self { db: Database::open(path, CLOUD_SCHEMA)? })
    }

    /// The whole dedup decision is one atomic transaction:
    /// `INSERT .. ON CONFLICT DO NOTHING`; if a row was inserted, enqueue it in the outbox;
    /// otherwise return the original receipt and enqueue nothing.
    pub fn ingest(&self, req: &IngestRequest) -> Result<IngestOutcome, StoreError> {
        let b = &req.bundle;
        let (tenant, event) = (b.tenant_id.as_str(), b.event_id.to_string());
        let request_json = serde_json::to_string(req)?; // canonical: unknown fields already dropped
        let receipt = UploadReceipt {
            schema_version: SCHEMA_VERSION.into(),
            receipt_id: Uuid::new_v5(&RECEIPT_NS, format!("{tenant}/{event}").as_bytes()),
            tenant_id: tenant.into(),
            event_id: b.event_id,
            clip_uri: req.clip_uri.clone(),
            ingested_at: Utc::now(),
        };
        let receipt_json = serde_json::to_string(&receipt)?;
        self.db.transaction(|tx| {
            let inserted = tx.execute(
                "INSERT INTO events (tenant_id, event_id, store_id, request_json, receipt_json, ingested_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT (tenant_id, event_id) DO NOTHING",
                params![tenant, event, b.store_id, request_json, receipt_json, receipt.ingested_at.to_rfc3339()],
            )?;
            if inserted == 1 {
                tx.execute(
                    "INSERT INTO outbox_queue (tenant_id, event_id, payload_json, created_at) VALUES (?1, ?2, ?3, ?4)",
                    params![tenant, event, request_json, receipt.ingested_at.to_rfc3339()],
                )?;
                return Ok(IngestOutcome::Created(receipt));
            }
            let (stored_request, stored_receipt): (String, String) = tx.query_row(
                "SELECT request_json, receipt_json FROM events WHERE tenant_id = ?1 AND event_id = ?2",
                params![tenant, event],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            if stored_request != request_json {
                return Err(StoreError::KeyReuse); // same key, different body: a client bug, not a retry
            }
            Ok(IngestOutcome::Duplicate(serde_json::from_str(&stored_receipt)?))
        })
    }

    pub fn queue_items(&self, tenant_id: &str) -> Result<Vec<InvestigatorQueueItem>, StoreError> {
        let conn = self.db.connect()?;
        let mut stmt = conn.prepare("SELECT item_json FROM investigator_queue WHERE tenant_id = ?1 ORDER BY seq")?;
        let rows = stmt.query_map([tenant_id], |r| r.get::<_, String>(0))?;
        rows.map(|r| Ok(serde_json::from_str(&r?)?)).collect()
    }

    /// `(event_id, error, attempts)` for every dead-lettered message of a tenant.
    pub fn dlq_entries(&self, tenant_id: &str) -> Result<Vec<(String, String, u32)>, StoreError> {
        let conn = self.db.connect()?;
        let mut stmt =
            conn.prepare("SELECT event_id, error, attempts FROM dlq WHERE tenant_id = ?1 ORDER BY dead_at")?;
        let rows = stmt.query_map([tenant_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub fn count(&self, sql: &str, tenant_id: &str) -> Result<i64, StoreError> {
        Ok(self.db.connect()?.query_row(sql, [tenant_id], |r| r.get(0))?)
    }

    pub fn event_count(&self, tenant_id: &str) -> Result<i64, StoreError> {
        self.count("SELECT COUNT(*) FROM events WHERE tenant_id = ?1", tenant_id)
    }

    pub fn pending_outbox(&self, tenant_id: &str) -> Result<i64, StoreError> {
        self.count("SELECT COUNT(*) FROM outbox_queue WHERE tenant_id = ?1 AND status = 'PENDING'", tenant_id)
    }
}

// ---------------------------------------------------------------- HTTP surface

#[derive(Clone)]
pub struct AppState {
    pub store: Arc<CloudStore>,
    pub storage: ObjectStorage,
    pub metrics: Arc<Metrics>,
}

impl AppState {
    pub fn open(data_dir: impl AsRef<Path>, metrics: Arc<Metrics>) -> Result<Self, BoxError> {
        let dir = data_dir.as_ref();
        Ok(Self {
            store: Arc::new(CloudStore::open(dir.join("cloud.db"))?),
            storage: ObjectStorage::new(dir.join("objects"))?,
            metrics,
        })
    }
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/v1/events", post(ingest))
        .route("/v1/tenants/{tenant_id}/queue", get(tenant_queue))
        .route("/metrics", get(|State(s): State<AppState>| async move { s.metrics.render() }))
        .route("/healthz", get(|| async { "ok" }))
        .with_state(state)
}

fn problem(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "error": detail.into() }))).into_response()
}

async fn ingest(
    State(s): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<IngestRequest>, JsonRejection>,
) -> Response {
    let started = Instant::now();
    let resp = handle_ingest(&s, &headers, body).await;
    s.metrics.ingestion_latency_ms.observe(started.elapsed().as_secs_f64() * 1e3);
    resp
}

async fn handle_ingest(
    s: &AppState,
    headers: &HeaderMap,
    body: Result<Json<IngestRequest>, JsonRejection>,
) -> Response {
    let req = match body {
        Ok(Json(req)) => req,
        Err(e) => return problem(e.status(), e.body_text()),
    };
    if let Err(e) = req.validate() {
        return problem(StatusCode::UNPROCESSABLE_ENTITY, e.to_string()); // schema drift lands here
    }
    let b = &req.bundle;
    let header = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    if header("idempotency-key") != Some(b.event_id.to_string().as_str()) {
        return problem(StatusCode::UNPROCESSABLE_ENTITY, "Idempotency-Key header must equal bundle.event_id");
    }
    let attempt: u32 = header("x-delivery-attempt").and_then(|v| v.parse().ok()).unwrap_or(1);

    // Phase A must have happened, at the deterministic key for *this* tenant and store.
    let key = ObjectStorage::key_for(&b.tenant_id, &b.store_id, &b.event_id);
    if s.storage.key_from_uri(&req.clip_uri).as_deref() != Some(key.as_str()) {
        return problem(StatusCode::UNPROCESSABLE_ENTITY, format!("clip_uri must be {}", s.storage.uri_for(&key)));
    }
    if !s.storage.exists(&key) {
        return problem(StatusCode::CONFLICT, "clip not found in object storage; upload phase A first");
    }

    let store = s.store.clone();
    let r = req.clone();
    let outcome = tokio::task::spawn_blocking(move || store.ingest(&r)).await.expect("ingest task panicked");
    let (tenant, store_id, event_id) = (&b.tenant_id, &b.store_id, b.event_id);
    match outcome {
        Ok(IngestOutcome::Created(receipt)) => {
            s.metrics.events_ingested_total.inc(&[("tenant_id", tenant)]);
            info!(tenant_id = %tenant, store_id = %store_id, event_id = %event_id, attempt, "event ingested");
            (StatusCode::OK, Json(receipt)).into_response()
        }
        Ok(IngestOutcome::Duplicate(receipt)) => {
            s.metrics.events_deduplicated_total.inc(&[("tenant_id", tenant)]);
            info!(tenant_id = %tenant, store_id = %store_id, event_id = %event_id, attempt, "duplicate delivery, replaying original receipt");
            (StatusCode::OK, [("Idempotent-Replayed", "true")], Json(receipt)).into_response()
        }
        Err(StoreError::KeyReuse) => {
            warn!(tenant_id = %tenant, store_id = %store_id, event_id = %event_id, attempt, "idempotency key reused with different payload");
            problem(StatusCode::UNPROCESSABLE_ENTITY, StoreError::KeyReuse.to_string())
        }
        Err(e) => {
            error!(tenant_id = %tenant, store_id = %store_id, event_id = %event_id, attempt, error = %e, "ingest failed");
            problem(StatusCode::SERVICE_UNAVAILABLE, "temporarily unavailable, retry")
        }
    }
}

async fn tenant_queue(State(s): State<AppState>, UrlPath(tenant_id): UrlPath<String>) -> Response {
    match tokio::task::spawn_blocking(move || s.store.queue_items(&tenant_id)).await.expect("queue task panicked") {
        Ok(items) => Json(items).into_response(),
        Err(e) => problem(StatusCode::SERVICE_UNAVAILABLE, e.to_string()),
    }
}
