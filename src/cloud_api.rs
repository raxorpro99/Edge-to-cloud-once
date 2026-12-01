//! Cloud ingestion API (phase B) and its SQLite store.
//!
//! Exactly-once effect: `UNIQUE(tenant_id, event_id)` plus a transactional outbox. The event
//! row and its outbox row commit in one transaction, so an event is enqueued for review
//! once and only once, no matter how many times (or how concurrently) the edge retries.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use axum::extract::rejection::JsonRejection;
use axum::extract::{Path as UrlPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use rusqlite::params;
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::BoxError;
use crate::contracts::{
    EdgeHeartbeat, IngestRequest, InvestigatorQueueItem, SCHEMA_VERSION, UploadReceipt, Validate, check_id,
};
use crate::db::Database;
use crate::metrics::Metrics;
use crate::object_storage::ObjectStorage;

const RECEIPT_NS: Uuid = Uuid::from_u128(0x6f1c_2d4e_8a0b_4c3d_9e7f_1a2b_3c4d_5e6f);

const CLOUD_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS events (
    tenant_id    TEXT NOT NULL,
    event_id     TEXT NOT NULL,
    store_id     TEXT NOT NULL,
    fingerprint  TEXT NOT NULL,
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
    started_us  INTEGER NOT NULL,
    ended_us    INTEGER NOT NULL,
    item_json   TEXT NOT NULL,
    seq         INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, event_id)
);
CREATE INDEX IF NOT EXISTS ix_iq_track ON investigator_queue (tenant_id, store_id, camera_id, track_id);
CREATE INDEX IF NOT EXISTS ix_iq_seq ON investigator_queue (tenant_id, seq);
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

/// Identity of a delivery for duplicate detection. Version labels are normalized away so a
/// retry sent by an agent upgraded to a newer minor version still matches the original.
pub fn fingerprint(req: &IngestRequest) -> Result<String, serde_json::Error> {
    let mut r = req.clone();
    r.schema_version = "1".into();
    r.bundle.schema_version = "1".into();
    Ok(hex::encode(Sha256::digest(serde_json::to_vec(&r)?)))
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
        let request_json = serde_json::to_string(req)?; // unknown fields were already dropped
        let fp = fingerprint(req)?;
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
                "INSERT INTO events (tenant_id, event_id, store_id, fingerprint, request_json, receipt_json, ingested_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT (tenant_id, event_id) DO NOTHING",
                params![tenant, event, b.store_id, fp, request_json, receipt_json, receipt.ingested_at.to_rfc3339()],
            )?;
            if inserted == 1 {
                tx.execute(
                    "INSERT INTO outbox_queue (tenant_id, event_id, payload_json, created_at) VALUES (?1, ?2, ?3, ?4)",
                    params![tenant, event, request_json, receipt.ingested_at.to_rfc3339()],
                )?;
                return Ok(IngestOutcome::Created(receipt));
            }
            let (stored_fp, stored_receipt): (String, String) = tx.query_row(
                "SELECT fingerprint, receipt_json FROM events WHERE tenant_id = ?1 AND event_id = ?2",
                params![tenant, event],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            if stored_fp != fp {
                return Err(StoreError::KeyReuse); // same key, different incident: a client bug, not a retry
            }
            Ok(IngestOutcome::Duplicate(serde_json::from_str(&stored_receipt)?))
        })
    }

    pub fn queue_items(&self, tenant_id: &str) -> Result<Vec<InvestigatorQueueItem>, StoreError> {
        Ok(self.queue_page(tenant_id, 0, usize::MAX)?.into_iter().map(|(_, item)| item).collect())
    }

    /// Keyset pagination over a tenant's queue: items with `seq > after_seq`, oldest first.
    pub fn queue_page(
        &self,
        tenant_id: &str,
        after_seq: i64,
        limit: usize,
    ) -> Result<Vec<(i64, InvestigatorQueueItem)>, StoreError> {
        let conn = self.db.connect()?;
        let mut stmt = conn.prepare(
            "SELECT seq, item_json FROM investigator_queue WHERE tenant_id = ?1 AND seq > ?2 ORDER BY seq LIMIT ?3",
        )?;
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows = stmt.query_map(params![tenant_id, after_seq, limit], |r| Ok((r.get(0)?, r.get::<_, String>(1)?)))?;
        rows.map(|r| {
            let (seq, json) = r?;
            Ok((seq, serde_json::from_str(&json)?))
        })
        .collect()
    }

    /// `(event_id, error, attempts)` for every dead-lettered message of a tenant.
    pub fn dlq_entries(&self, tenant_id: &str) -> Result<Vec<(String, String, u32)>, StoreError> {
        let conn = self.db.connect()?;
        let mut stmt =
            conn.prepare("SELECT event_id, error, attempts FROM dlq WHERE tenant_id = ?1 ORDER BY dead_at")?;
        let rows = stmt.query_map([tenant_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Send a tenant's dead-lettered messages back to the dispatcher (after fixing the cause).
    pub fn redrive_dlq(&self, tenant_id: &str) -> Result<usize, StoreError> {
        self.db.transaction(|tx| {
            let n = tx.execute(
                "UPDATE outbox_queue SET status = 'PENDING', attempts = 0, last_error = NULL
                 WHERE tenant_id = ?1 AND status = 'DEAD'",
                [tenant_id],
            )?;
            tx.execute("DELETE FROM dlq WHERE tenant_id = ?1", [tenant_id])?;
            Ok::<_, StoreError>(n)
        })
    }

    /// Retention. Dispatched outbox rows are pure bookkeeping. Event rows are the dedup ledger,
    /// so `events_before` must be older than the longest time a store can stay offline.
    pub fn prune(
        &self,
        dispatched_before: DateTime<Utc>,
        events_before: DateTime<Utc>,
    ) -> Result<(usize, usize), StoreError> {
        self.db.transaction(|tx| {
            let o = tx.execute(
                "DELETE FROM outbox_queue WHERE status = 'DISPATCHED' AND created_at < ?1",
                [dispatched_before.to_rfc3339()],
            )?;
            let e = tx.execute(
                "DELETE FROM events WHERE ingested_at < ?1
                   AND NOT EXISTS (SELECT 1 FROM outbox_queue q WHERE q.tenant_id = events.tenant_id
                                   AND q.event_id = events.event_id AND q.status != 'DISPATCHED')",
                [events_before.to_rfc3339()],
            )?;
            Ok::<_, StoreError>((o, e))
        })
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
    /// Device token -> tenant. `None` disables auth (local simulation only).
    pub tokens: Option<Arc<HashMap<String, String>>>,
}

impl AppState {
    pub fn open(data_dir: impl AsRef<Path>, metrics: Arc<Metrics>) -> Result<Self, BoxError> {
        let dir = data_dir.as_ref();
        Ok(Self {
            store: Arc::new(CloudStore::open(dir.join("cloud.db"))?),
            storage: ObjectStorage::new(dir.join("objects"))?,
            metrics,
            tokens: None,
        })
    }

    /// Require `Authorization: Bearer <token>`; the token decides the tenant, never the body.
    pub fn with_tokens(mut self, tokens: HashMap<String, String>) -> Self {
        self.tokens = Some(Arc::new(tokens));
        self
    }
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/v1/events", post(ingest))
        .route("/v1/edge/heartbeat", post(heartbeat))
        .route("/v1/tenants/{tenant_id}/queue", get(tenant_queue))
        .route("/metrics", get(|State(s): State<AppState>| async move { s.metrics.render() }))
        .route("/healthz", get(|| async { "ok" }))
        .with_state(state)
}

fn problem(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "error": detail.into() }))).into_response()
}

fn authorize(s: &AppState, headers: &HeaderMap, tenant_id: &str) -> Result<(), (StatusCode, &'static str)> {
    let Some(tokens) = &s.tokens else { return Ok(()) };
    let bearer = headers.get("authorization").and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Bearer "));
    match bearer.and_then(|t| tokens.get(t)) {
        None => Err((StatusCode::UNAUTHORIZED, "missing or unknown device token")),
        Some(t) if t != tenant_id => Err((StatusCode::FORBIDDEN, "token does not belong to this tenant")),
        Some(_) => Ok(()),
    }
}

/// Count and log a refused request. Every outcome moves `ingest_requests_total`.
fn refuse(s: &AppState, outcome: &str, status: StatusCode, detail: String, req: Option<&IngestRequest>) -> Response {
    s.metrics.ingest_requests_total.inc(&[("outcome", outcome)]);
    match req {
        Some(r) => warn!(tenant_id = %r.bundle.tenant_id, store_id = %r.bundle.store_id, event_id = %r.bundle.event_id,
                         outcome, status = status.as_u16(), detail = %detail, "ingest refused"),
        None => warn!(outcome, status = status.as_u16(), detail = %detail, "ingest refused"),
    }
    problem(status, detail)
}

async fn ingest(
    State(s): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<IngestRequest>, JsonRejection>,
) -> Response {
    let started = Instant::now();
    let req = match body {
        Ok(Json(req)) => req,
        Err(e) => return refuse(&s, "invalid", e.status(), e.body_text(), None),
    };
    if let Err(e) = req.validate() {
        return refuse(&s, "invalid", StatusCode::UNPROCESSABLE_ENTITY, e.to_string(), Some(&req)); // schema drift lands here
    }
    let b = &req.bundle;
    let header = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    if header("idempotency-key").and_then(|k| Uuid::parse_str(k.trim()).ok()) != Some(b.event_id) {
        let detail = "Idempotency-Key header must equal bundle.event_id".to_string();
        return refuse(&s, "bad_key", StatusCode::UNPROCESSABLE_ENTITY, detail, Some(&req));
    }
    if let Err((status, detail)) = authorize(&s, &headers, &b.tenant_id) {
        return refuse(&s, "unauthorized", status, detail.into(), Some(&req));
    }
    let key = ObjectStorage::key_for(&b.tenant_id, &b.store_id, &b.event_id);
    if s.storage.key_from_uri(&req.clip_uri).as_deref() != Some(key.as_str()) {
        let detail = format!("clip_uri must be {}", s.storage.uri_for(&key));
        return refuse(&s, "invalid", StatusCode::UNPROCESSABLE_ENTITY, detail, Some(&req));
    }
    let attempt: u32 = header("x-delivery-attempt").and_then(|v| v.parse().ok()).unwrap_or(1);

    // Everything with a side effect runs to completion on a blocking thread, including its
    // metrics and logs: if the store's link dies mid-request, the accounting is still right.
    let state = s.clone();
    tokio::task::spawn_blocking(move || commit(&state, &req, &key, attempt, started))
        .await
        .unwrap_or_else(|e| problem(StatusCode::INTERNAL_SERVER_ERROR, format!("ingest task failed: {e}")))
}

fn commit(s: &AppState, req: &IngestRequest, key: &str, attempt: u32, started: Instant) -> Response {
    let b = &req.bundle;
    // Phase A must be complete and intact before we promise anything: a torn upload is sent
    // back to the edge (409) while the edge still holds the original clip.
    let resp = match s.storage.digest(key) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => refuse(
            s,
            "clip_missing",
            StatusCode::CONFLICT,
            "clip not found in object storage; upload phase A first".into(),
            Some(req),
        ),
        Err(e) => {
            refuse(s, "error", StatusCode::SERVICE_UNAVAILABLE, format!("object storage unavailable: {e}"), Some(req))
        }
        Ok((size, sha)) if size != req.clip_size_bytes || sha != req.clip_sha256 => refuse(
            s,
            "clip_mismatch",
            StatusCode::CONFLICT,
            format!("stored clip ({size} bytes) does not match clip_sha256/clip_size_bytes; upload phase A again"),
            Some(req),
        ),
        Ok(_) => match s.store.ingest(req) {
            Ok(IngestOutcome::Created(receipt)) => {
                s.metrics.ingest_requests_total.inc(&[("outcome", "created")]);
                s.metrics.events_ingested_total.inc(&[("tenant_id", &b.tenant_id)]);
                info!(tenant_id = %b.tenant_id, store_id = %b.store_id, event_id = %b.event_id, attempt, "event ingested");
                (StatusCode::OK, Json(receipt)).into_response()
            }
            Ok(IngestOutcome::Duplicate(receipt)) => {
                s.metrics.ingest_requests_total.inc(&[("outcome", "duplicate")]);
                s.metrics.events_deduplicated_total.inc(&[("tenant_id", &b.tenant_id)]);
                info!(tenant_id = %b.tenant_id, store_id = %b.store_id, event_id = %b.event_id, attempt,
                      "duplicate delivery, replaying original receipt");
                (StatusCode::OK, [("Idempotent-Replayed", "true")], Json(receipt)).into_response()
            }
            Err(StoreError::KeyReuse) => refuse(
                s,
                "key_reuse",
                StatusCode::UNPROCESSABLE_ENTITY,
                "idempotency key reused with different payload".into(),
                Some(req),
            ),
            Err(e) => {
                error!(tenant_id = %b.tenant_id, store_id = %b.store_id, event_id = %b.event_id, attempt, error = %e,
                       "ingest failed");
                refuse(s, "error", StatusCode::SERVICE_UNAVAILABLE, "temporarily unavailable, retry".into(), Some(req))
            }
        },
    };
    s.metrics.ingestion_latency_ms.observe(started.elapsed().as_secs_f64() * 1e3);
    resp
}

/// Stores cannot be scraped (NAT, flaky links), so they push. The cloud republishes the edge
/// series on `/metrics` and records when each store was last heard from.
async fn heartbeat(
    State(s): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<EdgeHeartbeat>, JsonRejection>,
) -> Response {
    let hb = match body {
        Ok(Json(hb)) => hb,
        Err(e) => return problem(e.status(), e.body_text()),
    };
    if let Err(e) = hb.validate() {
        return problem(StatusCode::UNPROCESSABLE_ENTITY, e.to_string());
    }
    if let Err((status, detail)) = authorize(&s, &headers, &hb.tenant_id) {
        return problem(status, detail);
    }
    let labels = [("tenant_id", hb.tenant_id.as_str()), ("store_id", hb.store_id.as_str())];
    let m = &s.metrics;
    m.edge_outbox_backlog.set((hb.backlog + hb.quarantined) as f64, &labels);
    m.edge_outbox_quarantined.set(hb.quarantined as f64, &labels);
    m.upload_retries_total.set(hb.upload_retries_total as f64, &labels);
    m.edge_rejected_total.set(hb.rejected_total as f64, &labels);
    m.edge_clips_lost_total.set(hb.clips_lost_total as f64, &labels);
    m.edge_late_frames_dropped_total.set(hb.late_frames_dropped_total as f64, &labels);
    m.edge_last_seen_timestamp_seconds.set(Utc::now().timestamp() as f64, &labels);
    StatusCode::NO_CONTENT.into_response()
}

#[derive(Debug, Deserialize)]
struct PageQuery {
    after_seq: Option<i64>,
    limit: Option<usize>,
}

async fn tenant_queue(
    State(s): State<AppState>,
    headers: HeaderMap,
    UrlPath(tenant_id): UrlPath<String>,
    Query(page): Query<PageQuery>,
) -> Response {
    if let Err(e) = check_id("tenant_id", &tenant_id) {
        return problem(StatusCode::UNPROCESSABLE_ENTITY, e.to_string());
    }
    if let Err((status, detail)) = authorize(&s, &headers, &tenant_id) {
        return problem(status, detail);
    }
    let (after, limit) = (page.after_seq.unwrap_or(0), page.limit.unwrap_or(100).clamp(1, 500));
    let store = s.store.clone();
    match tokio::task::spawn_blocking(move || store.queue_page(&tenant_id, after, limit)).await {
        Ok(Ok(rows)) => {
            let next = (rows.len() == limit).then(|| rows.last().map(|(seq, _)| *seq)).flatten();
            let items: Vec<_> = rows.into_iter().map(|(_, item)| item).collect();
            Json(json!({ "items": items, "next_after_seq": next })).into_response()
        }
        Ok(Err(e)) => problem(StatusCode::SERVICE_UNAVAILABLE, e.to_string()),
        Err(e) => problem(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}
