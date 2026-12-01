//! Store-side agent: semantic bundling, a crash-safe SQLite outbox, and a retry worker.
//!
//! Outbox lifecycle: `PENDING` -> (clip uploaded) `CLIP_UPLOADED` -> (200 receipt) `ACKED`.
//! A bundle is never `ACKED` without an explicit 200 receipt for its own `event_id`.
//! Non-retryable 4xx answers move it to `REJECTED` (quarantine, kept locally for inspection).

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};
use rusqlite::{OptionalExtension, params};
use sha2::{Digest, Sha256};
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::BoxError;
use crate::contracts::{BundleMetadata, IngestRequest, RawDetection, SCHEMA_VERSION, UploadReceipt};
use crate::db::Database;
use crate::metrics::Metrics;
use crate::object_storage::ObjectStorage;

// ---------------------------------------------------------------- transport

#[derive(Debug, thiserror::Error, Clone, PartialEq)]
pub enum TransportError {
    /// Connection refused/reset, timeout, 408/429/5xx. Outcome unknown: retry.
    #[error("network error: {0}")]
    Network(String),
    /// 409: the API cannot see the clip. Re-run phase A, then phase B.
    #[error("clip missing in object storage")]
    ClipMissing,
    /// Other 4xx: retrying the same bytes cannot succeed.
    #[error("rejected with HTTP {status}: {body}")]
    Rejected { status: u16, body: String },
}

pub trait Transport: Send + Sync {
    /// Phase A: upload the clip to its deterministic key. Returns the object URI.
    fn put_clip(&self, key: &str, data: &[u8]) -> impl Future<Output = Result<String, TransportError>> + Send;
    /// Phase B: idempotent metadata ingestion.
    fn post_event(
        &self,
        req: &IngestRequest,
        attempt: u32,
    ) -> impl Future<Output = Result<UploadReceipt, TransportError>> + Send;
}

impl<T: Transport> Transport for Arc<T> {
    fn put_clip(&self, key: &str, data: &[u8]) -> impl Future<Output = Result<String, TransportError>> + Send {
        (**self).put_clip(key, data)
    }
    fn post_event(
        &self,
        req: &IngestRequest,
        attempt: u32,
    ) -> impl Future<Output = Result<UploadReceipt, TransportError>> + Send {
        (**self).post_event(req, attempt)
    }
}

/// HTTP to the cloud API; direct writes to object storage (stand-in for a presigned PUT).
pub struct HttpTransport {
    client: reqwest::Client,
    base_url: String,
    storage: ObjectStorage,
}

impl HttpTransport {
    pub fn new(base_url: impl Into<String>, storage: ObjectStorage) -> Self {
        let client = reqwest::Client::builder().timeout(Duration::from_secs(10)).build().expect("http client");
        Self { client, base_url: base_url.into(), storage }
    }
}

impl Transport for HttpTransport {
    async fn put_clip(&self, key: &str, data: &[u8]) -> Result<String, TransportError> {
        self.storage.put(key, data).map_err(|e| TransportError::Network(e.to_string()))
    }

    async fn post_event(&self, req: &IngestRequest, attempt: u32) -> Result<UploadReceipt, TransportError> {
        let net = |e: reqwest::Error| TransportError::Network(e.to_string());
        let resp = self
            .client
            .post(format!("{}/v1/events", self.base_url))
            .header("Idempotency-Key", req.bundle.event_id.to_string())
            .header("X-Delivery-Attempt", attempt.to_string())
            .json(req)
            .send()
            .await
            .map_err(net)?;
        match resp.status().as_u16() {
            200 => resp.json::<UploadReceipt>().await.map_err(net),
            409 => Err(TransportError::ClipMissing),
            s @ (408 | 429 | 500..) => Err(TransportError::Network(format!("HTTP {s}"))),
            status => Err(TransportError::Rejected { status, body: resp.text().await.unwrap_or_default() }),
        }
    }
}

// ---------------------------------------------------------------- clock + jitter

pub trait Clock: Send + Sync {
    /// Seconds since the Unix epoch.
    fn now(&self) -> f64;
    fn sleep(&self, secs: f64) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
}

pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> f64 {
        SystemTime::now().duration_since(UNIX_EPOCH).expect("clock after 1970").as_secs_f64()
    }
    fn sleep(&self, secs: f64) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(tokio::time::sleep(Duration::from_secs_f64(secs.max(0.0))))
    }
}

/// SplitMix64: tiny, seedable PRNG so backoff jitter is reproducible in tests.
pub struct SplitMix64(u64);

impl SplitMix64 {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }
    pub fn next_f64(&mut self) -> f64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((z ^ (z >> 31)) >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// Exponential backoff with "equal jitter": half the window is fixed, half is random.
/// Spreads a fleet reconnecting at once while never hot-looping on a zero delay.
pub fn backoff_delay(attempt: u32, base_s: f64, max_s: f64, rng: &mut SplitMix64) -> f64 {
    let cap = (base_s * 2f64.powi(attempt.saturating_sub(1).min(30) as i32)).min(max_s);
    cap / 2.0 + rng.next_f64() * cap / 2.0
}

// ---------------------------------------------------------------- semantic bundler (dedup layer 1)

#[derive(Debug, Clone)]
pub struct ClosedBundle {
    pub meta: BundleMetadata,
    pub clip: Vec<u8>,
}

struct OpenBundle {
    event_id: Uuid,
    first: DateTime<Utc>,
    last: DateTime<Utc>,
    detections: Vec<RawDetection>,
}

/// Collapses per-frame detections of one physical incident into a single bundle.
/// Identity is `(store_id, camera_id, track_id)` plus a time window: frames of the same track
/// within `window` of the bundle join it; anything later opens a new incident.
pub struct EventBundler {
    tenant_id: String,
    store_id: String,
    model_version: String,
    window: chrono::Duration,
    open: HashMap<(String, String), OpenBundle>,
}

impl EventBundler {
    pub fn new(tenant_id: &str, store_id: &str, window: Duration, model_version: &str) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            store_id: store_id.into(),
            model_version: model_version.into(),
            window: chrono::Duration::from_std(window).expect("sane window"),
            open: HashMap::new(),
        }
    }

    /// Feed one detection. Returns the previous bundle for this track if it just closed.
    pub fn add(&mut self, det: RawDetection) -> Option<ClosedBundle> {
        assert_eq!(det.store_id, self.store_id, "an edge agent serves exactly one store");
        let key = (det.camera_id.clone(), det.track_id.clone());
        let mut closed = None;
        if let Some(b) = self.open.get_mut(&key) {
            // Late / out-of-order frames inside the window still join the same incident.
            if det.ts >= b.first - self.window && det.ts <= b.last + self.window {
                b.first = b.first.min(det.ts);
                b.last = b.last.max(det.ts);
                b.detections.push(det);
                return None;
            }
            closed = self.open.remove(&key).map(|b| self.close(b));
        }
        // event_id is minted exactly once, here, and never regenerated on retry.
        let ob = OpenBundle { event_id: Uuid::new_v4(), first: det.ts, last: det.ts, detections: vec![det] };
        self.open.insert(key, ob);
        closed
    }

    /// Close bundles idle for longer than the window (or all of them when `force`).
    pub fn flush(&mut self, now: DateTime<Utc>, force: bool) -> Vec<ClosedBundle> {
        let expired: Vec<_> =
            self.open.iter().filter(|(_, b)| force || now - b.last > self.window).map(|(k, _)| k.clone()).collect();
        let removed: Vec<_> = expired.into_iter().filter_map(|k| self.open.remove(&k)).collect();
        let mut out: Vec<_> = removed.into_iter().map(|b| self.close(b)).collect();
        out.sort_by_key(|b| (b.meta.started_at, b.meta.camera_id.clone(), b.meta.track_id.clone()));
        out
    }

    fn close(&self, mut b: OpenBundle) -> ClosedBundle {
        b.detections.sort_by_key(|d| d.ts);
        let mut votes: HashMap<&str, usize> = HashMap::new();
        for d in &b.detections {
            *votes.entry(d.label.as_str()).or_default() += 1;
        }
        let incident_type =
            votes.into_iter().max_by_key(|(l, n)| (*n, *l)).map(|(l, _)| l.to_owned()).unwrap_or_default();
        let first = &b.detections[0];
        // Simulated clip: a real agent cuts this window out of the camera ring buffer.
        let mut clip = b"\x00\x00\x00\x18ftypmp42".to_vec();
        for d in &b.detections {
            clip.extend_from_slice(d.frame_ref.as_bytes());
            clip.push(b'|');
        }
        ClosedBundle {
            meta: BundleMetadata {
                schema_version: SCHEMA_VERSION.into(),
                event_id: b.event_id,
                tenant_id: self.tenant_id.clone(),
                store_id: self.store_id.clone(),
                camera_id: first.camera_id.clone(),
                track_id: first.track_id.clone(),
                incident_type,
                started_at: b.first,
                ended_at: b.last,
                frame_count: b.detections.len() as u32,
                max_confidence: b.detections.iter().map(|d| d.confidence).fold(0.0, f64::max),
                model_version: self.model_version.clone(),
            },
            clip,
        }
    }
}

// ---------------------------------------------------------------- persistent outbox

const EDGE_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS outbox (
    event_id        TEXT PRIMARY KEY,
    metadata_json   TEXT NOT NULL,
    clip_path       TEXT NOT NULL,
    clip_sha256     TEXT NOT NULL,
    clip_size       INTEGER NOT NULL,
    state           TEXT NOT NULL CHECK (state IN ('PENDING','CLIP_UPLOADED','ACKED','REJECTED')),
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_attempt_at REAL NOT NULL,
    clip_uri        TEXT,
    receipt_json    TEXT,
    last_error      TEXT,
    created_at      REAL NOT NULL,
    acked_at        REAL
);
CREATE INDEX IF NOT EXISTS ix_outbox_due ON outbox (state, next_attempt_at);
";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboxState {
    Pending,
    ClipUploaded,
    Acked,
    Rejected,
}

impl OutboxState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::ClipUploaded => "CLIP_UPLOADED",
            Self::Acked => "ACKED",
            Self::Rejected => "REJECTED",
        }
    }
    fn parse(s: &str) -> Self {
        match s {
            "PENDING" => Self::Pending,
            "CLIP_UPLOADED" => Self::ClipUploaded,
            "ACKED" => Self::Acked,
            _ => Self::Rejected,
        }
    }
}

#[derive(Debug, Clone)]
pub struct OutboxRow {
    pub meta: BundleMetadata,
    pub clip_path: PathBuf,
    pub clip_sha256: String,
    pub clip_size: u64,
    pub state: OutboxState,
    pub attempts: u32,
    pub clip_uri: Option<String>,
}

pub struct EdgeOutbox {
    db: Database,
    spool: PathBuf,
}

impl EdgeOutbox {
    pub fn open(dir: &Path) -> Result<Self, BoxError> {
        let spool = dir.join("spool");
        std::fs::create_dir_all(&spool)?;
        Ok(Self { db: Database::open(dir.join("edge.db"), EDGE_SCHEMA)?, spool })
    }

    /// Clip first (atomic rename), then the row. A crash in between leaves an orphan file,
    /// never a row pointing at a missing clip. Re-enqueueing the same event_id is a no-op.
    pub fn enqueue(&self, b: &ClosedBundle, now: f64) -> Result<(), BoxError> {
        let path = self.spool.join(format!("{}.mp4", b.meta.event_id));
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, &b.clip)?;
        std::fs::rename(&tmp, &path)?;
        self.db.connect()?.execute(
            "INSERT OR IGNORE INTO outbox (event_id, metadata_json, clip_path, clip_sha256, clip_size, state, next_attempt_at, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, 'PENDING', ?6, ?6)",
            params![
                b.meta.event_id.to_string(),
                serde_json::to_string(&b.meta)?,
                path.to_string_lossy(),
                hex::encode(Sha256::digest(&b.clip)),
                b.clip.len() as i64,
                now
            ],
        )?;
        Ok(())
    }

    pub fn due(&self, now: f64, limit: usize) -> Result<Vec<OutboxRow>, BoxError> {
        let conn = self.db.connect()?;
        let mut stmt = conn.prepare(
            "SELECT metadata_json, clip_path, clip_sha256, clip_size, state, attempts, clip_uri FROM outbox
             WHERE state IN ('PENDING','CLIP_UPLOADED') AND next_attempt_at <= ?1
             ORDER BY created_at, event_id LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![now, limit as i64], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, u32>(5)?,
                r.get::<_, Option<String>>(6)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (meta, path, sha, size, state, attempts, clip_uri) = row?;
            out.push(OutboxRow {
                meta: serde_json::from_str(&meta)?,
                clip_path: path.into(),
                clip_sha256: sha,
                clip_size: size as u64,
                state: OutboxState::parse(&state),
                attempts,
                clip_uri,
            });
        }
        Ok(out)
    }

    pub fn state_of(&self, event_id: &Uuid) -> Result<Option<OutboxState>, BoxError> {
        let s: Option<String> = self
            .db
            .connect()?
            .query_row("SELECT state FROM outbox WHERE event_id = ?1", [event_id.to_string()], |r| r.get(0))
            .optional()?;
        Ok(s.as_deref().map(OutboxState::parse))
    }

    pub fn count(&self, state: OutboxState) -> Result<i64, BoxError> {
        let sql = "SELECT COUNT(*) FROM outbox WHERE state = ?1";
        Ok(self.db.connect()?.query_row(sql, [state.as_str()], |r| r.get(0))?)
    }

    pub fn backlog(&self) -> Result<i64, BoxError> {
        Ok(self.count(OutboxState::Pending)? + self.count(OutboxState::ClipUploaded)?)
    }

    pub fn next_due_at(&self) -> Result<Option<f64>, BoxError> {
        let sql = "SELECT MIN(next_attempt_at) FROM outbox WHERE state IN ('PENDING','CLIP_UPLOADED')";
        Ok(self.db.connect()?.query_row(sql, [], |r| r.get(0))?)
    }

    fn update(&self, sql: &str, params: impl rusqlite::Params) -> Result<(), BoxError> {
        self.db.connect()?.execute(sql, params)?;
        Ok(())
    }
}

// ---------------------------------------------------------------- agent + retry worker

#[derive(Debug, Clone)]
pub struct EdgeConfig {
    pub tenant_id: String,
    pub store_id: String,
    pub data_dir: PathBuf,
    pub bundle_window: Duration,
    pub model_version: String,
    pub base_delay_s: f64,
    pub max_delay_s: f64,
    pub jitter_seed: u64,
}

impl EdgeConfig {
    pub fn new(tenant_id: &str, store_id: &str, data_dir: impl Into<PathBuf>) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            store_id: store_id.into(),
            data_dir: data_dir.into(),
            bundle_window: Duration::from_secs(5),
            model_version: "cv-detector-1.4.2".into(),
            base_delay_s: 0.5,
            max_delay_s: 30.0,
            jitter_seed: 0x5EED,
        }
    }
}

pub struct EdgeAgent<T: Transport> {
    pub cfg: EdgeConfig,
    pub outbox: EdgeOutbox,
    bundler: EventBundler,
    transport: T,
    metrics: Arc<Metrics>,
    clock: Arc<dyn Clock>,
    rng: SplitMix64,
}

impl<T: Transport> EdgeAgent<T> {
    /// Opening an agent on an existing data dir resumes its outbox: this is crash recovery.
    pub fn open(cfg: EdgeConfig, transport: T, metrics: Arc<Metrics>, clock: Arc<dyn Clock>) -> Result<Self, BoxError> {
        let agent = Self {
            outbox: EdgeOutbox::open(&cfg.data_dir)?,
            bundler: EventBundler::new(&cfg.tenant_id, &cfg.store_id, cfg.bundle_window, &cfg.model_version),
            rng: SplitMix64::new(cfg.jitter_seed),
            cfg,
            transport,
            metrics,
            clock,
        };
        agent.publish_backlog()?;
        Ok(agent)
    }

    pub fn observe(&mut self, det: RawDetection) -> Result<(), BoxError> {
        if let Some(b) = self.bundler.add(det) {
            self.outbox.enqueue(&b, self.clock.now())?;
        }
        self.publish_backlog()
    }

    /// Persist closed bundles. `force` closes everything still open (shutdown / end of test).
    pub fn flush(&mut self, force: bool) -> Result<Vec<Uuid>, BoxError> {
        let now = DateTime::from_timestamp_micros((self.clock.now() * 1e6) as i64).expect("valid clock");
        let closed = self.bundler.flush(now, force);
        for b in &closed {
            self.outbox.enqueue(b, self.clock.now())?;
        }
        self.publish_backlog()?;
        Ok(closed.into_iter().map(|b| b.meta.event_id).collect())
    }

    pub fn backlog(&self) -> Result<i64, BoxError> {
        self.outbox.backlog()
    }

    /// One pass over everything currently due. Returns how many bundles were ACKED.
    pub async fn process_due(&mut self) -> Result<usize, BoxError> {
        let mut acked = 0;
        for row in self.outbox.due(self.clock.now(), 100)? {
            acked += usize::from(self.deliver(row).await?);
        }
        self.publish_backlog()?;
        Ok(acked)
    }

    /// Keep delivering (sleeping until the next retry is due) until the outbox is empty or
    /// `timeout_s` elapses. Returns the remaining backlog.
    pub async fn drain(&mut self, timeout_s: f64) -> Result<i64, BoxError> {
        let deadline = self.clock.now() + timeout_s;
        loop {
            self.process_due().await?;
            let backlog = self.backlog()?;
            let now = self.clock.now();
            if backlog == 0 || now >= deadline {
                return Ok(backlog);
            }
            let next = self.outbox.next_due_at()?.unwrap_or(deadline).min(deadline);
            self.clock.sleep(next - now).await;
        }
    }

    async fn deliver(&mut self, row: OutboxRow) -> Result<bool, BoxError> {
        let attempt = row.attempts + 1;
        let m = &row.meta;
        let id = m.event_id.to_string();

        let outcome = match self.two_phase_handoff(&row, attempt).await? {
            Ok(r) if r.event_id == m.event_id && r.tenant_id == m.tenant_id => Ok(r),
            Ok(_) => Err(TransportError::Network("receipt does not match this event".into())),
            Err(e) => Err(e),
        };

        match outcome {
            Ok(receipt) => {
                self.outbox.update(
                    "UPDATE outbox SET state = 'ACKED', receipt_json = ?2, acked_at = ?3, attempts = ?4, last_error = NULL WHERE event_id = ?1",
                    params![id, serde_json::to_string(&receipt)?, self.clock.now(), attempt],
                )?;
                let _ = std::fs::remove_file(&row.clip_path); // cloud has it now
                info!(tenant_id = %m.tenant_id, store_id = %m.store_id, event_id = %id, attempt, "bundle acked");
                Ok(true)
            }
            Err(TransportError::Rejected { status, body }) => {
                self.outbox.update(
                    "UPDATE outbox SET state = 'REJECTED', attempts = ?2, last_error = ?3 WHERE event_id = ?1",
                    params![id, attempt, format!("HTTP {status}: {body}")],
                )?;
                self.metrics.edge_rejected_total.inc(&[("tenant_id", &m.tenant_id), ("store_id", &m.store_id)]);
                error!(tenant_id = %m.tenant_id, store_id = %m.store_id, event_id = %id, attempt, status, "bundle rejected, quarantined");
                Ok(false)
            }
            Err(e) => {
                let delay = backoff_delay(attempt, self.cfg.base_delay_s, self.cfg.max_delay_s, &mut self.rng);
                // ClipMissing means phase A must run again; anything else keeps the current phase.
                let reset = matches!(e, TransportError::ClipMissing);
                self.outbox.update(
                    "UPDATE outbox SET attempts = ?2, next_attempt_at = ?3, last_error = ?4,
                       state = CASE WHEN ?5 THEN 'PENDING' ELSE state END WHERE event_id = ?1",
                    params![id, attempt, self.clock.now() + delay, e.to_string(), reset],
                )?;
                self.metrics.upload_retries_total.inc(&[("tenant_id", &m.tenant_id), ("store_id", &m.store_id)]);
                warn!(tenant_id = %m.tenant_id, store_id = %m.store_id, event_id = %id, attempt, retry_in_s = delay, error = %e, "delivery failed, will retry");
                Ok(false)
            }
        }
    }

    /// Phase A (deterministic clip key) then phase B (idempotent metadata POST).
    /// Outer Result: local I/O failures. Inner Result: what the network said.
    async fn two_phase_handoff(
        &self,
        row: &OutboxRow,
        attempt: u32,
    ) -> Result<Result<UploadReceipt, TransportError>, BoxError> {
        let m = &row.meta;
        let clip_uri = match (row.state, &row.clip_uri) {
            (OutboxState::ClipUploaded, Some(uri)) => uri.clone(),
            _ => {
                let key = ObjectStorage::key_for(&m.tenant_id, &m.store_id, &m.event_id);
                let clip = std::fs::read(&row.clip_path)?;
                match self.transport.put_clip(&key, &clip).await {
                    Ok(uri) => {
                        self.outbox.update(
                            "UPDATE outbox SET state = 'CLIP_UPLOADED', clip_uri = ?2 WHERE event_id = ?1",
                            params![m.event_id.to_string(), uri],
                        )?;
                        uri
                    }
                    Err(e) => return Ok(Err(e)),
                }
            }
        };
        let req = IngestRequest {
            schema_version: SCHEMA_VERSION.into(),
            bundle: m.clone(),
            clip_uri,
            clip_sha256: row.clip_sha256.clone(),
            clip_size_bytes: row.clip_size,
        };
        Ok(self.transport.post_event(&req, attempt).await)
    }

    fn publish_backlog(&self) -> Result<(), BoxError> {
        let labels = [("tenant_id", self.cfg.tenant_id.as_str()), ("store_id", self.cfg.store_id.as_str())];
        self.metrics.edge_outbox_backlog.set(self.backlog()? as f64, &labels);
        Ok(())
    }
}
