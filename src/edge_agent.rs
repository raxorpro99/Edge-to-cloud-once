//! Store-side agent: semantic bundling, a crash-safe SQLite outbox, and a retry worker.
//!
//! Outbox lifecycle: `PENDING` -> (clip uploaded) `CLIP_UPLOADED` -> (200 receipt) `ACKED`.
//! A bundle is never `ACKED` without an explicit 200 receipt for its own `event_id`.
//! Two terminal states park a bundle on the device for a human: `REJECTED` (the API refused
//! the contract, e.g. 422) and `LOST` (its local clip vanished before upload).

use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::future::Future;
use std::hash::{BuildHasher, Hash, Hasher};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};
use rusqlite::{Connection, OptionalExtension, params};
use sha2::{Digest, Sha256};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use crate::BoxError;
use crate::contracts::{
    BundleMetadata, EdgeHeartbeat, IngestRequest, RawDetection, SCHEMA_VERSION, UploadReceipt, Validate, check_id,
    sanitize_id,
};
use crate::db::Database;
use crate::metrics::{Family, Metrics};
use crate::object_storage::{ObjectStorage, sync_dir, write_durably};

// ---------------------------------------------------------------- transport

#[derive(Debug, thiserror::Error, Clone, PartialEq)]
pub enum TransportError {
    /// Connection refused/reset, timeout, 5xx, or a 4xx from something in front of the API
    /// (gateway, WAF, expired credential). Outcome unknown or temporary: retry.
    #[error("network error: {0}")]
    Network(String),
    /// 409: the API cannot see the clip, or it does not match the checksum. Re-run phase A.
    #[error("clip missing or corrupt in object storage")]
    ClipMissing,
    /// 400/413/415/422: the API refused the contract. Retrying the same bytes cannot succeed.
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
    /// Best-effort health report. Transports that cannot report simply do nothing.
    fn heartbeat(&self, _hb: &EdgeHeartbeat) -> impl Future<Output = Result<(), TransportError>> + Send {
        async { Ok(()) }
    }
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
    fn heartbeat(&self, hb: &EdgeHeartbeat) -> impl Future<Output = Result<(), TransportError>> + Send {
        (**self).heartbeat(hb)
    }
}

/// HTTP to the cloud API; direct writes to object storage (stand-in for a presigned PUT).
pub struct HttpTransport {
    client: reqwest::Client,
    base_url: String,
    storage: ObjectStorage,
    token: Option<String>,
}

impl HttpTransport {
    pub fn new(base_url: impl Into<String>, storage: ObjectStorage) -> Self {
        let client = reqwest::Client::builder().timeout(Duration::from_secs(10)).build().expect("http client");
        Self { client, base_url: base_url.into(), storage, token: None }
    }

    /// Device credential sent as `Authorization: Bearer`. The cloud maps it to a tenant.
    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    fn post(&self, path: &str) -> reqwest::RequestBuilder {
        let rb = self.client.post(format!("{}{path}", self.base_url));
        match &self.token {
            Some(t) => rb.bearer_auth(t),
            None => rb,
        }
    }
}

fn net(e: reqwest::Error) -> TransportError {
    TransportError::Network(e.to_string())
}

impl Transport for HttpTransport {
    async fn put_clip(&self, key: &str, data: &[u8]) -> Result<String, TransportError> {
        self.storage.put(key, data).map_err(|e| TransportError::Network(e.to_string()))
    }

    async fn post_event(&self, req: &IngestRequest, attempt: u32) -> Result<UploadReceipt, TransportError> {
        let resp = self
            .post("/v1/events")
            .header("Idempotency-Key", req.bundle.event_id.to_string())
            .header("X-Delivery-Attempt", attempt.to_string())
            .json(req)
            .send()
            .await
            .map_err(net)?;
        match resp.status().as_u16() {
            200 => resp.json::<UploadReceipt>().await.map_err(net),
            409 => Err(TransportError::ClipMissing),
            // Only contract errors are final. A 401/403/404 usually comes from a gateway, WAF or
            // credential rotation and must not strand a good bundle forever.
            status @ (400 | 413 | 415 | 422) => {
                Err(TransportError::Rejected { status, body: resp.text().await.unwrap_or_default() })
            }
            status => Err(TransportError::Network(format!("HTTP {status}"))),
        }
    }

    async fn heartbeat(&self, hb: &EdgeHeartbeat) -> Result<(), TransportError> {
        let resp = self.post("/v1/edge/heartbeat").json(hb).send().await.map_err(net)?;
        match resp.status().as_u16() {
            200..=299 => Ok(()),
            status => Err(TransportError::Network(format!("heartbeat HTTP {status}"))),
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

fn to_datetime(secs: f64) -> DateTime<Utc> {
    DateTime::from_timestamp_micros((secs * 1e6) as i64).expect("clock within chrono range")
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

/// A per-store, per-process seed: stores never share a retry schedule after a common outage.
fn fleet_seed(tenant_id: &str, store_id: &str) -> u64 {
    let mut h = RandomState::new().build_hasher();
    tenant_id.hash(&mut h);
    store_id.hash(&mut h);
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or_default().hash(&mut h);
    h.finish()
}

// ---------------------------------------------------------------- semantic bundler (dedup layer 1)

#[derive(Debug, Clone)]
pub struct ClosedBundle {
    pub meta: BundleMetadata,
    pub clip: Vec<u8>,
}

/// What happened to one detection fed to the bundler.
#[derive(Debug, Default)]
pub struct AddOutcome {
    /// A previous bundle for this track that this frame closed.
    pub closed: Option<ClosedBundle>,
    /// The bundle the frame now belongs to, or `None` if it was dropped.
    pub joined: Option<Uuid>,
}

struct OpenBundle {
    event_id: Uuid,
    first: DateTime<Utc>,
    last: DateTime<Utc>,
    /// Arrival (processing) time of the newest frame. Idle detection uses this, not frame
    /// time, so a replayed backlog of old frames is not closed frame by frame.
    last_seen: DateTime<Utc>,
    detections: Vec<RawDetection>,
}

/// Remembers an incident after it closed, so a straggler frame is dropped instead of minting
/// a second `event_id` for the same physical incident.
struct Tombstone {
    first: DateTime<Utc>,
    last: DateTime<Utc>,
    closed_at: DateTime<Utc>,
}

/// Collapses per-frame detections of one physical incident into a single bundle.
///
/// Identity is `(camera_id, track_id)` plus a time window. A frame within `window` of the open
/// bundle joins it. A later frame closes it and opens a new incident. A frame from before the
/// open bundle (beyond the window), or belonging to an incident already closed, is dropped.
/// Incidents longer than `max_duration` are cut into chained segments so they still ship.
pub struct EventBundler {
    tenant_id: String,
    store_id: String,
    model_version: String,
    window: chrono::Duration,
    max_duration: chrono::Duration,
    open: HashMap<(String, String), OpenBundle>,
    closed: HashMap<(String, String), Tombstone>,
    pub dropped_frames: u64,
}

impl EventBundler {
    pub fn new(tenant_id: &str, store_id: &str, window: Duration, model_version: &str) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            store_id: store_id.into(),
            model_version: model_version.into(),
            window: chrono::Duration::from_std(window).expect("sane window"),
            max_duration: chrono::Duration::seconds(60),
            open: HashMap::new(),
            closed: HashMap::new(),
            dropped_frames: 0,
        }
    }

    pub fn with_max_duration(mut self, max: Duration) -> Self {
        self.max_duration = chrono::Duration::from_std(max).expect("sane max duration");
        self
    }

    /// Feed one detection, using its own timestamp as arrival time. Returns the previous
    /// bundle for this track if this frame closed it.
    pub fn add(&mut self, det: RawDetection) -> Option<ClosedBundle> {
        let arrival = det.ts;
        self.add_at(det, arrival).closed
    }

    pub fn add_at(&mut self, det: RawDetection, arrival: DateTime<Utc>) -> AddOutcome {
        if det.store_id != self.store_id {
            self.dropped_frames += 1;
            return AddOutcome::default();
        }
        let key = (det.camera_id.clone(), det.track_id.clone());
        let mut closed = None;
        if let Some(b) = self.open.get_mut(&key) {
            if det.ts < b.first - self.window {
                self.dropped_frames += 1; // stale: never let the past cut a live incident
                return AddOutcome::default();
            }
            let within_window = det.ts <= b.last + self.window;
            let within_cap = det.ts.max(b.last) - det.ts.min(b.first) <= self.max_duration;
            if within_window && within_cap {
                b.first = b.first.min(det.ts);
                b.last = b.last.max(det.ts);
                b.last_seen = b.last_seen.max(arrival);
                let joined = Some(b.event_id);
                b.detections.push(det);
                return AddOutcome { closed: None, joined };
            }
            closed = self.open.remove(&key).map(|b| self.close(b, arrival));
        } else if let Some(t) = self.closed.get(&key)
            && det.ts >= t.first - self.window
            && det.ts <= t.last + self.window
        {
            self.dropped_frames += 1; // straggler of an incident that already shipped
            return AddOutcome::default();
        }
        // event_id is minted exactly once, here, and never regenerated on retry.
        let event_id = Uuid::new_v4();
        let ob = OpenBundle { event_id, first: det.ts, last: det.ts, last_seen: arrival, detections: vec![det] };
        self.open.insert(key, ob);
        AddOutcome { closed, joined: Some(event_id) }
    }

    /// Rebuild an open bundle from the crash journal.
    pub fn restore(&mut self, event_id: Uuid, mut detections: Vec<RawDetection>, last_seen: DateTime<Utc>) {
        detections.sort_by_key(|d| d.ts);
        let (Some(first), Some(last)) = (detections.first(), detections.last()) else { return };
        let key = (first.camera_id.clone(), first.track_id.clone());
        let (first, last) = (first.ts, last.ts);
        self.open.insert(key, OpenBundle { event_id, first, last, last_seen, detections });
    }

    /// Close bundles idle (by arrival time) for longer than the window, or all when `force`.
    pub fn flush(&mut self, now: DateTime<Utc>, force: bool) -> Vec<ClosedBundle> {
        let expired: Vec<_> = self
            .open
            .iter()
            .filter(|(_, b)| force || now - b.last_seen > self.window)
            .map(|(k, _)| k.clone())
            .collect();
        let removed: Vec<_> = expired.into_iter().filter_map(|k| self.open.remove(&k)).collect();
        let mut out: Vec<_> = removed.into_iter().map(|b| self.close(b, now)).collect();
        out.sort_by_key(|b| (b.meta.started_at, b.meta.camera_id.clone(), b.meta.track_id.clone()));
        let horizon = self.window * 20;
        self.closed.retain(|_, t| now - t.closed_at <= horizon);
        out
    }

    fn close(&mut self, mut b: OpenBundle, now: DateTime<Utc>) -> ClosedBundle {
        b.detections.sort_by_key(|d| d.ts);
        let mut votes: HashMap<&str, usize> = HashMap::new();
        for d in &b.detections {
            *votes.entry(d.label.as_str()).or_default() += 1;
        }
        let label = votes.into_iter().max_by_key(|(l, n)| (*n, *l)).map(|(l, _)| l.to_owned()).unwrap_or_default();
        let first = &b.detections[0];
        // Simulated clip: a real agent cuts this window out of the camera ring buffer.
        let mut clip = b"\x00\x00\x00\x18ftypmp42".to_vec();
        for d in &b.detections {
            clip.extend_from_slice(d.frame_ref.as_bytes());
            clip.push(b'|');
        }
        let key = (first.camera_id.clone(), first.track_id.clone());
        let meta = BundleMetadata {
            schema_version: SCHEMA_VERSION.into(),
            event_id: b.event_id,
            tenant_id: self.tenant_id.clone(),
            store_id: self.store_id.clone(),
            camera_id: first.camera_id.clone(),
            track_id: first.track_id.clone(),
            incident_type: sanitize_id(&label),
            started_at: b.first,
            ended_at: b.last,
            frame_count: b.detections.len() as u32,
            max_confidence: b.detections.iter().map(|d| d.confidence).fold(0.0, f64::max),
            model_version: self.model_version.clone(),
        };
        self.closed.insert(key, Tombstone { first: b.first, last: b.last, closed_at: now });
        ClosedBundle { meta, clip }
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
    state           TEXT NOT NULL CHECK (state IN ('PENDING','CLIP_UPLOADED','ACKED','REJECTED','LOST')),
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_attempt_at REAL NOT NULL,
    clip_uri        TEXT,
    receipt_json    TEXT,
    last_error      TEXT,
    created_at      REAL NOT NULL,
    acked_at        REAL
);
CREATE INDEX IF NOT EXISTS ix_outbox_due ON outbox (state, next_attempt_at);
-- Crash journal for bundles that are still open (frames observed, incident not closed yet).
CREATE TABLE IF NOT EXISTS open_frames (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id       TEXT NOT NULL,
    detection_json TEXT NOT NULL,
    arrival        REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_open_frames_event ON open_frames (event_id);
";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboxState {
    Pending,
    ClipUploaded,
    Acked,
    Rejected,
    Lost,
}

impl OutboxState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::ClipUploaded => "CLIP_UPLOADED",
            Self::Acked => "ACKED",
            Self::Rejected => "REJECTED",
            Self::Lost => "LOST",
        }
    }
    fn parse(s: &str) -> Self {
        match s {
            "PENDING" => Self::Pending,
            "CLIP_UPLOADED" => Self::ClipUploaded,
            "ACKED" => Self::Acked,
            "LOST" => Self::Lost,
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

#[derive(Debug, thiserror::Error)]
#[error("spool full: {used} of {max} bytes used, refusing a {needed}-byte clip")]
pub struct SpoolFull {
    pub used: u64,
    pub max: u64,
    pub needed: u64,
}

/// SQLite outbox plus clip spool. Holds two long-lived connections: one `synchronous=FULL`
/// for state changes, one `NORMAL` for the per-frame journal (no fsync per frame).
pub struct EdgeOutbox {
    conn: Mutex<Connection>,
    journal: Mutex<Connection>,
    spool: PathBuf,
    max_spool_bytes: u64,
}

impl EdgeOutbox {
    pub fn open(dir: &Path) -> Result<Self, BoxError> {
        Self::open_with_quota(dir, u64::MAX)
    }

    pub fn open_with_quota(dir: &Path, max_spool_bytes: u64) -> Result<Self, BoxError> {
        let spool = dir.join("spool");
        std::fs::create_dir_all(&spool)?;
        let db = Database::open(dir.join("edge.db"), EDGE_SCHEMA)?;
        Ok(Self {
            conn: Mutex::new(db.connect()?),
            journal: Mutex::new(db.connect_with("NORMAL")?),
            spool,
            max_spool_bytes,
        })
    }

    fn conn(&self) -> MutexGuard<'_, Connection> {
        self.conn.lock().expect("outbox connection poisoned")
    }

    /// Clip first (fsynced, atomic rename, directory fsynced), then the outbox row and the
    /// removal of the bundle's journal entries in one transaction. A crash in between leaves an
    /// orphan file, never a row pointing at a missing clip. Re-enqueueing an event_id is a no-op.
    pub fn enqueue(&self, b: &ClosedBundle, now: f64) -> Result<(), BoxError> {
        let used = self.spool_bytes()?;
        let needed = b.clip.len() as u64;
        if used.saturating_add(needed) > self.max_spool_bytes {
            return Err(Box::new(SpoolFull { used, max: self.max_spool_bytes, needed }));
        }
        let path = self.spool.join(format!("{}.mp4", b.meta.event_id));
        let tmp = path.with_extension("tmp");
        write_durably(&tmp, &b.clip)?;
        std::fs::rename(&tmp, &path)?;
        sync_dir(&self.spool)?;
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        tx.execute(
            "INSERT OR IGNORE INTO outbox (event_id, metadata_json, clip_path, clip_sha256, clip_size, state, next_attempt_at, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, 'PENDING', ?6, ?6)",
            params![
                b.meta.event_id.to_string(),
                serde_json::to_string(&b.meta)?,
                path.to_string_lossy(),
                hex::encode(Sha256::digest(&b.clip)),
                needed as i64,
                now
            ],
        )?;
        tx.execute("DELETE FROM open_frames WHERE event_id = ?1", [b.meta.event_id.to_string()])?;
        tx.commit()?;
        Ok(())
    }

    pub fn journal(&self, event_id: &Uuid, det: &RawDetection, arrival: f64) -> Result<(), BoxError> {
        self.journal.lock().expect("journal connection poisoned").execute(
            "INSERT INTO open_frames (event_id, detection_json, arrival) VALUES (?1, ?2, ?3)",
            params![event_id.to_string(), serde_json::to_string(det)?, arrival],
        )?;
        Ok(())
    }

    /// Open bundles recorded before a crash: `(event_id, frames, latest arrival)`.
    pub fn open_bundles(&self) -> Result<Vec<(Uuid, Vec<RawDetection>, f64)>, BoxError> {
        let conn = self.conn();
        let mut stmt = conn.prepare("SELECT event_id, detection_json, arrival FROM open_frames ORDER BY id")?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, f64>(2)?)))?;
        let mut grouped: Vec<(Uuid, Vec<RawDetection>, f64)> = Vec::new();
        for row in rows {
            let (id, json, arrival) = row?;
            let id: Uuid = id.parse()?;
            let det: RawDetection = serde_json::from_str(&json)?;
            match grouped.iter_mut().find(|(g, _, _)| *g == id) {
                Some((_, dets, last)) => {
                    dets.push(det);
                    *last = last.max(arrival);
                }
                None => grouped.push((id, vec![det], arrival)),
            }
        }
        Ok(grouped)
    }

    /// Rows due now. A schedule further out than `max_delay_s` can only come from the wall
    /// clock being stepped back (NTP fixing a drifted RTC), so it is treated as due.
    pub fn due(&self, now: f64, max_delay_s: f64, limit: usize) -> Result<Vec<OutboxRow>, BoxError> {
        let conn = self.conn();
        let mut stmt = conn.prepare(
            "SELECT metadata_json, clip_path, clip_sha256, clip_size, state, attempts, clip_uri FROM outbox
             WHERE state IN ('PENDING','CLIP_UPLOADED') AND (next_attempt_at <= ?1 OR next_attempt_at > ?1 + ?2)
             ORDER BY created_at, event_id LIMIT ?3",
        )?;
        let rows = stmt.query_map(params![now, max_delay_s, limit as i64], |r| {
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

    pub fn next_due_at(&self, now: f64, max_delay_s: f64) -> Result<Option<f64>, BoxError> {
        let sql = "SELECT MIN(CASE WHEN next_attempt_at > ?1 + ?2 THEN ?1 ELSE next_attempt_at END)
                   FROM outbox WHERE state IN ('PENDING','CLIP_UPLOADED')";
        Ok(self.conn().query_row(sql, params![now, max_delay_s], |r| r.get(0))?)
    }

    pub fn state_of(&self, event_id: &Uuid) -> Result<Option<OutboxState>, BoxError> {
        let s: Option<String> = self
            .conn()
            .query_row("SELECT state FROM outbox WHERE event_id = ?1", [event_id.to_string()], |r| r.get(0))
            .optional()?;
        Ok(s.as_deref().map(OutboxState::parse))
    }

    pub fn count(&self, state: OutboxState) -> Result<i64, BoxError> {
        let sql = "SELECT COUNT(*) FROM outbox WHERE state = ?1";
        Ok(self.conn().query_row(sql, [state.as_str()], |r| r.get(0))?)
    }

    /// Bundles still being retried.
    pub fn backlog(&self) -> Result<i64, BoxError> {
        let sql = "SELECT COUNT(*) FROM outbox WHERE state IN ('PENDING','CLIP_UPLOADED')";
        Ok(self.conn().query_row(sql, [], |r| r.get(0))?)
    }

    /// Bundles parked for a human: refused by the API or missing their clip.
    pub fn quarantined(&self) -> Result<i64, BoxError> {
        let sql = "SELECT COUNT(*) FROM outbox WHERE state IN ('REJECTED','LOST')";
        Ok(self.conn().query_row(sql, [], |r| r.get(0))?)
    }

    /// Bytes of clips still held on the device (everything not yet ACKED).
    pub fn spool_bytes(&self) -> Result<u64, BoxError> {
        let sql = "SELECT COALESCE(SUM(clip_size), 0) FROM outbox WHERE state != 'ACKED'";
        Ok(self.conn().query_row(sql, [], |r| r.get::<_, i64>(0))? as u64)
    }

    /// Send REJECTED bundles back to the retry loop, e.g. after a cloud-side fix.
    pub fn requeue_rejected(&self, now: f64) -> Result<usize, BoxError> {
        Ok(self.conn().execute(
            "UPDATE outbox SET state = CASE WHEN clip_uri IS NULL THEN 'PENDING' ELSE 'CLIP_UPLOADED' END,
               attempts = 0, next_attempt_at = ?1, last_error = NULL WHERE state = 'REJECTED'",
            [now],
        )?)
    }

    /// Forget ACKED rows older than `before` (their clips were deleted at ACK time).
    pub fn prune_acked(&self, before: f64) -> Result<usize, BoxError> {
        Ok(self.conn().execute("DELETE FROM outbox WHERE state = 'ACKED' AND acked_at < ?1", [before])?)
    }

    fn update(&self, sql: &str, params: impl rusqlite::Params) -> Result<(), BoxError> {
        self.conn().execute(sql, params)?;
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
    /// Longest single bundle; longer incidents ship as chained segments.
    pub max_bundle_duration: Duration,
    pub model_version: String,
    pub agent_version: String,
    pub base_delay_s: f64,
    pub max_delay_s: f64,
    /// Defaults to a per-store, per-process value. Set it only to make tests reproducible.
    pub jitter_seed: u64,
    pub heartbeat_interval_s: f64,
    pub acked_retention_s: f64,
    pub max_spool_bytes: u64,
}

impl EdgeConfig {
    pub fn new(tenant_id: &str, store_id: &str, data_dir: impl Into<PathBuf>) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            store_id: store_id.into(),
            data_dir: data_dir.into(),
            bundle_window: Duration::from_secs(5),
            max_bundle_duration: Duration::from_secs(60),
            model_version: "cv-detector-1.4.2".into(),
            agent_version: concat!("e2c-edge-", env!("CARGO_PKG_VERSION")).into(),
            base_delay_s: 0.5,
            max_delay_s: 30.0,
            jitter_seed: fleet_seed(tenant_id, store_id),
            heartbeat_interval_s: 15.0,
            acked_retention_s: 7.0 * 86_400.0,
            max_spool_bytes: 20 * 1024 * 1024 * 1024,
        }
    }
}

/// Why one bundle could not be delivered on this attempt.
enum Failure {
    Net(TransportError),
    ClipLost(String),
}

pub struct EdgeAgent<T: Transport> {
    pub cfg: EdgeConfig,
    pub outbox: EdgeOutbox,
    bundler: EventBundler,
    transport: T,
    metrics: Arc<Metrics>,
    clock: Arc<dyn Clock>,
    rng: SplitMix64,
    last_heartbeat: Option<f64>,
}

impl<T: Transport> EdgeAgent<T> {
    /// Opening an agent on an existing data dir resumes its outbox and re-opens the bundles
    /// that were still collecting frames: this is crash recovery.
    pub fn open(cfg: EdgeConfig, transport: T, metrics: Arc<Metrics>, clock: Arc<dyn Clock>) -> Result<Self, BoxError> {
        check_id("tenant_id", &cfg.tenant_id)?;
        check_id("store_id", &cfg.store_id)?;
        let mut bundler = EventBundler::new(&cfg.tenant_id, &cfg.store_id, cfg.bundle_window, &cfg.model_version)
            .with_max_duration(cfg.max_bundle_duration);
        let outbox = EdgeOutbox::open_with_quota(&cfg.data_dir, cfg.max_spool_bytes)?;
        for (event_id, frames, last_seen) in outbox.open_bundles()? {
            bundler.restore(event_id, frames, to_datetime(last_seen));
        }
        let agent = Self {
            outbox,
            bundler,
            rng: SplitMix64::new(cfg.jitter_seed),
            cfg,
            transport,
            metrics,
            clock,
            last_heartbeat: None,
        };
        agent.publish_gauges()?;
        Ok(agent)
    }

    fn labels(&self) -> [(&str, &str); 2] {
        [("tenant_id", self.cfg.tenant_id.as_str()), ("store_id", self.cfg.store_id.as_str())]
    }

    /// Feed one raw detection. Detections from another store are an error (misrouted camera).
    /// Out-of-contract values are coerced so one bad frame cannot get a whole incident refused.
    pub fn observe(&mut self, mut det: RawDetection) -> Result<(), BoxError> {
        if det.store_id != self.cfg.store_id {
            let msg =
                format!("detection for store {:?} sent to the agent of store {:?}", det.store_id, self.cfg.store_id);
            return Err(msg.into());
        }
        if det.confidence.is_nan() {
            self.drop_frame("confidence is NaN");
            return Ok(());
        }
        det.confidence = det.confidence.clamp(0.0, 1.0);
        det.camera_id = sanitize_id(&det.camera_id);
        det.track_id = sanitize_id(&det.track_id);
        det.label = sanitize_id(&det.label);

        let now = self.clock.now();
        let outcome = self.bundler.add_at(det.clone(), to_datetime(now));
        if let Some(b) = outcome.closed {
            self.persist(&b)?;
        }
        match outcome.joined {
            Some(id) => self.outbox.journal(&id, &det, now)?,
            None => self.drop_frame("stale or late frame"),
        }
        self.flush(false)?;
        Ok(())
    }

    fn drop_frame(&self, why: &str) {
        self.metrics.edge_late_frames_dropped_total.inc(&self.labels());
        debug!(tenant_id = %self.cfg.tenant_id, store_id = %self.cfg.store_id, reason = why, "frame dropped");
    }

    fn persist(&self, b: &ClosedBundle) -> Result<(), BoxError> {
        b.meta.validate()?; // never ship what the cloud is guaranteed to refuse
        self.outbox.enqueue(b, self.clock.now())?;
        self.publish_gauges()
    }

    /// Persist closed bundles: idle ones, or everything still open when `force` (shutdown).
    pub fn flush(&mut self, force: bool) -> Result<Vec<Uuid>, BoxError> {
        let closed = self.bundler.flush(to_datetime(self.clock.now()), force);
        for b in &closed {
            self.persist(b)?;
        }
        Ok(closed.into_iter().map(|b| b.meta.event_id).collect())
    }

    pub fn backlog(&self) -> Result<i64, BoxError> {
        self.outbox.backlog()
    }

    /// One pass: close idle bundles, try everything due, report health. A failure local to one
    /// bundle (missing clip, disk error) is recorded on that bundle and never stops the others.
    /// Returns how many bundles were ACKED.
    pub async fn process_due(&mut self) -> Result<usize, BoxError> {
        self.flush(false)?;
        let mut acked = 0;
        for row in self.outbox.due(self.clock.now(), self.cfg.max_delay_s, 100)? {
            let attempt = row.attempts + 1;
            let id = row.meta.event_id.to_string();
            match self.deliver(&row).await {
                Ok(done) => acked += usize::from(done),
                Err(e) => {
                    self.metrics.edge_local_errors_total.inc(&self.labels());
                    error!(tenant_id = %self.cfg.tenant_id, store_id = %self.cfg.store_id, event_id = %id, attempt,
                           error = %e, "local error delivering bundle, will retry");
                    let _ = self.outbox.update(
                        "UPDATE outbox SET attempts = ?2, next_attempt_at = ?3, last_error = ?4 WHERE event_id = ?1",
                        params![id, attempt, self.clock.now() + self.cfg.max_delay_s, e.to_string()],
                    );
                }
            }
        }
        self.publish_gauges()?;
        self.maybe_heartbeat().await;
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
            let next = self.outbox.next_due_at(now, self.cfg.max_delay_s)?.unwrap_or(deadline).min(deadline);
            self.clock.sleep(next - now).await;
        }
    }

    /// Put REJECTED bundles back into the retry loop (after fixing whatever refused them).
    pub fn requeue_rejected(&self) -> Result<usize, BoxError> {
        let n = self.outbox.requeue_rejected(self.clock.now())?;
        self.publish_gauges()?;
        Ok(n)
    }

    async fn deliver(&mut self, row: &OutboxRow) -> Result<bool, BoxError> {
        let attempt = row.attempts + 1;
        let m = &row.meta;
        let id = m.event_id.to_string();

        let outcome = match self.two_phase_handoff(row, attempt).await? {
            Ok(r) if r.event_id == m.event_id && r.tenant_id == m.tenant_id => Ok(r),
            Ok(_) => Err(Failure::Net(TransportError::Network("receipt does not match this event".into()))),
            Err(e) => Err(e),
        };

        match outcome {
            Ok(receipt) => {
                self.outbox.update(
                    "UPDATE outbox SET state = 'ACKED', receipt_json = ?2, acked_at = ?3, attempts = ?4, last_error = NULL WHERE event_id = ?1",
                    params![id, serde_json::to_string(&receipt)?, self.clock.now(), attempt],
                )?;
                let _ = std::fs::remove_file(&row.clip_path); // the cloud holds a verified copy now
                info!(tenant_id = %m.tenant_id, store_id = %m.store_id, event_id = %id, attempt, "bundle acked");
                Ok(true)
            }
            Err(Failure::ClipLost(why)) => {
                self.outbox.update(
                    "UPDATE outbox SET state = 'LOST', attempts = ?2, last_error = ?3 WHERE event_id = ?1",
                    params![id, attempt, why],
                )?;
                self.metrics.edge_clips_lost_total.inc(&self.labels());
                error!(tenant_id = %m.tenant_id, store_id = %m.store_id, event_id = %id, attempt, error = %why,
                       "clip lost before upload, bundle parked as LOST");
                Ok(false)
            }
            Err(Failure::Net(TransportError::Rejected { status, body })) => {
                self.outbox.update(
                    "UPDATE outbox SET state = 'REJECTED', attempts = ?2, last_error = ?3 WHERE event_id = ?1",
                    params![id, attempt, format!("HTTP {status}: {body}")],
                )?;
                self.metrics.edge_rejected_total.inc(&self.labels());
                error!(tenant_id = %m.tenant_id, store_id = %m.store_id, event_id = %id, attempt, status,
                       "bundle rejected, quarantined");
                Ok(false)
            }
            Err(Failure::Net(e)) => {
                let delay = backoff_delay(attempt, self.cfg.base_delay_s, self.cfg.max_delay_s, &mut self.rng);
                // ClipMissing means phase A must run again; anything else keeps the current phase.
                let reset = matches!(e, TransportError::ClipMissing);
                self.outbox.update(
                    "UPDATE outbox SET attempts = ?2, next_attempt_at = ?3, last_error = ?4,
                       state = CASE WHEN ?5 THEN 'PENDING' ELSE state END WHERE event_id = ?1",
                    params![id, attempt, self.clock.now() + delay, e.to_string(), reset],
                )?;
                self.metrics.upload_retries_total.inc(&self.labels());
                warn!(tenant_id = %m.tenant_id, store_id = %m.store_id, event_id = %id, attempt, retry_in_s = delay,
                      error = %e, "delivery failed, will retry");
                Ok(false)
            }
        }
    }

    /// Phase A (deterministic clip key) then phase B (idempotent metadata POST).
    /// Outer Result: local I/O or database failures. Inner Result: delivery outcome.
    async fn two_phase_handoff(
        &self,
        row: &OutboxRow,
        attempt: u32,
    ) -> Result<Result<UploadReceipt, Failure>, BoxError> {
        let m = &row.meta;
        let clip_uri = match (row.state, &row.clip_uri) {
            (OutboxState::ClipUploaded, Some(uri)) => uri.clone(),
            _ => {
                let key = ObjectStorage::key_for(&m.tenant_id, &m.store_id, &m.event_id);
                let clip = match std::fs::read(&row.clip_path) {
                    Ok(c) => c,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        let why = format!("spool file {} is gone", row.clip_path.display());
                        return Ok(Err(Failure::ClipLost(why)));
                    }
                    Err(e) => return Err(e.into()),
                };
                if hex::encode(Sha256::digest(&clip)) != row.clip_sha256 {
                    return Ok(Err(Failure::ClipLost("spool file no longer matches its checksum".into())));
                }
                match self.transport.put_clip(&key, &clip).await {
                    Ok(uri) => {
                        self.outbox.update(
                            "UPDATE outbox SET state = 'CLIP_UPLOADED', clip_uri = ?2 WHERE event_id = ?1",
                            params![m.event_id.to_string(), uri],
                        )?;
                        uri
                    }
                    Err(e) => return Ok(Err(Failure::Net(e))),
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
        Ok(self.transport.post_event(&req, attempt).await.map_err(Failure::Net))
    }

    async fn maybe_heartbeat(&mut self) {
        let now = self.clock.now();
        if self.last_heartbeat.is_some_and(|t| (0.0..self.cfg.heartbeat_interval_s).contains(&(now - t))) {
            return;
        }
        self.last_heartbeat = Some(now);
        let _ = self.outbox.prune_acked(now - self.cfg.acked_retention_s);
        let labels = self.labels();
        let counter = |f: &Family| f.value(&labels) as u64;
        let hb = EdgeHeartbeat {
            schema_version: SCHEMA_VERSION.into(),
            tenant_id: self.cfg.tenant_id.clone(),
            store_id: self.cfg.store_id.clone(),
            agent_version: self.cfg.agent_version.clone(),
            backlog: self.outbox.backlog().unwrap_or(0) as u64,
            quarantined: self.outbox.quarantined().unwrap_or(0) as u64,
            upload_retries_total: counter(&self.metrics.upload_retries_total),
            rejected_total: counter(&self.metrics.edge_rejected_total),
            clips_lost_total: counter(&self.metrics.edge_clips_lost_total),
            late_frames_dropped_total: counter(&self.metrics.edge_late_frames_dropped_total),
            sent_at: to_datetime(now),
        };
        if let Err(e) = self.transport.heartbeat(&hb).await {
            debug!(tenant_id = %hb.tenant_id, store_id = %hb.store_id, error = %e, "heartbeat not delivered");
        }
    }

    /// `edge_outbox_backlog` counts every bundle still on the device (retrying or parked);
    /// `edge_outbox_quarantined` isolates the parked ones that need a human.
    fn publish_gauges(&self) -> Result<(), BoxError> {
        let (backlog, quarantined) = (self.outbox.backlog()?, self.outbox.quarantined()?);
        self.metrics.edge_outbox_backlog.set((backlog + quarantined) as f64, &self.labels());
        self.metrics.edge_outbox_quarantined.set(quarantined as f64, &self.labels());
        Ok(())
    }
}
