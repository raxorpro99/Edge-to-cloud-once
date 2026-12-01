//! Outbox dispatcher: moves committed events into isolated per-tenant investigator queues.
//!
//! * Fairness: each round visits every tenant with pending work and takes at most
//!   `per_tenant_quota` rows from it, so a backlogged tenant cannot starve the others.
//! * Exactly-once effect: every row transition is conditional on `status = 'PENDING'` and
//!   happens in one transaction with the queue insert, and the queue's `(tenant_id, event_id)`
//!   key absorbs any redelivery. Several dispatchers can run at once.
//! * DLQ is for poison pills only: payloads the consumer cannot process after
//!   `max_attempts`. A dependency outage (object storage down) pauses the round instead and
//!   never counts toward the DLQ. Network retries and offline buffering never reach it either.

use std::sync::Arc;

use chrono::Utc;
use rusqlite::params;
use sha2::{Digest, Sha256};
use tracing::{error, warn};
use uuid::Uuid;

use crate::cloud_api::{CloudStore, StoreError};
use crate::contracts::{IngestRequest, InvestigatorQueueItem, SCHEMA_VERSION, Validate};
use crate::metrics::Metrics;
use crate::object_storage::ObjectStorage;

const QUEUE_NS: Uuid = Uuid::from_u128(0x0b7e_4a51_93c2_4d6f_8e10_aa21_bb32_cc43);

#[derive(Debug, Clone)]
pub struct DispatcherConfig {
    pub per_tenant_quota: usize,
    pub max_attempts: u32,
    /// Two queue items on the same store/camera/track closer than this are flagged as
    /// semantic duplicates (broken event_id generation at the edge). Keep it equal to the
    /// edge bundle window.
    pub semantic_window_us: i64,
}

impl Default for DispatcherConfig {
    fn default() -> Self {
        Self { per_tenant_quota: 10, max_attempts: 3, semantic_window_us: 5_000_000 }
    }
}

/// Why the consumer step failed. Only `Poison` counts toward the DLQ.
#[derive(Debug, Clone, PartialEq)]
pub enum ConsumerError {
    /// The payload itself is unprocessable: retrying cannot help.
    Poison(String),
    /// A dependency is unavailable: retry later without spending an attempt.
    Transient(String),
}

/// The consumer step: turn a committed payload into a reviewable item, verifying the clip
/// end to end.
pub fn build_queue_item(payload: &str, storage: &ObjectStorage) -> Result<InvestigatorQueueItem, ConsumerError> {
    let poison = ConsumerError::Poison;
    let req: IngestRequest = serde_json::from_str(payload).map_err(|e| poison(format!("unparseable payload: {e}")))?;
    req.validate().map_err(|e| poison(e.to_string()))?;
    let key = storage.key_from_uri(&req.clip_uri).ok_or_else(|| poison("clip_uri outside bucket".into()))?;
    let clip = match storage.get(&key) {
        Ok(c) => c,
        // The API verified this object at ingest. If the store itself is unreachable, wait.
        Err(e) if !storage.is_available() => {
            return Err(ConsumerError::Transient(format!("object storage unavailable: {e}")));
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(poison("clip deleted after ingest".into())),
        Err(e) => return Err(ConsumerError::Transient(format!("clip unreadable: {e}"))),
    };
    if hex::encode(Sha256::digest(&clip)) != req.clip_sha256 {
        return Err(poison("clip checksum mismatch".into()));
    }
    let b = req.bundle;
    Ok(InvestigatorQueueItem {
        schema_version: SCHEMA_VERSION.into(),
        queue_item_id: Uuid::new_v5(&QUEUE_NS, format!("{}/{}", b.tenant_id, b.event_id).as_bytes()),
        tenant_id: b.tenant_id,
        event_id: b.event_id,
        store_id: b.store_id,
        camera_id: b.camera_id,
        track_id: b.track_id,
        incident_type: b.incident_type,
        started_at: b.started_at,
        ended_at: b.ended_at,
        frame_count: b.frame_count,
        max_confidence: b.max_confidence,
        clip_uri: req.clip_uri,
        enqueued_at: Utc::now(),
    })
}

struct Pending {
    id: i64,
    event_id: String,
    payload: String,
    attempts: u32,
}

pub struct Dispatcher {
    store: Arc<CloudStore>,
    storage: ObjectStorage,
    metrics: Arc<Metrics>,
    pub cfg: DispatcherConfig,
    round: usize,
    /// Set when the last round stopped early on a dependency outage. Callers back off.
    pub paused: Option<String>,
}

impl Dispatcher {
    pub fn new(store: Arc<CloudStore>, storage: ObjectStorage, metrics: Arc<Metrics>, cfg: DispatcherConfig) -> Self {
        Self { store, storage, metrics, cfg, round: 0, paused: None }
    }

    /// One fair round across tenants. Returns the number of rows that made progress
    /// (dispatched, or a poison attempt recorded). Stops early on a dependency outage.
    pub fn run_once(&mut self) -> Result<usize, StoreError> {
        self.paused = None;
        let conn = self.store.db.connect()?;
        let mut tenants: Vec<String> = conn
            .prepare("SELECT DISTINCT tenant_id FROM outbox_queue WHERE status = 'PENDING' ORDER BY tenant_id")?
            .query_map([], |r| r.get(0))?
            .collect::<Result<_, _>>()?;
        if tenants.is_empty() {
            return Ok(0);
        }
        let shift = self.round % tenants.len();
        tenants.rotate_left(shift); // nobody is always first
        self.round += 1;

        let mut progressed = 0;
        for tenant in &tenants {
            let batch: Vec<Pending> = conn
                .prepare(
                    "SELECT id, event_id, payload_json, attempts FROM outbox_queue
                     WHERE tenant_id = ?1 AND status = 'PENDING' ORDER BY id LIMIT ?2",
                )?
                .query_map(params![tenant, self.cfg.per_tenant_quota as i64], |r| {
                    Ok(Pending { id: r.get(0)?, event_id: r.get(1)?, payload: r.get(2)?, attempts: r.get(3)? })
                })?
                .collect::<Result<_, _>>()?;
            for row in batch {
                match build_queue_item(&row.payload, &self.storage) {
                    Ok(item) => self.enqueue(tenant, &row, &item)?,
                    Err(ConsumerError::Poison(reason)) => self.record_poison(tenant, &row, &reason)?,
                    Err(ConsumerError::Transient(reason)) => {
                        self.metrics.dispatcher_transient_errors_total.inc(&[]);
                        warn!(tenant_id = %tenant, event_id = %row.event_id, attempt = row.attempts, error = %reason,
                              "dependency unavailable, pausing dispatch round");
                        self.paused = Some(reason);
                        return Ok(progressed);
                    }
                }
                progressed += 1;
            }
        }
        Ok(progressed)
    }

    /// Run rounds until nothing makes progress, a dependency is down, or `max_rounds`.
    /// Returns total rows that made progress.
    pub fn drain(&mut self, max_rounds: usize) -> Result<usize, StoreError> {
        let mut total = 0;
        for _ in 0..max_rounds {
            let n = self.run_once()?;
            total += n;
            if n == 0 || self.paused.is_some() {
                break;
            }
        }
        Ok(total)
    }

    fn enqueue(&self, tenant: &str, row: &Pending, item: &InvestigatorQueueItem) -> Result<(), StoreError> {
        let (start, end) = (micros(&item.started_at), micros(&item.ended_at));
        let w = self.cfg.semantic_window_us;
        let item_json = serde_json::to_string(item)?;
        let claimed: Option<i64> = self.store.db.transaction(|tx| {
            // Claim first: if another dispatcher already moved this row, do nothing at all.
            if tx.execute(
                "UPDATE outbox_queue SET status = 'DISPATCHED' WHERE id = ?1 AND status = 'PENDING'",
                [row.id],
            )? == 0
            {
                return Ok::<_, StoreError>(None);
            }
            let overlaps: i64 = tx.query_row(
                "SELECT COUNT(*) FROM investigator_queue
                 WHERE tenant_id = ?1 AND store_id = ?2 AND camera_id = ?3 AND track_id = ?4 AND event_id != ?5
                   AND started_us <= ?7 + ?8 AND ended_us >= ?6 - ?8",
                params![tenant, item.store_id, item.camera_id, item.track_id, row.event_id, start, end, w],
                |r| r.get(0),
            )?;
            tx.execute(
                "INSERT OR IGNORE INTO investigator_queue
                   (tenant_id, event_id, store_id, camera_id, track_id, started_us, ended_us, item_json, seq)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    tenant,
                    row.event_id,
                    item.store_id,
                    item.camera_id,
                    item.track_id,
                    start,
                    end,
                    item_json,
                    row.id
                ],
            )?;
            Ok(Some(overlaps))
        })?;
        if claimed.is_some_and(|n| n > 0) {
            // Still enqueued (a human can judge), but this is the "broken key generation" signal.
            self.metrics.semantic_duplicates_total.inc(&[("tenant_id", tenant), ("store_id", &item.store_id)]);
            warn!(tenant_id = %tenant, store_id = %item.store_id, event_id = %row.event_id,
                  "queue item overlaps an existing incident under a different event_id");
        }
        Ok(())
    }

    fn record_poison(&self, tenant: &str, row: &Pending, reason: &str) -> Result<(), StoreError> {
        let attempts = row.attempts + 1;
        let dead = attempts >= self.cfg.max_attempts;
        let store_id =
            serde_json::from_str::<IngestRequest>(&row.payload).map(|r| r.bundle.store_id).unwrap_or_default();
        let changed = self.store.db.transaction(|tx| {
            let changed = tx.execute(
                "UPDATE outbox_queue SET attempts = ?2, last_error = ?3,
                   status = CASE WHEN ?4 THEN 'DEAD' ELSE status END
                 WHERE id = ?1 AND status = 'PENDING' AND attempts = ?5",
                params![row.id, attempts, reason, dead, row.attempts],
            )?;
            if changed == 1 && dead {
                tx.execute(
                    "INSERT OR IGNORE INTO dlq (tenant_id, event_id, payload_json, error, attempts, dead_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![tenant, row.event_id, row.payload, reason, attempts, Utc::now().to_rfc3339()],
                )?;
            }
            Ok::<_, StoreError>(changed)
        })?;
        if changed == 0 {
            return Ok(()); // another dispatcher handled this attempt
        }
        if dead {
            self.metrics.dlq_messages_total.inc(&[("tenant_id", tenant)]);
            error!(tenant_id = %tenant, store_id = %store_id, event_id = %row.event_id, attempt = attempts,
                   error = %reason, "poison pill moved to DLQ");
        } else {
            warn!(tenant_id = %tenant, store_id = %store_id, event_id = %row.event_id, attempt = attempts,
                  error = %reason, "consumer failed, will retry");
        }
        Ok(())
    }
}

fn micros(t: &chrono::DateTime<Utc>) -> i64 {
    t.timestamp_micros()
}
