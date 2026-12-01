//! Edge agent unit behaviour: semantic bundling, backoff, ACK discipline, crash recovery.

mod common;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use common::*;
use e2c::contracts::{IngestRequest, UploadReceipt};
use e2c::edge_agent::{EventBundler, OutboxState, SplitMix64, Transport, TransportError, backoff_delay};
use uuid::Uuid;

#[test]
fn bundler_collapses_frames_per_track_and_window() {
    let mut b = EventBundler::new("tenant-a", "store-001", Duration::from_secs(5), "cv-1");
    let mut frames = incident("store-001", "cam-1", "track-1", t0(), 40, "skip_scan");
    frames.extend(incident("store-001", "cam-1", "track-2", t0(), 30, "shoplifting")); // concurrent track
    frames.extend(incident("store-001", "cam-1", "track-1", t0() + chrono::Duration::seconds(60), 35, "skip_scan")); // same track, later
    frames.sort_by_key(|d| d.ts);
    let mut closed: Vec<_> = frames.into_iter().filter_map(|d| b.add(d)).collect();
    closed.extend(b.flush(t0(), true));

    assert_eq!(closed.len(), 3, "105 frames -> 3 incidents");
    let counts: Vec<_> = closed.iter().map(|c| (c.meta.track_id.as_str(), c.meta.frame_count)).collect();
    assert!(
        counts.contains(&("track-1", 40)) && counts.contains(&("track-2", 30)) && counts.contains(&("track-1", 35))
    );
    let ids: std::collections::HashSet<_> = closed.iter().map(|c| c.meta.event_id).collect();
    assert_eq!(ids.len(), 3, "one immutable event_id per incident");
}

#[test]
fn backoff_is_exponential_jittered_and_capped() {
    let mut rng = SplitMix64::new(7);
    for attempt in 1..=12 {
        let cap = (0.5 * 2f64.powi(attempt as i32 - 1)).min(30.0);
        for _ in 0..50 {
            let d = backoff_delay(attempt, 0.5, 30.0, &mut rng);
            assert!(d >= cap / 2.0 && d <= cap, "attempt {attempt}: {d} outside [{}, {cap}]", cap / 2.0);
        }
    }
    let a: Vec<_> = (0..5).map(|_| backoff_delay(4, 0.5, 30.0, &mut rng)).collect();
    assert!(a.windows(2).any(|w| w[0] != w[1]), "jitter actually varies");
}

/// A transport whose phase B answers are scripted, to check the ACK discipline.
struct Scripted {
    answers: std::sync::Mutex<Vec<Result<Option<Uuid>, TransportError>>>,
}

impl Transport for Scripted {
    async fn put_clip(&self, key: &str, _: &[u8]) -> Result<String, TransportError> {
        Ok(format!("objstore://incident-clips/{key}"))
    }
    async fn post_event(&self, req: &IngestRequest, _: u32) -> Result<UploadReceipt, TransportError> {
        let answer = self.answers.lock().unwrap().remove(0)?;
        Ok(UploadReceipt {
            schema_version: "1.0".into(),
            receipt_id: Uuid::new_v4(),
            tenant_id: req.bundle.tenant_id.clone(),
            event_id: answer.unwrap_or(req.bundle.event_id), // Some(other) = receipt for a different event
            clip_uri: req.clip_uri.clone(),
            ingested_at: chrono::Utc::now(),
        })
    }
}

#[tokio::test]
async fn never_acks_without_a_matching_200_receipt() {
    let cloud = Cloud::start().await;
    let transport = Arc::new(Scripted {
        answers: std::sync::Mutex::new(vec![
            Err(TransportError::Network("HTTP 503".into())),
            Ok(Some(Uuid::new_v4())), // 200 but for someone else's event
            Ok(None),                 // the real ACK
        ]),
    });
    let clock = FakeClock::new();
    let mut edge = cloud.agent("tenant-a", "store-001", transport, clock.clone());
    for d in incident("store-001", "cam-1", "track-1", t0(), 30, "skip_scan") {
        edge.observe(d).unwrap();
    }
    let id = edge.flush(true).unwrap()[0];

    edge.process_due().await.unwrap();
    assert_eq!(edge.outbox.state_of(&id).unwrap(), Some(OutboxState::ClipUploaded), "503 is not an ACK");
    assert_eq!(edge.process_due().await.unwrap(), 0, "not due yet: backoff respected");
    clock.advance(1.0);
    edge.process_due().await.unwrap();
    assert_eq!(edge.outbox.state_of(&id).unwrap(), Some(OutboxState::ClipUploaded), "mismatched receipt is not an ACK");
    clock.advance(1.0);
    assert_eq!(edge.process_due().await.unwrap(), 1);
    assert_eq!(edge.outbox.state_of(&id).unwrap(), Some(OutboxState::Acked));
    assert_eq!(cloud.metrics.upload_retries_total.total(), 2.0);
}

#[tokio::test]
async fn crash_between_phases_resumes_at_phase_b() {
    let cloud = Cloud::start().await;
    let clock = FakeClock::new();
    let net = cloud.network();
    net.script_posts(&[Fault::DropRequest]);
    let id = {
        let mut edge = cloud.agent("tenant-a", "store-001", net.clone(), clock.clone());
        for d in incident("store-001", "cam-1", "track-1", t0(), 30, "skip_scan") {
            edge.observe(d).unwrap();
        }
        let id = edge.flush(true).unwrap()[0];
        edge.process_due().await.unwrap();
        assert_eq!(edge.outbox.state_of(&id).unwrap(), Some(OutboxState::ClipUploaded));
        id
    }; // crash
    let mut edge = cloud.agent("tenant-a", "store-001", net.clone(), clock);
    assert_eq!(edge.drain(60.0).await.unwrap(), 0);
    assert_eq!(edge.outbox.state_of(&id).unwrap(), Some(OutboxState::Acked));
    assert_eq!(net.put_calls.load(Ordering::SeqCst), 1, "clip uploaded once");
    assert_eq!(cloud.metrics.events_ingested_total.total(), 1.0);
}

#[tokio::test]
async fn lost_clip_is_reuploaded_after_409() {
    let cloud = Cloud::start().await;
    let net = cloud.network();
    net.script_puts(&[Fault::DropResponse]); // upload lands, edge sees a reset: retry rewrites the same key
    net.script_posts(&[Fault::DropRequest]);
    let clock = FakeClock::new();
    let mut edge = cloud.agent("tenant-a", "store-001", net.clone(), clock.clone());
    for d in incident("store-001", "cam-1", "track-1", t0(), 30, "skip_scan") {
        edge.observe(d).unwrap();
    }
    let id = edge.flush(true).unwrap()[0];
    edge.process_due().await.unwrap(); // put: response dropped
    clock.advance(1.0);
    edge.process_due().await.unwrap(); // put ok, post dropped
    assert_eq!(edge.outbox.state_of(&id).unwrap(), Some(OutboxState::ClipUploaded));
    assert_eq!(net.put_calls.load(Ordering::SeqCst), 2, "idempotent re-upload to the deterministic key");

    // The object disappears before phase B (lifecycle rule, wrong bucket, restore from backup...).
    let key = e2c::object_storage::ObjectStorage::key_for("tenant-a", "store-001", &id);
    std::fs::remove_file(cloud.dir.path().join("cloud/objects").join(&key)).unwrap();

    assert_eq!(edge.drain(60.0).await.unwrap(), 0);
    assert_eq!(net.put_calls.load(Ordering::SeqCst), 3, "409 sent the bundle back to phase A");
    assert!(cloud.state.storage.exists(&key));
    assert_eq!(edge.outbox.state_of(&id).unwrap(), Some(OutboxState::Acked));
    assert_eq!(cloud.metrics.events_ingested_total.total(), 1.0);
}

#[tokio::test]
async fn non_retryable_rejection_is_quarantined_not_retried() {
    let cloud = Cloud::start().await;
    let transport = Arc::new(Scripted {
        answers: std::sync::Mutex::new(vec![Err(TransportError::Rejected { status: 422, body: "schema".into() })]),
    });
    let mut edge = cloud.agent("tenant-a", "store-001", transport, FakeClock::new());
    for d in incident("store-001", "cam-1", "track-1", t0(), 30, "skip_scan") {
        edge.observe(d).unwrap();
    }
    let id = edge.flush(true).unwrap()[0];
    assert_eq!(edge.drain(60.0).await.unwrap(), 0, "rejected bundles leave the retry backlog");
    assert_eq!(edge.outbox.state_of(&id).unwrap(), Some(OutboxState::Rejected));
    assert_eq!(edge.outbox.count(OutboxState::Rejected).unwrap(), 1, "kept locally for inspection");
    assert_eq!(cloud.metrics.edge_rejected_total.total(), 1.0);
    assert_eq!(cloud.metrics.upload_retries_total.total(), 0.0);
}
