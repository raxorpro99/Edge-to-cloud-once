//! Contract tests: the API enforces the wire contract and the handoff preconditions.

mod common;

use common::*;
use e2c::contracts::{InvestigatorQueueItem, Validate};
use serde_json::json;

#[tokio::test]
async fn valid_request_is_accepted_and_replayed_with_same_receipt() {
    let cloud = Cloud::start().await;
    let req = committed_clip_request(&cloud, "tenant-a", "store-001", "track-1", t0());
    let body = serde_json::to_value(&req).unwrap();
    let key = req.bundle.event_id.to_string();

    let first = post(&cloud, &body, &key).await;
    assert_eq!(first.status(), 200);
    assert!(!first.headers().contains_key("idempotent-replayed"));
    let first: serde_json::Value = first.json().await.unwrap();

    let again = post(&cloud, &body, &key).await;
    assert_eq!(again.headers()["idempotent-replayed"], "true");
    assert_eq!(again.json::<serde_json::Value>().await.unwrap(), first, "original receipt, byte for byte");
}

#[tokio::test]
async fn unknown_major_version_is_rejected_minor_with_extra_fields_accepted() {
    let cloud = Cloud::start().await;
    let req = committed_clip_request(&cloud, "tenant-a", "store-001", "track-1", t0());
    let key = req.bundle.event_id.to_string();

    let mut v2 = serde_json::to_value(&req).unwrap();
    v2["schema_version"] = json!("2.0");
    assert_eq!(post(&cloud, &v2, &key).await.status(), 422, "schema drift is refused, not half-parsed");

    let mut v11 = serde_json::to_value(&req).unwrap();
    v11["schema_version"] = json!("1.1");
    v11["bundle"]["schema_version"] = json!("1.1");
    v11["bundle"]["new_optional_field"] = json!("added in 1.1");
    assert_eq!(post(&cloud, &v11, &key).await.status(), 200, "additive minor change is tolerated");
}

#[tokio::test]
async fn handoff_preconditions_are_enforced() {
    let cloud = Cloud::start().await;
    let req = committed_clip_request(&cloud, "tenant-a", "store-001", "track-1", t0());
    let body = serde_json::to_value(&req).unwrap();
    let key = req.bundle.event_id.to_string();

    assert_eq!(post(&cloud, &body, "some-other-key").await.status(), 422, "Idempotency-Key must equal event_id");

    let mut foreign = body.clone();
    foreign["clip_uri"] = json!(req.clip_uri.replace("tenant-a/", "tenant-b/"));
    assert_eq!(post(&cloud, &foreign, &key).await.status(), 422, "cannot point at another tenant's object");

    let missing = committed_clip_request(&cloud, "tenant-a", "store-001", "track-2", t0());
    let path =
        cloud.dir.path().join("cloud/objects").join(cloud.state.storage.key_from_uri(&missing.clip_uri).unwrap());
    std::fs::remove_file(path).unwrap();
    let status =
        post(&cloud, &serde_json::to_value(&missing).unwrap(), &missing.bundle.event_id.to_string()).await.status();
    assert_eq!(status, 409, "phase B before phase A");

    let mut malformed = body.clone();
    malformed["clip_sha256"] = json!("not-a-hash");
    assert_eq!(post(&cloud, &malformed, &key).await.status(), 422);
}

#[tokio::test]
async fn reusing_a_key_with_a_different_payload_is_refused() {
    let cloud = Cloud::start().await;
    let req = committed_clip_request(&cloud, "tenant-a", "store-001", "track-1", t0());
    let key = req.bundle.event_id.to_string();
    let body = serde_json::to_value(&req).unwrap();
    assert_eq!(post(&cloud, &body, &key).await.status(), 200);

    let mut tampered = body.clone();
    tampered["bundle"]["incident_type"] = json!("shoplifting");
    assert_eq!(post(&cloud, &tampered, &key).await.status(), 422);
    assert_eq!(cloud.metrics.events_deduplicated_total.total(), 0.0);
}

#[test]
fn ids_cannot_escape_object_keys() {
    let mut req_bundle = serde_json::from_value::<e2c::contracts::BundleMetadata>(json!({
        "schema_version": "1.0", "event_id": uuid::Uuid::nil(), "tenant_id": "tenant-a", "store_id": "store-001",
        "camera_id": "cam-1", "track_id": "t1", "incident_type": "skip_scan",
        "started_at": "2025-12-01T00:00:00Z", "ended_at": "2025-12-01T00:00:03Z",
        "frame_count": 30, "max_confidence": 0.9, "model_version": "cv-1"
    }))
    .unwrap();
    assert!(req_bundle.validate().is_ok());
    for bad in ["../etc", "a/b", "", ".hidden"] {
        req_bundle.store_id = bad.into();
        assert!(req_bundle.validate().is_err(), "{bad:?} must be rejected");
    }
}

#[test]
fn queue_items_are_strict() {
    let item = json!({
        "schema_version": "1.0", "queue_item_id": uuid::Uuid::nil(), "tenant_id": "a", "event_id": uuid::Uuid::nil(),
        "store_id": "s", "camera_id": "c", "track_id": "t", "incident_type": "x",
        "started_at": "2025-12-01T00:00:00Z", "ended_at": "2025-12-01T00:00:00Z", "frame_count": 1,
        "max_confidence": 0.5, "clip_uri": "u", "enqueued_at": "2025-12-01T00:00:00Z", "surprise": true
    });
    assert!(
        serde_json::from_value::<InvestigatorQueueItem>(item).is_err(),
        "reviewer-facing schema denies unknown fields"
    );
}
