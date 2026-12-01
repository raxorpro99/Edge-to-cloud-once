//! Chaos suite: every critical failure mode, end to end through real HTTP.

mod common;

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use chrono::Duration;
use common::*;
use e2c::cloud_api::IngestOutcome;
use e2c::dispatcher::DispatcherConfig;
use e2c::edge_agent::OutboxState;
use rusqlite::params;

/// 1. Indeterminate delivery: the cloud commits and enqueues, the connection dies before the
/// 200 reaches the store, the edge retries, the cloud deduplicates and replays the receipt.
#[tokio::test]
async fn drop_before_ack_yields_exactly_one_queue_item() {
    let cloud = Cloud::start().await;
    let net = cloud.network();
    net.script_posts(&[Fault::DropResponse]);
    let mut edge = cloud.agent("tenant-a", "store-001", net.clone(), FakeClock::new());

    for d in incident("store-001", "cam-1", "track-7", t0(), 45, "skip_scan") {
        edge.observe(d).unwrap();
    }
    let ids = edge.flush(true).unwrap();
    assert_eq!(ids.len(), 1, "45 frames of one track collapse into one bundle");

    assert_eq!(edge.drain(60.0).await.unwrap(), 0, "edge outbox drains to 0");
    assert_eq!(net.posts_dropped_after_commit.load(Ordering::SeqCst), 1);
    assert_eq!(net.post_calls.load(Ordering::SeqCst), 2, "one lost ACK, one retry");
    assert_eq!(net.put_calls.load(Ordering::SeqCst), 1, "phase A is not repeated once CLIP_UPLOADED");
    assert_eq!(edge.outbox.state_of(&ids[0]).unwrap(), Some(OutboxState::Acked));

    let m = &cloud.metrics;
    assert_eq!(m.events_ingested_total.total(), 1.0);
    assert_eq!(m.events_deduplicated_total.total(), 1.0);
    assert_eq!(m.upload_retries_total.total(), 1.0);

    cloud.dispatcher(DispatcherConfig::default()).drain(10).unwrap();
    let queue = cloud.state.store.queue_items("tenant-a").unwrap();
    assert_eq!(queue.len(), 1, "reviewers see the incident exactly once");
    assert_eq!(queue[0].event_id, ids[0]);
    assert_eq!(queue[0].frame_count, 45);
}

/// 2a. Five simultaneous POSTs with the same event_id over HTTP.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_duplicate_posts_enqueue_once() {
    let cloud = Arc::new(Cloud::start().await);
    let req = committed_clip_request(&cloud, "tenant-a", "store-001", "track-1", t0());
    let body = serde_json::to_value(&req).unwrap();
    let key = req.bundle.event_id.to_string();
    let barrier = Arc::new(tokio::sync::Barrier::new(5));

    let tasks: Vec<_> = (0..5)
        .map(|_| {
            let (cloud, body, key, barrier) = (cloud.clone(), body.clone(), key.clone(), barrier.clone());
            tokio::spawn(async move {
                barrier.wait().await;
                let resp = post(&cloud, &body, &key).await;
                let replayed = resp.headers().contains_key("idempotent-replayed");
                (resp.status().as_u16(), replayed, resp.text().await.unwrap())
            })
        })
        .collect();
    let mut results = Vec::new();
    for t in tasks {
        results.push(t.await.unwrap());
    }

    assert!(results.iter().all(|(status, _, _)| *status == 200), "every caller gets 200: {results:?}");
    assert_eq!(results.iter().filter(|(_, replayed, _)| *replayed).count(), 4, "one winner, four replays");
    let bodies: HashSet<_> = results.iter().map(|(_, _, b)| b.clone()).collect();
    assert_eq!(bodies.len(), 1, "every caller receives the identical original receipt");

    assert_eq!(cloud.state.store.event_count("tenant-a").unwrap(), 1);
    assert_eq!(cloud.metrics.events_ingested_total.total(), 1.0);
    assert_eq!(cloud.metrics.events_deduplicated_total.total(), 4.0);
    cloud.dispatcher(DispatcherConfig::default()).drain(10).unwrap();
    assert_eq!(cloud.state.store.queue_items("tenant-a").unwrap().len(), 1);
}

/// 2b. Same race at the storage layer with 32 OS threads: the UNIQUE constraint and the
/// IMMEDIATE transaction pick exactly one winner and never double-enqueue.
#[tokio::test]
async fn unique_constraint_resolves_thread_race() {
    let cloud = Cloud::start().await;
    let req = committed_clip_request(&cloud, "tenant-a", "store-001", "track-1", t0());
    let barrier = std::sync::Barrier::new(32);
    let outcomes: Vec<IngestOutcome> = std::thread::scope(|s| {
        let handles: Vec<_> = (0..32)
            .map(|_| {
                s.spawn(|| {
                    barrier.wait();
                    cloud.state.store.ingest(&req).unwrap()
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let created = outcomes.iter().filter(|o| matches!(o, IngestOutcome::Created(_))).count();
    assert_eq!(created, 1);
    let outbox: i64 = cloud.state.store.pending_outbox("tenant-a").unwrap();
    assert_eq!(outbox, 1, "exactly one outbox row");
}

/// 3. Store goes offline, buffers 10 incidents (many raw frames each), survives a process
/// crash, reconnects to a still-flaky network and drains with zero loss and zero duplicates.
#[tokio::test]
async fn offline_outage_then_late_burst_loses_nothing() {
    let cloud = Cloud::start().await;
    let clock = FakeClock::new();
    let net = cloud.network();
    net.set_online(false);

    let raw_frames;
    let mut expected = HashSet::new();
    {
        let mut edge = cloud.agent("tenant-a", "store-001", net.clone(), clock.clone());
        // 10 incidents across 2 cameras; frames of concurrent tracks interleave, like real CV output.
        let mut frames = Vec::new();
        for i in 0..10 {
            let start = t0() + Duration::seconds(30 * (i / 2) as i64);
            frames.extend(incident(
                "store-001",
                &format!("cam-{}", i % 2),
                &format!("track-{i}"),
                start,
                3 + i,
                "shoplifting",
            ));
        }
        frames.sort_by_key(|d| d.ts);
        frames.swap(3, 4); // a late, out-of-order frame inside the window
        raw_frames = frames.len();
        for d in frames {
            edge.observe(d).unwrap();
        }
        expected.extend(edge.flush(true).unwrap());
        assert_eq!(edge.backlog().unwrap(), 10, "{raw_frames} raw frames -> 10 bundles");

        let remaining = edge.drain(120.0).await.unwrap();
        assert_eq!(remaining, 10, "nothing leaves while offline");
        assert!(cloud.metrics.upload_retries_total.total() >= 10.0);
        assert_eq!(cloud.state.store.event_count("tenant-a").unwrap(), 0);
        // the agent process dies here (dropped without any shutdown hook)
    }
    assert!(raw_frames > 70);

    let mut edge = cloud.agent("tenant-a", "store-001", net.clone(), clock.clone());
    assert_eq!(edge.backlog().unwrap(), 10, "outbox survived the crash");
    assert_eq!(cloud.metrics.edge_outbox_backlog.value(&[("tenant_id", "tenant-a"), ("store_id", "store-001")]), 10.0);

    net.set_online(true);
    net.chaos(42, 0.35); // reconnected, but still dropping a third of calls
    assert_eq!(edge.drain(3600.0).await.unwrap(), 0, "burst drains completely");

    let m = &cloud.metrics;
    assert_eq!(m.events_ingested_total.total(), 10.0, "zero loss");
    assert_eq!(
        m.events_deduplicated_total.total(),
        f64::from(net.posts_dropped_after_commit.load(Ordering::SeqCst)),
        "every duplicate is explained by a lost ACK"
    );
    assert_eq!(m.edge_outbox_backlog.value(&[("tenant_id", "tenant-a"), ("store_id", "store-001")]), 0.0);

    cloud.dispatcher(DispatcherConfig::default()).drain(10).unwrap();
    let queue = cloud.state.store.queue_items("tenant-a").unwrap();
    let got: HashSet<_> = queue.iter().map(|q| q.event_id).collect();
    assert_eq!(queue.len(), 10, "zero duplicates");
    assert_eq!(got, expected);
    assert_eq!(m.semantic_duplicates_total.total(), 0.0);
}

/// 4. Tenant A has a large backlog; tenant B's single event is delivered in the first round.
#[tokio::test]
async fn noisy_tenant_cannot_starve_others() {
    let cloud = Cloud::start().await;
    for i in 0..300 {
        let req =
            committed_clip_request(&cloud, "tenant-a", "store-001", &format!("t{i}"), t0() + Duration::seconds(i * 60));
        cloud.state.store.ingest(&req).unwrap();
    }
    let net = cloud.network();
    let mut edge_b = cloud.agent("tenant-b", "store-900", net, FakeClock::new());
    for d in incident("store-900", "cam-1", "track-1", t0(), 30, "skip_scan") {
        edge_b.observe(d).unwrap();
    }
    edge_b.flush(true).unwrap();
    assert_eq!(edge_b.drain(60.0).await.unwrap(), 0, "B's ingest is not blocked by A's backlog");

    let mut dispatcher = cloud.dispatcher(DispatcherConfig { per_tenant_quota: 10, ..Default::default() });
    dispatcher.run_once().unwrap();

    let store = &cloud.state.store;
    assert_eq!(store.queue_items("tenant-b").unwrap().len(), 1, "B delivered in round one");
    assert_eq!(store.queue_items("tenant-a").unwrap().len(), 10, "A limited to its fair share");
    assert_eq!(store.pending_outbox("tenant-a").unwrap(), 290);
    assert!(store.queue_items("tenant-a").unwrap().iter().all(|q| q.tenant_id == "tenant-a"), "queues are isolated");

    dispatcher.drain(100).unwrap();
    assert_eq!(store.queue_items("tenant-a").unwrap().len(), 300);
}

/// 5. Poison pills (corrupted clip, unparseable payload) go to the DLQ after N consumer
/// attempts, while healthy events behind them flow on the very first round.
#[tokio::test]
async fn poison_pills_go_to_dlq_without_blocking() {
    let cloud = Cloud::start().await;
    let store = &cloud.state.store;
    let reqs: Vec<_> = (0..3)
        .map(|i| {
            committed_clip_request(&cloud, "tenant-a", "store-001", &format!("t{i}"), t0() + Duration::seconds(i * 60))
        })
        .collect();
    for r in &reqs {
        store.ingest(r).unwrap();
    }
    // Bit rot after ingest: clip bytes no longer match the committed checksum.
    let key = cloud.state.storage.key_from_uri(&reqs[0].clip_uri).unwrap();
    cloud.state.storage.put(&key, b"truncated garbage").unwrap();
    // A payload no consumer can parse (e.g. written by a buggy producer during a migration).
    store
        .db
        .connect()
        .unwrap()
        .execute(
            "INSERT INTO outbox_queue (tenant_id, event_id, payload_json, created_at) VALUES ('tenant-a', 'garbled', ?1, 'now')",
            params!["{\"bundle\": 42"],
        )
        .unwrap();

    let mut dispatcher = cloud.dispatcher(DispatcherConfig { max_attempts: 3, ..Default::default() });
    dispatcher.run_once().unwrap();
    let healthy: Vec<_> = store.queue_items("tenant-a").unwrap().iter().map(|q| q.event_id).collect();
    assert_eq!(healthy, vec![reqs[1].bundle.event_id, reqs[2].bundle.event_id], "healthy events not blocked");
    assert_eq!(cloud.metrics.dlq_messages_total.total(), 0.0, "first failure is retried, not dead-lettered");

    dispatcher.drain(10).unwrap();
    let dlq = store.dlq_entries("tenant-a").unwrap();
    assert_eq!(dlq.len(), 2);
    assert!(dlq.iter().all(|(_, _, attempts)| *attempts == 3));
    assert!(dlq.iter().any(|(_, err, _)| err.contains("checksum mismatch")));
    assert!(dlq.iter().any(|(_, err, _)| err.contains("unparseable payload")));
    assert_eq!(cloud.metrics.dlq_messages_total.total(), 2.0);
    assert_eq!(store.pending_outbox("tenant-a").unwrap(), 0);
    assert_eq!(store.queue_items("tenant-a").unwrap().len(), 2);
}

/// Triage drill from the README: a duplicate spike caused by broken key generation (edge
/// mints a new event_id for the same incident) is invisible to transport dedup but shows up
/// as semantic_duplicates_total, while healthy retries only move events_deduplicated_total.
#[tokio::test]
async fn broken_key_generation_is_distinguishable_from_retries() {
    let cloud = Cloud::start().await;
    let original = committed_clip_request(&cloud, "tenant-a", "store-001", "track-1", t0());
    let mut regenerated = committed_clip_request(&cloud, "tenant-a", "store-001", "track-1", t0());
    assert_ne!(original.bundle.event_id, regenerated.bundle.event_id);
    regenerated.bundle.started_at = original.bundle.started_at;

    let send = |r: &e2c::contracts::IngestRequest| (serde_json::to_value(r).unwrap(), r.bundle.event_id.to_string());
    for (body, key) in [send(&original), send(&original), send(&regenerated)] {
        assert_eq!(post(&cloud, &body, &key).await.status(), 200); // original, healthy retry, the bug
    }
    assert_eq!(
        cloud.metrics.events_deduplicated_total.total(),
        1.0,
        "only the true retry is caught by transport dedup"
    );
    cloud.dispatcher(DispatcherConfig::default()).drain(10).unwrap();

    assert_eq!(cloud.state.store.queue_items("tenant-a").unwrap().len(), 2, "the bug leaks a duplicate to reviewers");
    assert_eq!(cloud.metrics.semantic_duplicates_total.total(), 1.0, "and the alert fires");
}
