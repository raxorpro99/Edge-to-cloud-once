//! Adversarial suite, written by an independent reviewer against the first version.
//!
//! * `robust_*`: the design holds under hostile conditions (passed from the start).
//! * `fixed_fNN_*`: each one reproduced review finding `FNN` and failed against the first
//!   version. They now pass and stay as regression tests.
//! * `perf_*`: always pass and only print measurements (`-- --nocapture`).

mod common;

use std::collections::HashSet;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Instant;

use chrono::Duration;
use common::*;
use e2c::cloud_api::IngestOutcome;
use e2c::contracts::{IngestRequest, RawDetection, UploadReceipt};
use e2c::dispatcher::DispatcherConfig;
use e2c::edge_agent::{
    ClosedBundle, EdgeAgent, EdgeConfig, EventBundler, HttpTransport, OutboxState, Transport, TransportError,
};
use e2c::metrics::Metrics;
use e2c::object_storage::ObjectStorage;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

// ---------------------------------------------------------------- helpers

/// `n` distinct incidents (distinct tracks, 60 s apart), `frames` detections each.
fn feed<T: Transport>(edge: &mut EdgeAgent<T>, store: &str, n: usize, frames: usize) -> Vec<Uuid> {
    for i in 0..n {
        let start = t0() + Duration::seconds(60 * i as i64);
        for d in incident(store, &format!("cam-{}", i % 2), &format!("track-{i}"), start, frames, "skip_scan") {
            edge.observe(d).unwrap();
        }
    }
    edge.flush(true).unwrap()
}

fn edge_dir(cloud: &Cloud, tenant: &str, store: &str) -> std::path::PathBuf {
    cloud.dir.path().join("edge").join(tenant).join(store)
}

fn edge_db(cloud: &Cloud, tenant: &str, store: &str) -> rusqlite::Connection {
    rusqlite::Connection::open(edge_dir(cloud, tenant, store).join("edge.db")).unwrap()
}

fn spooled_clips(cloud: &Cloud, tenant: &str, store: &str) -> usize {
    std::fs::read_dir(edge_dir(cloud, tenant, store).join("spool")).unwrap().count()
}

/// Phase A for an arbitrary bundle, returning the matching phase-B request.
fn commit_bundle(cloud: &Cloud, b: &ClosedBundle) -> IngestRequest {
    let key = ObjectStorage::key_for(&b.meta.tenant_id, &b.meta.store_id, &b.meta.event_id);
    IngestRequest {
        schema_version: "1.0".into(),
        clip_uri: cloud.state.storage.put(&key, &b.clip).unwrap(),
        clip_sha256: hex::encode(Sha256::digest(&b.clip)),
        clip_size_bytes: b.clip.len() as u64,
        bundle: b.meta.clone(),
    }
}

fn count(cloud: &Cloud, sql: &str) -> i64 {
    cloud.state.store.db.connect().unwrap().query_row(sql, [], |r| r.get(0)).unwrap()
}

async fn scrape(cloud: &Cloud) -> String {
    reqwest::get(format!("{}/metrics", cloud.base_url)).await.unwrap().text().await.unwrap()
}

async fn post_raw(cloud: &Cloud, body: Vec<u8>, content_type: Option<&str>, key: &str) -> u16 {
    let mut rb = reqwest::Client::new().post(format!("{}/v1/events", cloud.base_url)).header("Idempotency-Key", key);
    if let Some(ct) = content_type {
        rb = rb.header("Content-Type", ct);
    }
    rb.body(body).send().await.unwrap().status().as_u16()
}

/// Simulates `kill -9` at a precise await point: on the `crash_on`-th transport call the
/// future parks forever (optionally after the real call went through), the test observes
/// `crashed` and drops the whole agent future mid-flight.
struct CrashAt<T> {
    inner: T,
    calls: AtomicU32,
    crash_on: u32,
    after_inner: bool,
    crashed: tokio::sync::Notify,
}

impl<T: Transport> CrashAt<T> {
    fn new(inner: T, crash_on: u32, after_inner: bool) -> Arc<Self> {
        Arc::new(Self { inner, calls: AtomicU32::new(0), crash_on, after_inner, crashed: tokio::sync::Notify::new() })
    }

    async fn guard<R: Send>(&self, real: impl Future<Output = R> + Send) -> R {
        if self.calls.fetch_add(1, Ordering::SeqCst) + 1 != self.crash_on {
            return real.await;
        }
        if self.after_inner {
            let _ = real.await;
        }
        self.crashed.notify_one();
        std::future::pending().await
    }
}

impl<T: Transport> Transport for CrashAt<T> {
    async fn put_clip(&self, key: &str, data: &[u8]) -> Result<String, TransportError> {
        self.guard(self.inner.put_clip(key, data)).await
    }
    async fn post_event(&self, req: &IngestRequest, attempt: u32) -> Result<UploadReceipt, TransportError> {
        self.guard(self.inner.post_event(req, attempt)).await
    }
}

/// Phase A "succeeds" but the object that lands is not the bytes the edge hashed
/// (torn upload through a proxy, bit flip, stale partial write winning the key).
struct TornUpload<T> {
    inner: T,
    torn: AtomicBool,
}

impl<T: Transport> Transport for TornUpload<T> {
    async fn put_clip(&self, key: &str, data: &[u8]) -> Result<String, TransportError> {
        let first = !self.torn.swap(true, Ordering::SeqCst);
        let bytes = if first { &data[..data.len() / 2] } else { data };
        self.inner.put_clip(key, bytes).await
    }
    async fn post_event(&self, req: &IngestRequest, attempt: u32) -> Result<UploadReceipt, TransportError> {
        self.inner.post_event(req, attempt).await
    }
}

/// A gateway / WAF / misrouted load balancer in front of the API answering every request
/// with a fixed status.
async fn gateway(status: u16) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let code = axum::http::StatusCode::from_u16(status).unwrap();
    let app = axum::Router::new().fallback(move || async move { (code, "blocked upstream of the ingest API") });
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
}

// ================================================================ robustness (expected to PASS)

/// The same event_id under two tenants is two independent events, each reviewed once.
#[tokio::test]
async fn robust_same_event_id_under_two_tenants_is_isolated() {
    let cloud = Cloud::start().await;
    let a = committed_clip_request(&cloud, "tenant-a", "store-001", "track-1", t0());
    let mut bundle_b = a.bundle.clone();
    bundle_b.tenant_id = "tenant-b".into();
    let b = commit_bundle(&cloud, &ClosedBundle { meta: bundle_b, clip: b"tenant b's own footage".to_vec() });
    assert_eq!(a.bundle.event_id, b.bundle.event_id);

    let key = a.bundle.event_id.to_string();
    for req in [&a, &b, &a, &b] {
        assert_eq!(post(&cloud, &serde_json::to_value(req).unwrap(), &key).await.status(), 200);
    }
    assert_eq!(cloud.metrics.events_ingested_total.value(&[("tenant_id", "tenant-a")]), 1.0);
    assert_eq!(cloud.metrics.events_ingested_total.value(&[("tenant_id", "tenant-b")]), 1.0);
    assert_eq!(cloud.metrics.events_deduplicated_total.total(), 2.0);

    cloud.dispatcher(DispatcherConfig::default()).drain(10).unwrap();
    let (qa, qb) =
        (cloud.state.store.queue_items("tenant-a").unwrap(), cloud.state.store.queue_items("tenant-b").unwrap());
    assert_eq!((qa.len(), qb.len()), (1, 1));
    assert_ne!(qa[0].clip_uri, qb[0].clip_uri, "each tenant keeps its own clip");
    assert_ne!(qa[0].queue_item_id, qb[0].queue_item_id);
    assert_eq!(cloud.metrics.semantic_duplicates_total.total(), 0.0, "cross-tenant overlap is not a duplicate");
}

/// Same key, same tenant, different store: refused, and reviewers still see one item.
#[tokio::test]
async fn robust_same_event_id_other_store_same_tenant_is_refused() {
    let cloud = Cloud::start().await;
    let a = committed_clip_request(&cloud, "tenant-a", "store-001", "track-1", t0());
    let mut other = a.bundle.clone();
    other.store_id = "store-002".into();
    let b = commit_bundle(&cloud, &ClosedBundle { meta: other, clip: b"x".to_vec() });
    let key = a.bundle.event_id.to_string();
    assert_eq!(post(&cloud, &serde_json::to_value(&a).unwrap(), &key).await.status(), 200);
    assert_eq!(post(&cloud, &serde_json::to_value(&b).unwrap(), &key).await.status(), 422);
    cloud.dispatcher(DispatcherConfig::default()).drain(10).unwrap();
    assert_eq!(cloud.state.store.queue_items("tenant-a").unwrap().len(), 1);
}

/// A retry that is byte-for-byte different but semantically identical (key order, whitespace,
/// timestamp offset notation, float spelling, unknown fields) must replay the receipt.
#[tokio::test]
async fn robust_semantically_equal_reserialized_retry_replays_receipt() {
    let cloud = Cloud::start().await;
    let req = committed_clip_request(&cloud, "tenant-a", "store-001", "track-1", t0());
    let key = req.bundle.event_id.to_string();
    let canonical = serde_json::to_string(&req).unwrap();
    let first = reqwest::Client::new()
        .post(format!("{}/v1/events", cloud.base_url))
        .header("Idempotency-Key", &key)
        .header("Content-Type", "application/json")
        .body(canonical.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 200);
    let receipt: Value = first.json().await.unwrap();

    // serde_json::Value sorts keys alphabetically: different field order than the struct.
    let mut v: Value = serde_json::from_str(&canonical).unwrap();
    v["bundle"]["started_at"] = json!("2025-12-01T01:00:00.000000+01:00");
    v["bundle"]["ended_at"] = json!("2025-11-30T21:00:02.9-03:00");
    v["bundle"]["future_field"] = json!({"nested": [1, 2, 3]});
    v["trace_context"] = json!("00-abc-def-01");
    let conf = req.bundle.max_confidence.to_string();
    let respelled = serde_json::to_string_pretty(&v).unwrap().replace(&conf, &format!("{conf}000"));
    assert_ne!(respelled, canonical);
    assert!(respelled.contains(&format!("{conf}000")), "float respelling applied");

    let again = reqwest::Client::new()
        .post(format!("{}/v1/events", cloud.base_url))
        .header("Idempotency-Key", &key)
        .header("Content-Type", "application/json; charset=utf-8")
        .body(respelled)
        .send()
        .await
        .unwrap();
    assert_eq!(again.status(), 200, "semantically identical retry is a duplicate, not key reuse");
    assert_eq!(again.headers()["idempotent-replayed"], "true");
    assert_eq!(again.json::<Value>().await.unwrap(), receipt);
    assert_eq!(cloud.state.store.event_count("tenant-a").unwrap(), 1);
}

/// Hostile and garbage inputs: always a 4xx, never a 5xx, never a stored row, and the
/// server keeps serving afterwards.
#[tokio::test]
async fn robust_hostile_payloads_are_4xx_and_store_nothing() {
    let cloud = Cloud::start().await;
    let req = committed_clip_request(&cloud, "tenant-a", "store-001", "track-1", t0());
    let base = serde_json::to_value(&req).unwrap();
    let key = req.bundle.event_id.to_string();

    type Mutation = Box<dyn Fn(&mut Value)>;
    let set = |path: &'static [&'static str], val: Value| -> Mutation {
        Box::new(move |v: &mut Value| {
            let mut cur = v;
            for p in &path[..path.len() - 1] {
                cur = &mut cur[*p];
            }
            cur[path[path.len() - 1]] = val.clone();
        })
    };
    let traversal = format!("objstore://incident-clips/tenant-a/store-001/../../tenant-a/store-001/{key}.mp4");
    let cases: Vec<(&str, Mutation)> = vec![
        ("tenant traversal", set(&["bundle", "tenant_id"], json!("../../etc"))),
        ("tenant absolute", set(&["bundle", "tenant_id"], json!("/etc"))),
        ("tenant too long", set(&["bundle", "tenant_id"], json!("a".repeat(65)))),
        ("tenant quote+newline", set(&["bundle", "tenant_id"], json!("a\"\n# TYPE x counter"))),
        ("tenant unicode", set(&["bundle", "tenant_id"], json!("ten\u{e1}nt"))),
        ("tenant empty", set(&["bundle", "tenant_id"], json!(""))),
        ("tenant dotfile", set(&["bundle", "tenant_id"], json!(".git"))),
        ("tenant null", set(&["bundle", "tenant_id"], Value::Null)),
        ("store slash", set(&["bundle", "store_id"], json!("a/b"))),
        ("store backslash", set(&["bundle", "store_id"], json!("a\\b"))),
        ("camera NUL", set(&["bundle", "camera_id"], json!("cam\u{0}1"))),
        ("track space", set(&["bundle", "track_id"], json!("track 1"))),
        ("event_id junk", set(&["bundle", "event_id"], json!("not-a-uuid"))),
        ("event_id other", set(&["bundle", "event_id"], json!(Uuid::new_v4()))),
        ("clip_uri traversal", set(&["clip_uri"], json!(traversal))),
        ("clip_uri file scheme", set(&["clip_uri"], json!("file:///etc/passwd"))),
        ("clip_uri other bucket", set(&["clip_uri"], json!(req.clip_uri.replace("incident-clips", "other")))),
        ("clip_uri trailing slash", set(&["clip_uri"], json!(format!("{}/", req.clip_uri)))),
        ("frame_count zero", set(&["bundle", "frame_count"], json!(0))),
        ("frame_count negative", set(&["bundle", "frame_count"], json!(-1))),
        ("frame_count overflow", set(&["bundle", "frame_count"], json!(1u64 << 40))),
        ("frame_count float", set(&["bundle", "frame_count"], json!(1.5))),
        ("confidence above 1", set(&["bundle", "max_confidence"], json!(1.5))),
        ("confidence negative", set(&["bundle", "max_confidence"], json!(-0.1))),
        ("confidence string", set(&["bundle", "max_confidence"], json!("high"))),
        ("ended before started", set(&["bundle", "ended_at"], json!("2001-01-01T00:00:00Z"))),
        ("timestamp garbage", set(&["bundle", "started_at"], json!("yesterday"))),
        ("version 2.0", set(&["schema_version"], json!("2.0"))),
        ("version no minor", set(&["schema_version"], json!("1"))),
        ("version 1.x", set(&["schema_version"], json!("1.x"))),
        ("version empty", set(&["schema_version"], json!(""))),
        ("version as number", set(&["schema_version"], json!(1.0))),
        ("bundle version 0.9", set(&["bundle", "schema_version"], json!("0.9"))),
        ("sha uppercase", set(&["clip_sha256"], json!(req.clip_sha256.to_uppercase()))),
        ("sha short", set(&["clip_sha256"], json!("abc123"))),
        ("size negative", set(&["clip_size_bytes"], json!(-5))),
        ("bundle missing", set(&["bundle"], Value::Null)),
    ];
    for (name, mutate) in &cases {
        let mut body = base.clone();
        mutate(&mut body);
        let status = post(&cloud, &body, &key).await.status().as_u16();
        assert!((400..500).contains(&status), "{name}: expected a 4xx, got {status}");
    }

    let json_ct = Some("application/json");
    let truncated = serde_json::to_vec(&base).unwrap()[..40].to_vec();
    let nan = serde_json::to_string(&base).unwrap().replace(&req.bundle.max_confidence.to_string(), "NaN");
    let huge_number = serde_json::to_string(&base).unwrap().replace(&req.bundle.max_confidence.to_string(), "1e999");
    let raw: Vec<(&str, Vec<u8>, Option<&str>)> = vec![
        ("binary garbage", vec![0xff, 0xfe, 0x00, 0x01, 0x80], json_ct),
        ("truncated json", truncated, json_ct),
        ("json array", b"[1,2,3]".to_vec(), json_ct),
        ("empty body", Vec::new(), json_ct),
        ("deep nesting", "[".repeat(100_000).into_bytes(), json_ct),
        ("3 MB body", format!("{{\"pad\":\"{}\"}}", "A".repeat(3 << 20)).into_bytes(), json_ct),
        ("NaN literal", nan.into_bytes(), json_ct),
        ("number out of range", huge_number.into_bytes(), json_ct),
        ("text/plain", serde_json::to_vec(&base).unwrap(), Some("text/plain")),
        ("no content type", serde_json::to_vec(&base).unwrap(), None),
    ];
    for (name, body, ct) in raw {
        let status = post_raw(&cloud, body, ct, &key).await;
        assert!((400..500).contains(&status), "{name}: expected a 4xx, got {status}");
    }
    let no_key = reqwest::Client::new().post(format!("{}/v1/events", cloud.base_url)).json(&base).send().await.unwrap();
    assert_eq!(no_key.status(), 422, "missing Idempotency-Key");

    assert_eq!(count(&cloud, "SELECT COUNT(*) FROM events"), 0, "nothing hostile was stored");
    assert_eq!(count(&cloud, "SELECT COUNT(*) FROM outbox_queue"), 0);
    assert_eq!(post(&cloud, &base, &key).await.status(), 200, "server still healthy, valid request accepted");
}

/// 50 seeds of random faults (15% to 80% of calls dropped, half before the server, half
/// after it commits), with a `kill -9` + restart of the agent every 3 s of simulated time and
/// the dispatcher running in between. Zero loss, zero duplicates, every dedup explained.
#[tokio::test]
async fn robust_chaos_50_seeds_zero_loss_zero_duplicates() {
    let cloud = Cloud::start().await;
    let mut dispatcher = cloud.dispatcher(DispatcherConfig { per_tenant_quota: 2, ..Default::default() });
    let (mut total_restarts, mut total_lost_acks) = (0, 0);
    for seed in 0..50u64 {
        let (tenant, store) = (format!("tenant-{seed}"), format!("store-{seed}"));
        let net = cloud.network();
        net.chaos(seed, 0.15 + 0.13 * (seed % 6) as f64);
        let clock = FakeClock::new();
        let open = || {
            let mut cfg = EdgeConfig::new(&tenant, &store, edge_dir(&cloud, &tenant, &store));
            cfg.jitter_seed = seed;
            EdgeAgent::open(cfg, net.clone(), cloud.metrics.clone(), clock.clone()).unwrap()
        };
        let mut edge = open();
        let expected: HashSet<Uuid> = feed(&mut edge, &store, 6, 3 + (seed % 5) as usize).into_iter().collect();
        assert_eq!(expected.len(), 6);

        let mut restarts = 0;
        while edge.drain(3.0).await.unwrap() > 0 {
            drop(edge); // process dies with no shutdown hook
            edge = open();
            dispatcher.run_once().unwrap(); // dispatch interleaves with redelivery
            restarts += 1;
            assert!(restarts < 2_000, "seed {seed}: outbox never drained");
        }
        dispatcher.drain(100).unwrap();

        let labels = [("tenant_id", tenant.as_str())];
        let lost_acks = net.posts_dropped_after_commit.load(Ordering::SeqCst);
        assert_eq!(cloud.state.store.event_count(&tenant).unwrap(), 6, "seed {seed}: loss");
        assert_eq!(cloud.metrics.events_ingested_total.value(&labels), 6.0, "seed {seed}");
        assert_eq!(
            cloud.metrics.events_deduplicated_total.value(&labels),
            f64::from(lost_acks),
            "seed {seed}: every dedup is a lost ACK and every lost ACK is deduplicated"
        );
        let queue = cloud.state.store.queue_items(&tenant).unwrap();
        let got: HashSet<Uuid> = queue.iter().map(|q| q.event_id).collect();
        assert_eq!(queue.len(), 6, "seed {seed}: duplicates in the investigator queue");
        assert_eq!(got, expected, "seed {seed}");
        assert!(cloud.state.store.dlq_entries(&tenant).unwrap().is_empty(), "seed {seed}: DLQ touched");
        assert_eq!(edge.outbox.count(OutboxState::Acked).unwrap(), 6);
        assert_eq!(spooled_clips(&cloud, &tenant, &store), 0, "seed {seed}: spool not cleaned after ACK");
        total_restarts += restarts;
        total_lost_acks += lost_acks;
    }
    assert_eq!(cloud.metrics.semantic_duplicates_total.total(), 0.0);
    assert_eq!(cloud.metrics.dlq_messages_total.total(), 0.0);
    println!("chaos: 50 seeds, 300 bundles, {total_restarts} agent restarts, {total_lost_acks} lost ACKs deduplicated");
}

/// Kill the agent at every transport await point (before the call leaves, and after the
/// server answered but before the edge records it), then restart on a clean network.
#[tokio::test]
async fn robust_crash_at_every_await_point_is_exactly_once() {
    let cloud = Cloud::start().await;
    let mut case = 0;
    for crash_on in 1..=4u32 {
        for after_inner in [false, true] {
            case += 1;
            let store = format!("store-{case}");
            let clock = FakeClock::new();
            let crash = CrashAt::new(cloud.network(), crash_on, after_inner);
            let mut edge = cloud.agent("tenant-a", &store, crash.clone(), clock.clone());
            let ids = feed(&mut edge, &store, 2, 30);
            tokio::select! {
                _ = edge.drain(60.0) => panic!("crash point {crash_on} was never reached"),
                _ = crash.crashed.notified() => {}
            }
            drop(edge);

            let mut edge = cloud.agent("tenant-a", &store, cloud.network(), clock);
            assert_eq!(edge.drain(60.0).await.unwrap(), 0, "crash_on={crash_on} after_inner={after_inner}");
            for id in &ids {
                assert_eq!(edge.outbox.state_of(id).unwrap(), Some(OutboxState::Acked));
            }
            assert_eq!(spooled_clips(&cloud, "tenant-a", &store), 0);
        }
    }
    assert_eq!(cloud.state.store.event_count("tenant-a").unwrap(), 16, "8 crash cases x 2 bundles, none lost");
    cloud.dispatcher(DispatcherConfig::default()).drain(100).unwrap();
    let queue = cloud.state.store.queue_items("tenant-a").unwrap();
    let unique: HashSet<_> = queue.iter().map(|q| q.event_id).collect();
    assert_eq!((queue.len(), unique.len()), (16, 16), "none duplicated");
}

/// Outbox rows left in odd but reachable states (crash between the object-store 200 and the
/// local UPDATE; CLIP_UPLOADED with no URI) still converge to exactly one event.
#[tokio::test]
async fn robust_inconsistent_edge_rows_converge() {
    let cloud = Cloud::start().await;
    let clock = FakeClock::new();
    let net = cloud.network();
    net.script_posts(&[Fault::DropResponse, Fault::DropResponse]); // cloud commits both, edge sees neither
    let mut edge = cloud.agent("tenant-a", "store-001", net.clone(), clock.clone());
    let ids = feed(&mut edge, "store-001", 2, 30);
    edge.process_due().await.unwrap();
    assert_eq!(cloud.state.store.event_count("tenant-a").unwrap(), 2);
    drop(edge);

    let db = edge_db(&cloud, "tenant-a", "store-001");
    db.execute("UPDATE outbox SET clip_uri = NULL WHERE event_id = ?1", [ids[0].to_string()]).unwrap();
    db.execute("UPDATE outbox SET state = 'PENDING' WHERE event_id = ?1", [ids[1].to_string()]).unwrap();
    drop(db);

    let mut edge = cloud.agent("tenant-a", "store-001", net.clone(), clock);
    assert_eq!(edge.drain(60.0).await.unwrap(), 0);
    assert_eq!(cloud.state.store.event_count("tenant-a").unwrap(), 2);
    assert_eq!(cloud.metrics.events_deduplicated_total.total(), 2.0);
    cloud.dispatcher(DispatcherConfig::default()).drain(10).unwrap();
    assert_eq!(cloud.state.store.queue_items("tenant-a").unwrap().len(), 2);
}

/// Two agent processes started by mistake on the same data directory, draining at once.
#[tokio::test]
async fn robust_two_agents_on_one_data_dir_do_not_duplicate() {
    let cloud = Cloud::start().await;
    let clock = FakeClock::new();
    let mut a = cloud.agent("tenant-a", "store-001", cloud.network(), clock.clone());
    let ids = feed(&mut a, "store-001", 8, 5);
    let mut b = cloud.agent("tenant-a", "store-001", cloud.network(), clock);
    let (ra, rb) = tokio::join!(a.drain(60.0), b.drain(60.0));
    assert_eq!((ra.unwrap(), rb.unwrap()), (0, 0));
    assert_eq!(cloud.state.store.event_count("tenant-a").unwrap(), ids.len() as i64);
    cloud.dispatcher(DispatcherConfig::default()).drain(10).unwrap();
    assert_eq!(cloud.state.store.queue_items("tenant-a").unwrap().len(), ids.len());
}

/// Dispatcher running flat out while four writers ingest, each event delivered three times
/// from different threads. No SQLITE_BUSY surfaces, nothing is lost or doubled.
#[tokio::test]
async fn robust_dispatcher_concurrent_with_ingest_is_exactly_once() {
    let cloud = Cloud::start().await;
    let tenants = ["tenant-a", "tenant-b", "tenant-c", "tenant-d"];
    let reqs: Vec<IngestRequest> = (0..160)
        .map(|i| {
            let start = t0() + Duration::seconds(60 * i as i64);
            committed_clip_request(&cloud, tenants[i % 4], "store-001", &format!("t{i}"), start)
        })
        .collect();
    let stop = AtomicBool::new(false);
    let created = AtomicU32::new(0);
    let duplicate = AtomicU32::new(0);
    std::thread::scope(|s| {
        let dispatch = s.spawn(|| {
            let mut d = cloud.dispatcher(DispatcherConfig { per_tenant_quota: 3, ..Default::default() });
            while !stop.load(Ordering::SeqCst) {
                d.run_once().unwrap();
            }
            d.drain(1_000).unwrap();
        });
        let writers: Vec<_> = (0..3)
            .map(|w| {
                let (reqs, cloud, created, duplicate) = (&reqs, &cloud, &created, &duplicate);
                s.spawn(move || {
                    for i in 0..reqs.len() {
                        let req = &reqs[(i * (2 * w + 1) + w * 53) % reqs.len()]; // a different order per writer
                        match cloud.state.store.ingest(req).unwrap() {
                            IngestOutcome::Created(_) => created.fetch_add(1, Ordering::SeqCst),
                            IngestOutcome::Duplicate(_) => duplicate.fetch_add(1, Ordering::SeqCst),
                        };
                    }
                })
            })
            .collect();
        for w in writers {
            w.join().unwrap();
        }
        stop.store(true, Ordering::SeqCst);
        dispatch.join().unwrap();
    });
    assert_eq!((created.load(Ordering::SeqCst), duplicate.load(Ordering::SeqCst)), (160, 320));
    for t in tenants {
        let queue = cloud.state.store.queue_items(t).unwrap();
        let unique: HashSet<_> = queue.iter().map(|q| q.event_id).collect();
        assert_eq!((queue.len(), unique.len()), (40, 40), "{t}");
        assert!(queue.iter().all(|q| q.tenant_id == t));
    }
    assert_eq!(count(&cloud, "SELECT COUNT(*) FROM outbox_queue WHERE status != 'DISPATCHED'"), 0);
    assert_eq!(count(&cloud, "SELECT COUNT(*) FROM dlq"), 0);
}

/// Two dispatcher instances with no leader election, racing over the same healthy rows.
#[tokio::test]
async fn robust_two_dispatchers_never_double_enqueue() {
    let cloud = Cloud::start().await;
    let tenants = ["tenant-a", "tenant-b", "tenant-c", "tenant-d"];
    for i in 0..160usize {
        let start = t0() + Duration::seconds(60 * i as i64);
        let req = committed_clip_request(&cloud, tenants[i % 4], "store-001", &format!("t{i}"), start);
        cloud.state.store.ingest(&req).unwrap();
    }
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|s| {
        for _ in 0..2 {
            s.spawn(|| {
                let mut d = cloud.dispatcher(DispatcherConfig::default());
                barrier.wait();
                d.drain(1_000).unwrap();
            });
        }
    });
    assert_eq!(count(&cloud, "SELECT COUNT(*) FROM investigator_queue"), 160);
    assert_eq!(count(&cloud, "SELECT COUNT(DISTINCT tenant_id || '/' || event_id) FROM investigator_queue"), 160);
    assert_eq!(count(&cloud, "SELECT COUNT(*) FROM outbox_queue WHERE status != 'DISPATCHED'"), 0);
    assert_eq!(count(&cloud, "SELECT COUNT(*) FROM dlq"), 0);
    assert_eq!(cloud.metrics.semantic_duplicates_total.total(), 0.0);
}

/// 30 tenants, one of them with a 100-row backlog: a single round serves everybody else
/// completely and the noisy tenant only up to its quota.
#[tokio::test]
async fn robust_many_tenants_one_round_is_fair() {
    let cloud = Cloud::start().await;
    for i in 0..100usize {
        let start = t0() + Duration::seconds(60 * i as i64);
        cloud
            .state
            .store
            .ingest(&committed_clip_request(&cloud, "tenant-00", "store-001", &format!("t{i}"), start))
            .unwrap();
    }
    for t in 1..30 {
        cloud
            .state
            .store
            .ingest(&committed_clip_request(&cloud, &format!("tenant-{t:02}"), "store-001", "t0", t0()))
            .unwrap();
    }
    let mut d = cloud.dispatcher(DispatcherConfig { per_tenant_quota: 5, ..Default::default() });
    assert_eq!(d.run_once().unwrap(), 5 + 29);
    assert_eq!(cloud.state.store.queue_items("tenant-00").unwrap().len(), 5);
    for t in 1..30 {
        assert_eq!(cloud.state.store.queue_items(&format!("tenant-{t:02}")).unwrap().len(), 1);
    }
}

/// 600 bundles buffered offline (six times the per-pass page size), then a reconnect.
#[tokio::test]
async fn robust_large_offline_backlog_drains_completely() {
    let cloud = Cloud::start().await;
    let clock = FakeClock::new();
    let net = cloud.network();
    net.set_online(false);
    let mut edge = cloud.agent("tenant-a", "store-001", net.clone(), clock);
    let t = Instant::now();
    let ids = feed(&mut edge, "store-001", 600, 3);
    let fed = t.elapsed();
    assert_eq!(edge.drain(120.0).await.unwrap(), 600);
    net.set_online(true);
    let t = Instant::now();
    assert_eq!(edge.drain(3_600.0).await.unwrap(), 0);
    let drained = t.elapsed();
    let t = Instant::now();
    cloud.dispatcher(DispatcherConfig::default()).drain(1_000).unwrap();
    let dispatched = t.elapsed();
    let queue = cloud.state.store.queue_items("tenant-a").unwrap();
    let unique: HashSet<_> = queue.iter().map(|q| q.event_id).collect();
    assert_eq!((queue.len(), unique.len()), (600, 600));
    assert_eq!(unique, ids.into_iter().collect::<HashSet<_>>());
    assert_eq!(spooled_clips(&cloud, "tenant-a", "store-001"), 0);
    println!("600 bundles: observe+enqueue {fed:?}, edge drain {drained:?}, dispatch {dispatched:?}");
}

/// Bundler window edges: inclusive at exactly `window`, a new incident 1 ms later, and a
/// late frame inside the window widens the incident instead of opening another.
#[test]
fn robust_bundler_window_edges() {
    let det = |ms: i64| RawDetection {
        store_id: "store-001".into(),
        camera_id: "cam-1".into(),
        track_id: "track-1".into(),
        ts: t0() + Duration::milliseconds(ms),
        label: "skip_scan".into(),
        confidence: 0.9,
        frame_ref: format!("f{ms}"),
    };
    let window = std::time::Duration::from_secs(5);

    let mut b = EventBundler::new("tenant-a", "store-001", window, "cv-1");
    assert!(b.add(det(0)).is_none());
    assert!(b.add(det(5_000)).is_none(), "exactly one window later still joins");
    assert!(b.add(det(-5_000)).is_none(), "a late frame one window before the start still joins");
    let closed = b.add(det(10_001)).expect("1 ms past the window closes the incident");
    assert_eq!(closed.meta.frame_count, 3);
    assert_eq!(closed.meta.started_at, t0() - Duration::seconds(5));
    assert_eq!(closed.meta.ended_at, t0() + Duration::seconds(5));

    assert!(b.flush(t0() + Duration::milliseconds(15_001), false).is_empty(), "idle for exactly the window: stays");
    assert_eq!(b.flush(t0() + Duration::milliseconds(15_002), false).len(), 1, "idle 1 ms longer: closes");
    assert!(b.flush(t0() + Duration::days(1), true).is_empty(), "nothing is flushed twice");
}

/// A forward wall-clock jump only makes retries due sooner.
#[tokio::test]
async fn robust_forward_clock_jump_is_harmless() {
    let cloud = Cloud::start().await;
    let clock = FakeClock::new();
    let net = cloud.network();
    net.set_online(false);
    let mut edge = cloud.agent("tenant-a", "store-001", net.clone(), clock.clone());
    feed(&mut edge, "store-001", 3, 5);
    edge.process_due().await.unwrap();
    net.set_online(true);
    clock.advance(86_400.0 * 365.0);
    assert_eq!(edge.process_due().await.unwrap(), 3);
    assert_eq!(cloud.state.store.event_count("tenant-a").unwrap(), 3);
}

/// The exposition is internally consistent: every family has HELP/TYPE, every sample value
/// parses, histogram buckets are cumulative and `+Inf` equals `_count`.
#[tokio::test]
async fn robust_metrics_exposition_is_well_formed() {
    let cloud = Cloud::start().await;
    let net = cloud.network();
    net.chaos(7, 0.4);
    let mut edge = cloud.agent("tenant-a", "store-001", net, FakeClock::new());
    feed(&mut edge, "store-001", 20, 3);
    assert_eq!(edge.drain(3_600.0).await.unwrap(), 0);
    let text = scrape(&cloud).await;

    let mut typed = HashSet::new();
    let (mut buckets, mut inf, mut hist_count) = (Vec::new(), None, None);
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            typed.insert(rest.split(' ').next().unwrap().to_owned());
            continue;
        }
        if line.starts_with('#') {
            continue;
        }
        let (series, value) = line.rsplit_once(' ').expect("sample has a value");
        let value: f64 = value.parse().unwrap_or_else(|_| panic!("unparseable value in {line:?}"));
        let name = series.split('{').next().unwrap();
        let family = name.trim_end_matches("_bucket").trim_end_matches("_sum").trim_end_matches("_count");
        assert!(typed.contains(family), "{name} has no # TYPE line");
        if series.starts_with("ingestion_latency_ms_bucket") {
            if series.contains("+Inf") { inf = Some(value) } else { buckets.push(value) }
        } else if series == "ingestion_latency_ms_count" {
            hist_count = Some(value);
        }
    }
    assert!(buckets.windows(2).all(|w| w[0] <= w[1]), "buckets must be cumulative: {buckets:?}");
    assert!(buckets.last().copied().unwrap() <= inf.unwrap());
    assert_eq!(inf, hist_count);
    for name in [
        "events_ingested_total",
        "events_deduplicated_total",
        "edge_outbox_backlog",
        "upload_retries_total",
        "dlq_messages_total",
        "ingestion_latency_ms",
    ] {
        assert!(typed.contains(name), "{name} missing");
    }
}

// ================================================================ findings (expected to FAIL)

/// F01 (critical). One outbox row whose spool file is gone (power loss before the un-fsynced
/// clip hit disk, tmp cleaner, operator) makes `process_due` return `Err` at that row on
/// every pass. Rows are served oldest first, so every newer bundle is blocked forever.
#[tokio::test]
async fn fixed_f01_missing_spool_file_blocks_the_whole_outbox() {
    let cloud = Cloud::start().await;
    let mut edge = cloud.agent("tenant-a", "store-001", cloud.network(), FakeClock::new());
    feed(&mut edge, "store-001", 3, 30);
    let oldest: String = edge_db(&cloud, "tenant-a", "store-001")
        .query_row("SELECT clip_path FROM outbox ORDER BY created_at, event_id LIMIT 1", [], |r| r.get(0))
        .unwrap();
    std::fs::remove_file(oldest).unwrap();

    let mut errors = Vec::new();
    for _ in 0..5 {
        if let Err(e) = edge.drain(120.0).await {
            errors.push(e.to_string());
        }
    }
    let delivered = cloud.state.store.event_count("tenant-a").unwrap();
    assert_eq!(
        delivered, 2,
        "F01: the two healthy bundles must still be delivered; drain errors on every pass: {errors:?}"
    );
}

/// F02 (high). The API only checks that *something* exists at the clip key. It never compares
/// the object with `clip_sha256` / `clip_size_bytes`, so a torn upload is ACKed, the edge
/// deletes its only good copy, and the dispatcher then dead-letters the event. Every
/// component reported success and the incident is unrecoverable.
#[tokio::test]
async fn fixed_f02_torn_clip_upload_is_acked_then_unrecoverable() {
    let cloud = Cloud::start().await;
    let transport = Arc::new(TornUpload { inner: cloud.network(), torn: AtomicBool::new(false) });
    let mut edge = cloud.agent("tenant-a", "store-001", transport, FakeClock::new());
    let ids = feed(&mut edge, "store-001", 1, 30);
    assert_eq!(edge.drain(60.0).await.unwrap(), 0);
    cloud.dispatcher(DispatcherConfig::default()).drain(10).unwrap();

    let in_queue = cloud.state.store.queue_items("tenant-a").unwrap().len();
    let dlq = cloud.state.store.dlq_entries("tenant-a").unwrap();
    let edge_state = edge.outbox.state_of(&ids[0]).unwrap();
    let edge_still_has_clip = spooled_clips(&cloud, "tenant-a", "store-001") > 0;
    assert!(
        in_queue == 1 || edge_still_has_clip,
        "F02: incident lost. queue={in_queue}, dlq={dlq:?}, edge state={edge_state:?}, edge kept clip={edge_still_has_clip}"
    );
}

/// F03 (high). A transient object-store outage is treated as a poison pill. The dispatcher
/// retries with no delay, so `max_attempts` burn in milliseconds and every pending healthy
/// event is dead-lettered. There is no redrive, and the edge has already been ACKed.
#[tokio::test]
async fn fixed_f03_transient_storage_outage_dead_letters_healthy_events() {
    let cloud = Cloud::start().await;
    for i in 0..5 {
        let start = t0() + Duration::seconds(60 * i);
        cloud
            .state
            .store
            .ingest(&committed_clip_request(&cloud, "tenant-a", "store-001", &format!("t{i}"), start))
            .unwrap();
    }
    let objects = cloud.dir.path().join("cloud/objects");
    let offline = cloud.dir.path().join("cloud/objects.offline");
    let mut dispatcher = cloud.dispatcher(DispatcherConfig::default());

    std::fs::rename(&objects, &offline).unwrap(); // object store unreachable
    dispatcher.drain(10).unwrap(); // what the loop in main.rs does during the blip
    std::fs::rename(&offline, &objects).unwrap(); // back a moment later
    dispatcher.drain(10).unwrap();

    let queue = cloud.state.store.queue_items("tenant-a").unwrap().len();
    let dlq = cloud.state.store.dlq_entries("tenant-a").unwrap();
    assert_eq!(queue, 5, "F03: healthy events must survive a storage blip; DLQ now holds {}: {dlq:?}", dlq.len());
}

/// F04 (high). Every 4xx except 408/409/429 is quarantined as REJECTED on the first answer,
/// with no path back. A WAF false positive, an expired device credential or a misrouted
/// deploy (401/403/404) permanently strands whatever was due, although the payload is fine.
#[tokio::test]
async fn fixed_f04_transient_gateway_4xx_quarantines_good_bundles_forever() {
    let cloud = Cloud::start().await;
    let mut stranded = Vec::new();
    for status in [401u16, 403, 404] {
        let store = format!("store-{status}");
        let clock = FakeClock::new();
        let broken = HttpTransport::new(gateway(status).await, cloud.state.storage.clone());
        let mut edge = cloud.agent("tenant-a", &store, broken, clock.clone());
        let id = feed(&mut edge, &store, 1, 30)[0];
        edge.drain(60.0).await.unwrap();
        let state_during = edge.outbox.state_of(&id).unwrap();
        drop(edge);

        // The gateway is fixed. The agent restarts and has a full day to deliver.
        let mut edge = cloud.agent("tenant-a", &store, cloud.network(), clock.clone());
        clock.advance(86_400.0);
        edge.drain(86_400.0).await.unwrap();
        if edge.outbox.state_of(&id).unwrap() != Some(OutboxState::Acked) {
            stranded.push((status, state_during, edge.outbox.state_of(&id).unwrap()));
        }
    }
    assert!(stranded.is_empty(), "F04: (status, state during outage, state a day after recovery) = {stranded:?}");
}

/// F05 (medium). Duplicate detection compares the whole re-serialised request, including
/// `schema_version`. The edge stamps the envelope version at send time (edge_agent.rs:580),
/// so an agent upgraded to 1.1 while holding an un-ACKed 1.0 bundle is told "key reused"
/// (422) for a perfectly ordinary retry, and quarantines an event the cloud already has.
#[tokio::test]
async fn fixed_f05_retry_after_minor_version_bump_is_called_key_reuse() {
    let cloud = Cloud::start().await;
    let req = committed_clip_request(&cloud, "tenant-a", "store-001", "track-1", t0());
    let key = req.bundle.event_id.to_string();
    let v10 = serde_json::to_value(&req).unwrap();
    assert_eq!(post(&cloud, &v10, &key).await.status(), 200); // committed, ACK lost on the way back

    let mut v11 = v10.clone();
    v11["schema_version"] = json!("1.1"); // same bundle, same clip, upgraded agent
    let resp = post(&cloud, &v11, &key).await;
    let (status, body) = (resp.status().as_u16(), resp.text().await.unwrap());
    assert_eq!(status, 200, "F05: additive minor bump on a retry must replay the receipt, got {status}: {body}");
}

/// F06 (medium). The fault proxy in tests/common is an in-process decorator, so it never
/// exercises a real disconnect. On a real one, hyper drops the handler future while the
/// `spawn_blocking` transaction still commits. The counter increment and the log line sit
/// after that await (cloud_api.rs:249-254) and are skipped: the event exists, was never
/// counted as ingested, and its retry is counted as a duplicate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fixed_f06_client_disconnect_mid_ingest_skews_counters() {
    use tokio::io::AsyncWriteExt;

    let cloud = Cloud::start().await;
    let req = committed_clip_request(&cloud, "tenant-a", "store-001", "track-1", t0());
    let key = req.bundle.event_id.to_string();
    let body = serde_json::to_vec(&req).unwrap();

    // Hold the write lock so the handler is parked inside its transaction: a slow commit.
    let lock = cloud.state.store.db.connect().unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();

    let addr = cloud.base_url.trim_start_matches("http://").to_owned();
    let mut sock = tokio::net::TcpStream::connect(&addr).await.unwrap();
    let head = format!(
        "POST /v1/events HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nIdempotency-Key: {key}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    sock.write_all(head.as_bytes()).await.unwrap();
    sock.write_all(&body).await.unwrap();
    sock.flush().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    drop(sock); // the store link dies while the server is still committing
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);

    let deadline = Instant::now() + std::time::Duration::from_secs(15);
    while cloud.state.store.event_count("tenant-a").unwrap() == 0 && Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(cloud.state.store.event_count("tenant-a").unwrap(), 1, "the server did commit the event");
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let retry = post(&cloud, &serde_json::to_value(&req).unwrap(), &key).await;
    assert_eq!(retry.status(), 200);
    assert!(retry.headers().contains_key("idempotent-replayed"));
    let (ingested, deduped) =
        (cloud.metrics.events_ingested_total.total(), cloud.metrics.events_deduplicated_total.total());
    assert_eq!(
        (ingested, deduped),
        (1.0, 1.0),
        "F06: one event committed, one retry deduplicated; counters say ingested={ingested} deduplicated={deduped}"
    );
}

/// F07 (medium). `EdgeConfig::new` hard-codes `jitter_seed = 0x5EED`, so every store in the
/// fleet draws the same "random" sequence. After a cloud outage all stores retry at the
/// same instants: exponential backoff with no effective jitter across the fleet.
#[tokio::test]
async fn fixed_f07_backoff_jitter_is_identical_across_the_fleet() {
    let cloud = Cloud::start().await;
    let mut schedules = Vec::new();
    for store in ["store-001", "store-002"] {
        let clock = FakeClock::new();
        let net = cloud.network();
        net.set_online(false);
        let mut edge = cloud.agent("tenant-a", store, net, clock.clone());
        feed(&mut edge, store, 1, 30);
        let mut delays = Vec::new();
        for _ in 0..6 {
            edge.process_due().await.unwrap();
            let due: f64 = edge_db(&cloud, "tenant-a", store)
                .query_row("SELECT next_attempt_at FROM outbox", [], |r| r.get(0))
                .unwrap();
            let delay = due - e2c::edge_agent::Clock::now(&*clock);
            delays.push((delay * 1e6).round() / 1e6);
            clock.advance(delay + 0.001);
        }
        schedules.push(delays);
    }
    assert_ne!(
        schedules[0], schedules[1],
        "F07: two different stores with default config back off on the exact same schedule"
    );
}

/// F08 (medium). An out-of-order frame older than `first - window` does not get dropped or
/// routed: it closes the live bundle and opens a new one at the stale timestamp, and the next
/// live frame then closes that one too. One stale frame turns one incident into three bundles
/// (three event_ids), two of them 100 ms apart on the same track.
#[test]
fn fixed_f08_one_stale_frame_splits_a_live_incident() {
    let mut b = EventBundler::new("tenant-a", "store-001", std::time::Duration::from_secs(5), "cv-1");
    let start = t0() + Duration::seconds(60);
    let mut frames = incident("store-001", "cam-1", "track-1", start, 40, "skip_scan");
    let stale = RawDetection { ts: t0(), frame_ref: "late-from-a-minute-ago".into(), ..frames[0].clone() };
    frames.insert(20, stale);
    let mut closed: Vec<_> = frames.into_iter().filter_map(|d| b.add(d)).collect();
    closed.extend(b.flush(t0(), true));

    let live: Vec<u32> = closed.iter().filter(|c| c.meta.started_at >= start).map(|c| c.meta.frame_count).collect();
    assert_eq!(
        live,
        vec![40],
        "F08: the live 40-frame incident was cut into {live:?} ({} bundles total)",
        closed.len()
    );
}

/// F09 (medium). Once a bundle is closed the bundler forgets it. A frame of that same
/// incident arriving late (the brief calls out late / out-of-order arrival) mints a second
/// event_id, so reviewers get the incident twice. The cloud only counts it, it does not stop it.
#[tokio::test]
async fn fixed_f09_late_frame_after_close_becomes_a_second_incident() {
    let cloud = Cloud::start().await;
    let clock = FakeClock::new();
    let mut edge = cloud.agent("tenant-a", "store-001", cloud.network(), clock.clone());
    let frames = incident("store-001", "cam-1", "track-1", t0(), 30, "skip_scan");
    let late = frames[15].clone();
    for (i, d) in frames.into_iter().enumerate() {
        if i != 15 {
            edge.observe(d).unwrap();
        }
    }
    clock.advance(10.0);
    assert_eq!(edge.flush(false).unwrap().len(), 1, "idle past the window: incident closed and queued");
    edge.observe(late).unwrap(); // frame 15 shows up 10 s late
    edge.flush(true).unwrap();
    assert_eq!(edge.drain(60.0).await.unwrap(), 0);
    cloud.dispatcher(DispatcherConfig::default()).drain(10).unwrap();

    let queue = cloud.state.store.queue_items("tenant-a").unwrap();
    let frames: Vec<u32> = queue.iter().map(|q| q.frame_count).collect();
    assert_eq!(
        queue.len(),
        1,
        "F09: reviewers see one incident as {} queue items, frame counts {frames:?}",
        queue.len()
    );
}

/// F10 (medium). The window slides with every frame and there is no cap on duration or frame
/// count. A track that stays in view (loitering, a parked cart, a stuck tracker id) never
/// closes: nothing reaches reviewers and memory grows without bound.
#[test]
fn fixed_f10_long_lived_track_never_closes() {
    let mut b = EventBundler::new("tenant-a", "store-001", std::time::Duration::from_secs(5), "cv-1");
    let mut closed = 0;
    let mut last = t0();
    for s in 0..1_800 {
        last = t0() + Duration::seconds(s);
        let det = RawDetection {
            store_id: "store-001".into(),
            camera_id: "cam-1".into(),
            track_id: "track-1".into(),
            ts: last,
            label: "loitering".into(),
            confidence: 0.9,
            frame_ref: format!("f{s}"),
        };
        closed += usize::from(b.add(det).is_some());
    }
    closed += b.flush(last, false).len();
    let still_open = b.flush(last, true);
    assert!(
        closed > 0,
        "F10: after 30 minutes and 1800 frames nothing was emitted; the open bundle holds {} frames",
        still_open[0].meta.frame_count
    );
}

/// F11 (medium). The edge never validates what it bundles against the contract it shares
/// with the cloud. One frame with confidence 1.01 (or a camera id with a space) makes the
/// whole bundle fail validation in the cloud (422), and the edge quarantines it for good.
#[tokio::test]
async fn fixed_f11_one_out_of_contract_frame_loses_the_whole_incident() {
    let cloud = Cloud::start().await;
    let mut lost = Vec::new();
    for (store, case) in [("store-001", "confidence 1.01 on one frame"), ("store-002", "camera id \"cam 1\"")] {
        let mut edge = cloud.agent("tenant-a", store, cloud.network(), FakeClock::new());
        let camera = if store == "store-002" { "cam 1" } else { "cam-1" };
        let mut frames = incident(store, camera, "track-1", t0(), 30, "shoplifting");
        if store == "store-001" {
            frames[7].confidence = 1.01;
        }
        for d in frames {
            edge.observe(d).unwrap();
        }
        let id = edge.flush(true).unwrap()[0];
        edge.drain(60.0).await.unwrap();
        if edge.outbox.state_of(&id).unwrap() != Some(OutboxState::Acked) {
            lost.push((case, edge.outbox.state_of(&id).unwrap()));
        }
    }
    assert!(lost.is_empty(), "F11: incidents that never reached the cloud: {lost:?}");
}

/// F12 (medium). Open bundles live only in memory. `event_id` is minted when the bundle
/// opens but nothing is persisted until it closes, so a crash in between loses the incident
/// (the brief asks for bundles to survive process crashes).
#[tokio::test]
async fn fixed_f12_open_bundles_are_lost_on_crash() {
    let cloud = Cloud::start().await;
    let clock = FakeClock::new();
    {
        let mut edge = cloud.agent("tenant-a", "store-001", cloud.network(), clock.clone());
        for d in incident("store-001", "cam-1", "track-1", t0(), 30, "shoplifting") {
            edge.observe(d).unwrap();
        }
    } // crash before the window expires
    let mut edge = cloud.agent("tenant-a", "store-001", cloud.network(), clock);
    edge.flush(true).unwrap();
    edge.drain(60.0).await.unwrap();
    assert_eq!(
        cloud.state.store.event_count("tenant-a").unwrap(),
        1,
        "F12: 30 observed frames vanished with the process"
    );
}

/// F13 (medium). Retry times are absolute wall-clock values. When the device clock is
/// stepped back (NTP fixing a drifted RTC, common on store hardware), every scheduled retry
/// sits in the future by the size of the step instead of by at most `max_delay_s`.
#[tokio::test]
async fn fixed_f13_wall_clock_step_back_stalls_retries() {
    let cloud = Cloud::start().await;
    let clock = FakeClock::new();
    let net = cloud.network();
    net.set_online(false);
    let mut edge = cloud.agent("tenant-a", "store-001", net.clone(), clock.clone());
    feed(&mut edge, "store-001", 1, 30);
    edge.process_due().await.unwrap(); // attempt 1 fails, retry scheduled within 0.5 s
    net.set_online(true);

    clock.advance(-3_600.0); // NTP steps the clock back one hour
    clock.advance(60.0); // a minute of real time passes: twice max_delay_s
    let acked = edge.process_due().await.unwrap();
    assert_eq!(acked, 1, "F13: network is up, 60 s elapsed (max backoff is 30 s) and the bundle is still not retried");
}

/// F14 (medium). The dispatcher has no claim/lease on rows and updates them without checking
/// `status = 'PENDING'`. Two instances both process the same poison pill and both increment
/// `dlq_messages_total`, the counter the README says to page on.
#[tokio::test]
async fn fixed_f14_two_dispatchers_double_count_dlq_metric() {
    let cloud = Cloud::start().await;
    for i in 0..40 {
        let start = t0() + Duration::seconds(60 * i);
        let req = committed_clip_request(&cloud, "tenant-a", "store-001", &format!("t{i}"), start);
        cloud.state.store.ingest(&req).unwrap();
        let key = cloud.state.storage.key_from_uri(&req.clip_uri).unwrap();
        cloud.state.storage.put(&key, b"bit rot").unwrap();
    }
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|s| {
        for _ in 0..2 {
            s.spawn(|| {
                let mut d =
                    cloud.dispatcher(DispatcherConfig { per_tenant_quota: 100, max_attempts: 1, ..Default::default() });
                barrier.wait();
                d.run_once().unwrap();
            });
        }
    });
    let rows = count(&cloud, "SELECT COUNT(*) FROM dlq");
    assert_eq!(rows, 40, "the DLQ table itself is protected by its primary key");
    assert_eq!(
        cloud.metrics.dlq_messages_total.total(),
        rows as f64,
        "F14: dlq_messages_total disagrees with the {rows} rows actually in the DLQ"
    );
}

/// F15 (medium). README triage step 3 tells operators to watch for spikes in
/// "422 idempotency key reused". No metric moves on that path (or on any other 4xx/409):
/// only the latency histogram changes, and validation rejections are not even logged.
#[tokio::test]
async fn fixed_f15_key_reuse_and_rejections_are_invisible_in_metrics() {
    let cloud = Cloud::start().await;
    let req = committed_clip_request(&cloud, "tenant-a", "store-001", "track-1", t0());
    let key = req.bundle.event_id.to_string();
    let body = serde_json::to_value(&req).unwrap();
    assert_eq!(post(&cloud, &body, &key).await.status(), 200);

    let without_latency =
        |text: String| text.lines().filter(|l| !l.contains("ingestion_latency_ms")).collect::<Vec<_>>().join("\n");
    let before = without_latency(scrape(&cloud).await);
    for i in 0..5 {
        let mut tampered = body.clone();
        tampered["bundle"]["incident_type"] = json!(format!("other-{i}"));
        assert_eq!(post(&cloud, &tampered, &key).await.status(), 422);
    }
    let mut drifted = body.clone();
    drifted["schema_version"] = json!("2.0");
    assert_eq!(post(&cloud, &drifted, &key).await.status(), 422);
    let after = without_latency(scrape(&cloud).await);
    assert_ne!(before, after, "F15: five key-reuse 422s and one schema-drift 422 left every counter untouched");
}

/// F16 (medium). Edge series used to live only in the edge process and reached `/metrics`
/// solely because the old harness shared one `Metrics` between edge and cloud. Fix: the agent
/// pushes a heartbeat. With separate metric registries, a store whose ingest keeps failing
/// still shows its backlog on the cloud scrape; a store that goes fully offline stops
/// refreshing `edge_last_seen_timestamp_seconds`, which is the offline alert.
/// (The reviewer's original assertion, a backlog visible while the store is fully offline,
/// cannot hold for any push or pull design and was rewritten.)
#[tokio::test]
async fn fixed_f16_edge_metrics_never_reach_a_scrape_when_processes_are_separate() {
    let cloud = Cloud::start().await;
    let edge_process_metrics = Arc::new(Metrics::default());
    let net = cloud.network();
    net.script_posts(&[common::Fault::DropRequest; 200]); // link up, every ingest attempt fails
    let cfg = EdgeConfig::new("tenant-a", "store-001", cloud.dir.path().join("edge-device"));
    let clock = FakeClock::new();
    let mut edge = EdgeAgent::open(cfg, net.clone(), edge_process_metrics.clone(), clock.clone()).unwrap();
    feed(&mut edge, "store-001", 4, 30);
    assert_eq!(edge.drain(120.0).await.unwrap(), 4);
    assert!(edge_process_metrics.upload_retries_total.total() > 0.0);

    let text = scrape(&cloud).await;
    let series = |t: &str| {
        t.lines().filter(|l| l.starts_with("edge_") || l.starts_with("upload_")).collect::<Vec<_>>().join("\n")
    };
    assert!(
        text.contains("edge_outbox_backlog{store_id=\"store-001\",tenant_id=\"tenant-a\"} 4"),
        "F16: a store with 4 bundles stuck must show them on the cloud scrape:\n{}",
        series(&text)
    );
    assert!(text.contains("upload_retries_total{store_id=\"store-001\",tenant_id=\"tenant-a\"}"));
    let last_seen = |t: &str| {
        t.lines()
            .find(|l| l.starts_with("edge_last_seen_timestamp_seconds{"))
            .and_then(|l| l.rsplit(' ').next())
            .and_then(|v| v.parse::<f64>().ok())
            .expect("last-seen gauge present")
    };
    let seen = last_seen(&text);
    assert!(seen > 0.0);

    // Store goes dark: no heartbeat can arrive, so last-seen stops moving.
    net.set_online(false);
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    clock.advance(60.0);
    edge.drain(60.0).await.unwrap();
    assert_eq!(last_seen(&scrape(&cloud).await), seen, "offline store is detected by a stale last-seen");
}

/// F17 (low). Nothing closes an idle bundle unless the embedding code calls `flush(false)`
/// itself: `observe` only closes a track when that same track reappears, `drain` never
/// flushes, and the crate ships no edge binary or run loop that would.
#[tokio::test]
async fn fixed_f17_idle_bundle_never_ships_without_a_manual_flush() {
    let cloud = Cloud::start().await;
    let clock = FakeClock::new();
    let mut edge = cloud.agent("tenant-a", "store-001", cloud.network(), clock.clone());
    for d in incident("store-001", "cam-1", "track-1", t0(), 30, "shoplifting") {
        edge.observe(d).unwrap();
    }
    clock.advance(600.0); // the shoplifter left ten minutes ago
    for d in incident("store-001", "cam-1", "track-2", t0() + Duration::seconds(600), 1, "skip_scan") {
        edge.observe(d).unwrap();
    }
    edge.drain(60.0).await.unwrap();
    assert_eq!(
        cloud.state.store.event_count("tenant-a").unwrap(),
        1,
        "F17: track-1 has been idle for 10 minutes (window is 5 s) and was never shipped"
    );
}

/// F18 (low). A detection carrying another store_id hits `assert_eq!` inside the bundler and
/// panics the agent (taking every open bundle with it, see F12) instead of returning `Err`.
#[tokio::test]
async fn fixed_f18_foreign_store_id_panics_the_agent() {
    let cloud = Cloud::start().await;
    let mut edge = cloud.agent("tenant-a", "store-001", cloud.network(), FakeClock::new());
    let det = incident("store-999", "cam-1", "track-1", t0(), 1, "skip_scan").remove(0);
    let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| edge.observe(det).is_err()));
    assert!(outcome.is_ok(), "F18: observe() panicked on a misconfigured camera instead of returning an error");
}

/// F19 (low). The cloud's semantic-duplicate check truncates timestamps to milliseconds and
/// uses inclusive bounds, so two incidents the edge correctly separated (gap = window +
/// 0.5 ms) raise `semantic_duplicates_total`, the "reviewers see duplicates" alert.
#[tokio::test]
async fn fixed_f19_sub_millisecond_gap_raises_false_semantic_duplicate() {
    let cloud = Cloud::start().await;
    let mut b = EventBundler::new("tenant-a", "store-001", std::time::Duration::from_secs(5), "cv-1");
    let first = incident("store-001", "cam-1", "track-1", t0(), 30, "skip_scan");
    let gap = Duration::seconds(5) + Duration::microseconds(500);
    let second = incident("store-001", "cam-1", "track-1", first[29].ts + gap, 30, "skip_scan");
    let mut closed: Vec<_> = first.into_iter().chain(second).filter_map(|d| b.add(d)).collect();
    closed.extend(b.flush(t0(), true));
    assert_eq!(closed.len(), 2, "the edge treats them as two incidents (gap is larger than the window)");
    for c in &closed {
        cloud.state.store.ingest(&commit_bundle(&cloud, c)).unwrap();
    }
    cloud.dispatcher(DispatcherConfig::default()).drain(10).unwrap();
    assert_eq!(
        cloud.metrics.semantic_duplicates_total.total(),
        0.0,
        "F19: two legitimately separate incidents were flagged as a semantic duplicate"
    );
}

/// F20 (low). `Idempotency-Key` is compared as a string against the lowercase hyphenated
/// UUID, so the same UUID in upper case is refused with 422 (and the edge would quarantine).
#[tokio::test]
async fn fixed_f20_uppercase_idempotency_key_is_refused() {
    let cloud = Cloud::start().await;
    let req = committed_clip_request(&cloud, "tenant-a", "store-001", "track-1", t0());
    let key = req.bundle.event_id.to_string().to_uppercase();
    let status = post(&cloud, &serde_json::to_value(&req).unwrap(), &key).await.status().as_u16();
    assert_eq!(status, 200, "F20: UUIDs are case-insensitive; an upper-case Idempotency-Key got {status}");
}

/// F21 (low). Label values are written to the exposition without escaping, and the edge does
/// not validate its own `tenant_id` / `store_id`. One bad config value produces a line no
/// Prometheus parser accepts, which fails the whole scrape, not just that series.
#[test]
fn fixed_f21_unvalidated_edge_ids_break_the_exposition_format() {
    let dir = tempfile::tempdir().unwrap();
    let metrics = Arc::new(Metrics::default());
    let cfg = EdgeConfig::new("ten\"ant", "store-001", dir.path());
    struct Offline;
    impl Transport for Offline {
        async fn put_clip(&self, _: &str, _: &[u8]) -> Result<String, TransportError> {
            Err(TransportError::Network("offline".into()))
        }
        async fn post_event(&self, _: &IngestRequest, _: u32) -> Result<UploadReceipt, TransportError> {
            Err(TransportError::Network("offline".into()))
        }
    }
    let opened = EdgeAgent::open(cfg, Offline, metrics.clone(), FakeClock::new()).is_ok();
    let text = metrics.render();
    let line = text.lines().find(|l| l.starts_with("edge_outbox_backlog{")).unwrap_or("");
    assert!(
        !opened || line.contains(r#"tenant_id="ten\"ant""#),
        "F21: agent accepted an id the contract forbids and rendered an unparseable sample: {line}"
    );
}

/// F22 (low, README accuracy). The README metrics table says `edge_outbox_backlog` reveals
/// "stores that stopped draining (offline or rejected)". REJECTED rows are excluded from
/// the gauge, so a store whose bundles are all quarantined reads as a healthy 0.
#[tokio::test]
async fn fixed_f22_backlog_gauge_hides_rejected_bundles() {
    let cloud = Cloud::start().await;
    let broken = HttpTransport::new(gateway(422).await, cloud.state.storage.clone());
    let mut edge = cloud.agent("tenant-a", "store-001", broken, FakeClock::new());
    feed(&mut edge, "store-001", 3, 30);
    edge.drain(60.0).await.unwrap();
    assert_eq!(edge.outbox.count(OutboxState::Rejected).unwrap(), 3);
    let gauge = cloud.metrics.edge_outbox_backlog.value(&[("tenant_id", "tenant-a"), ("store_id", "store-001")]);
    assert_eq!(gauge, 3.0, "F22: three bundles are stuck on the device and edge_outbox_backlog reads {gauge}");
}

/// F23 (low). `incident_type` and `model_version` are free text with no length or character
/// rules. A megabyte of markup is accepted, stored three times (events, outbox, queue item)
/// and handed to the reviewer UI as is.
#[tokio::test]
async fn fixed_f23_unbounded_free_text_reaches_the_review_queue() {
    let cloud = Cloud::start().await;
    let req = committed_clip_request(&cloud, "tenant-a", "store-001", "track-1", t0());
    let key = req.bundle.event_id.to_string();
    let mut body = serde_json::to_value(&req).unwrap();
    body["bundle"]["incident_type"] = json!(format!("<script>alert(1)</script>{}", "A".repeat(1 << 20)));
    let status = post(&cloud, &body, &key).await.status().as_u16();
    cloud.dispatcher(DispatcherConfig::default()).drain(10).unwrap();
    let queued = cloud.state.store.queue_items("tenant-a").unwrap();
    let shown = queued.first().map(|q| q.incident_type.len()).unwrap_or(0);
    assert!(
        (400..500).contains(&status),
        "F23: got {status}; a {shown}-byte incident_type starting with <script> is now in the investigator queue"
    );
}

// ================================================================ measurements (always pass)

/// Per-frame cost (journal insert on a long-lived NORMAL-sync connection) and per-ingest cost.
#[tokio::test]
async fn perf_per_frame_and_per_ingest_cost() {
    let cloud = Cloud::start().await;
    let mut edge = cloud.agent("tenant-a", "store-001", cloud.network(), FakeClock::new());
    let frames = incident("store-001", "cam-1", "track-1", t0(), 3_000, "skip_scan"); // 100 ms apart: one open bundle
    let t = Instant::now();
    for d in frames {
        edge.observe(d).unwrap();
    }
    let per_frame = t.elapsed() / 3_000;

    let reqs: Vec<_> = (0..300)
        .map(|i| {
            committed_clip_request(&cloud, "tenant-b", "store-001", &format!("t{i}"), t0() + Duration::seconds(60 * i))
        })
        .collect();
    let t = Instant::now();
    for r in &reqs {
        cloud.state.store.ingest(r).unwrap();
    }
    let per_ingest = t.elapsed() / 300;
    println!(
        "observe(): {per_frame:?} per frame with no bundle closing; \
         store.ingest(): {per_ingest:?} per event, about {:.0} events/s single writer",
        1.0 / per_ingest.as_secs_f64()
    );
}

// ================================================================ hardening (F24, F26, redrive)

/// F24. The HTTP client has a TLS backend: an https URL fails at connect time, not with
/// "scheme not supported".
#[tokio::test]
async fn fixed_f24_https_is_supported() {
    let err = reqwest::Client::new().get("https://127.0.0.1:9/").send().await.unwrap_err();
    assert!(err.is_connect(), "expected a connect error, got: {err:?}");
}

/// F26. A full spool refuses new clips with an error instead of filling the device disk.
#[tokio::test]
async fn fixed_f26_spool_quota_is_enforced() {
    let cloud = Cloud::start().await;
    let mut cfg = EdgeConfig::new("tenant-a", "store-001", edge_dir(&cloud, "tenant-a", "store-001"));
    cfg.max_spool_bytes = 500; // a 30-frame simulated clip is ~760 bytes
    let mut edge = EdgeAgent::open(cfg, cloud.network(), cloud.metrics.clone(), FakeClock::new()).unwrap();
    for d in incident("store-001", "cam-1", "track-1", t0(), 30, "skip_scan") {
        edge.observe(d).unwrap();
    }
    let err = edge.flush(true).unwrap_err().to_string();
    assert!(err.contains("spool full"), "{err}");
}

/// F26. ACKED rows are pruned after the retention period (on the heartbeat cadence).
#[tokio::test]
async fn fixed_f26_acked_rows_are_pruned() {
    let cloud = Cloud::start().await;
    let clock = FakeClock::new();
    let mut cfg = EdgeConfig::new("tenant-a", "store-001", edge_dir(&cloud, "tenant-a", "store-001"));
    cfg.acked_retention_s = 3_600.0;
    let mut edge = EdgeAgent::open(cfg, cloud.network(), cloud.metrics.clone(), clock.clone()).unwrap();
    feed(&mut edge, "store-001", 3, 30);
    assert_eq!(edge.drain(60.0).await.unwrap(), 0);
    assert_eq!(edge.outbox.count(OutboxState::Acked).unwrap(), 3);
    clock.advance(7_200.0);
    edge.process_due().await.unwrap();
    assert_eq!(edge.outbox.count(OutboxState::Acked).unwrap(), 0);
}

/// F26. Cloud retention drops dispatched bookkeeping but never an event still in flight.
#[tokio::test]
async fn fixed_f26_cloud_retention_keeps_in_flight_events() {
    let cloud = Cloud::start().await;
    let store = &cloud.state.store;
    for i in 0..4 {
        let req =
            committed_clip_request(&cloud, "tenant-a", "store-001", &format!("t{i}"), t0() + Duration::seconds(60 * i));
        store.ingest(&req).unwrap();
    }
    let mut d = cloud.dispatcher(DispatcherConfig { per_tenant_quota: 2, ..Default::default() });
    d.run_once().unwrap(); // 2 dispatched, 2 still pending
    let future = chrono::Utc::now() + Duration::days(1);
    let (outbox_rows, events) = store.prune(future, future).unwrap();
    assert_eq!((outbox_rows, events), (2, 2), "only fully dispatched events leave the ledger");
    assert_eq!(store.pending_outbox("tenant-a").unwrap(), 2);
    d.drain(10).unwrap();
    assert_eq!(store.queue_items("tenant-a").unwrap().len(), 4);
}

/// F26. With tokens configured, the token decides the tenant: no token is 401, another
/// tenant's token is 403 (and the edge keeps retrying instead of quarantining), the right
/// token works, and queue reads are scoped the same way.
#[tokio::test]
async fn fixed_f26_device_tokens_bind_tenants() {
    let cloud = Cloud::start_with_tokens(Some(&[("tok-a", "tenant-a"), ("tok-b", "tenant-b")])).await;
    let req = committed_clip_request(&cloud, "tenant-a", "store-001", "track-1", t0());
    let body = serde_json::to_value(&req).unwrap();
    let key = req.bundle.event_id.to_string();
    let send = |token: Option<&'static str>| {
        let rb = reqwest::Client::new()
            .post(format!("{}/v1/events", cloud.base_url))
            .header("Idempotency-Key", key.clone())
            .json(&body);
        async move { if let Some(t) = token { rb.bearer_auth(t) } else { rb }.send().await.unwrap().status().as_u16() }
    };
    assert_eq!(send(None).await, 401);
    assert_eq!(send(Some("tok-b")).await, 403);
    assert_eq!(send(Some("tok-a")).await, 200);

    let clock = FakeClock::new();
    let wrong = HttpTransport::new(&cloud.base_url, cloud.state.storage.clone()).with_token("tok-b");
    let mut edge = cloud.agent("tenant-a", "store-002", wrong, clock.clone());
    let id = feed(&mut edge, "store-002", 1, 30)[0];
    edge.drain(60.0).await.unwrap();
    assert_eq!(edge.outbox.state_of(&id).unwrap(), Some(OutboxState::ClipUploaded), "403 is retried, not quarantined");
    drop(edge);
    let right = HttpTransport::new(&cloud.base_url, cloud.state.storage.clone()).with_token("tok-a");
    let mut edge = cloud.agent("tenant-a", "store-002", right, clock);
    assert_eq!(edge.drain(60.0).await.unwrap(), 0);

    let q = |tok: &'static str| {
        let url = format!("{}/v1/tenants/tenant-a/queue", cloud.base_url);
        async move { reqwest::Client::new().get(url).bearer_auth(tok).send().await.unwrap().status().as_u16() }
    };
    assert_eq!((q("tok-a").await, q("tok-b").await), (200, 403));
}

/// F26. The queue endpoint pages with a keyset cursor instead of returning everything.
#[tokio::test]
async fn fixed_f26_queue_endpoint_paginates() {
    let cloud = Cloud::start().await;
    for i in 0..7 {
        let req =
            committed_clip_request(&cloud, "tenant-a", "store-001", &format!("t{i}"), t0() + Duration::seconds(60 * i));
        cloud.state.store.ingest(&req).unwrap();
    }
    cloud.dispatcher(DispatcherConfig::default()).drain(10).unwrap();
    let mut seen = Vec::new();
    let mut after = 0i64;
    loop {
        let url = format!("{}/v1/tenants/tenant-a/queue?limit=3&after_seq={after}", cloud.base_url);
        let page: Value = reqwest::get(url).await.unwrap().json().await.unwrap();
        let items = page["items"].as_array().unwrap();
        assert!(items.len() <= 3);
        seen.extend(items.iter().map(|i| i["event_id"].as_str().unwrap().to_owned()));
        match page["next_after_seq"].as_i64() {
            Some(n) => after = n,
            None => break,
        }
    }
    assert_eq!(seen.len(), 7);
    assert_eq!(seen.iter().collect::<HashSet<_>>().len(), 7);
}

/// F03 follow-up. Dead-lettered messages can be redriven once the cause is fixed.
#[tokio::test]
async fn fixed_f03_dlq_redrive_delivers_after_repair() {
    let cloud = Cloud::start().await;
    let req = committed_clip_request(&cloud, "tenant-a", "store-001", "track-1", t0());
    cloud.state.store.ingest(&req).unwrap();
    let key = cloud.state.storage.key_from_uri(&req.clip_uri).unwrap();
    let good = cloud.state.storage.get(&key).unwrap();
    cloud.state.storage.put(&key, b"bit rot").unwrap();
    let mut d = cloud.dispatcher(DispatcherConfig::default());
    d.drain(10).unwrap();
    assert_eq!(cloud.state.store.dlq_entries("tenant-a").unwrap().len(), 1);

    cloud.state.storage.put(&key, &good).unwrap(); // restored from the edge or a replica
    assert_eq!(cloud.state.store.redrive_dlq("tenant-a").unwrap(), 1);
    d.drain(10).unwrap();
    assert_eq!(cloud.state.store.queue_items("tenant-a").unwrap().len(), 1);
    assert!(cloud.state.store.dlq_entries("tenant-a").unwrap().is_empty());
}

/// F04 follow-up. Quarantined bundles can be requeued after a cloud-side fix.
#[tokio::test]
async fn fixed_f04_rejected_bundles_can_be_requeued() {
    let cloud = Cloud::start().await;
    let clock = FakeClock::new();
    let broken = HttpTransport::new(gateway(422).await, cloud.state.storage.clone());
    let mut edge = cloud.agent("tenant-a", "store-001", broken, clock.clone());
    feed(&mut edge, "store-001", 2, 30);
    edge.drain(60.0).await.unwrap();
    assert_eq!(edge.outbox.count(OutboxState::Rejected).unwrap(), 2);
    drop(edge);
    let mut edge = cloud.agent("tenant-a", "store-001", cloud.network(), clock);
    assert_eq!(edge.requeue_rejected().unwrap(), 2);
    assert_eq!(edge.drain(60.0).await.unwrap(), 0);
    assert_eq!(edge.outbox.count(OutboxState::Acked).unwrap(), 2);
}
