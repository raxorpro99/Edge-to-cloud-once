//! Test harness: a real cloud API on a random port, a fake clock, and a fault-injecting
//! network proxy that sits between the edge agent and the cloud.
#![allow(dead_code)]

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration, Utc};
use e2c::cloud_api::{AppState, router};
use e2c::contracts::{EdgeHeartbeat, IngestRequest, RawDetection, UploadReceipt};
use e2c::dispatcher::{Dispatcher, DispatcherConfig};
use e2c::edge_agent::{Clock, EdgeAgent, EdgeConfig, HttpTransport, SplitMix64, Transport, TransportError};
use e2c::metrics::Metrics;
use tempfile::TempDir;

// ---------------------------------------------------------------- fake clock

/// Time only moves when the agent sleeps, so backoff schedules run instantly in tests.
#[derive(Default)]
pub struct FakeClock(Mutex<f64>);

impl FakeClock {
    pub fn new() -> Arc<Self> {
        Arc::new(Self(Mutex::new(1_764_547_200.0))) // 2025-12-01T00:00:00Z
    }
    pub fn advance(&self, secs: f64) {
        *self.0.lock().unwrap() += secs;
    }
}

impl Clock for FakeClock {
    fn now(&self) -> f64 {
        *self.0.lock().unwrap()
    }
    fn sleep(&self, secs: f64) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        self.advance(secs.max(0.0));
        Box::pin(async {})
    }
}

// ---------------------------------------------------------------- fault-injecting proxy

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Fault {
    Pass,
    /// Connection fails before the request reaches the server.
    DropRequest,
    /// Server receives and commits, then the connection dies before the 200 reaches the edge.
    DropResponse,
}

pub struct FaultyNetwork<T> {
    inner: T,
    pub online: AtomicBool,
    post_script: Mutex<VecDeque<Fault>>,
    put_script: Mutex<VecDeque<Fault>>,
    chaos: Mutex<Option<(SplitMix64, f64)>>,
    pub post_calls: AtomicU32,
    pub put_calls: AtomicU32,
    /// Phase B requests the server committed but whose response the edge never saw.
    pub posts_dropped_after_commit: AtomicU32,
}

impl<T: Transport> FaultyNetwork<T> {
    pub fn new(inner: T) -> Arc<Self> {
        Arc::new(Self {
            inner,
            online: AtomicBool::new(true),
            post_script: Mutex::default(),
            put_script: Mutex::default(),
            chaos: Mutex::default(),
            post_calls: AtomicU32::new(0),
            put_calls: AtomicU32::new(0),
            posts_dropped_after_commit: AtomicU32::new(0),
        })
    }
    pub fn script_posts(&self, faults: &[Fault]) {
        self.post_script.lock().unwrap().extend(faults);
    }
    pub fn script_puts(&self, faults: &[Fault]) {
        self.put_script.lock().unwrap().extend(faults);
    }
    /// Randomly drop `rate` of calls (half before the server, half after it commits).
    pub fn chaos(&self, seed: u64, rate: f64) {
        *self.chaos.lock().unwrap() = Some((SplitMix64::new(seed), rate));
    }
    pub fn set_online(&self, up: bool) {
        self.online.store(up, Ordering::SeqCst);
    }

    fn next_fault(&self, script: &Mutex<VecDeque<Fault>>) -> Fault {
        if !self.online.load(Ordering::SeqCst) {
            return Fault::DropRequest;
        }
        if let Some(f) = script.lock().unwrap().pop_front() {
            return f;
        }
        let mut chaos = self.chaos.lock().unwrap();
        let Some((rng, rate)) = chaos.as_mut() else { return Fault::Pass };
        match (rng.next_f64() < *rate, rng.next_f64() < 0.5) {
            (false, _) => Fault::Pass,
            (true, true) => Fault::DropRequest,
            (true, false) => Fault::DropResponse,
        }
    }
}

fn reset() -> TransportError {
    TransportError::Network("connection reset by peer (injected)".into())
}

impl<T: Transport> Transport for FaultyNetwork<T> {
    async fn put_clip(&self, key: &str, data: &[u8]) -> Result<String, TransportError> {
        self.put_calls.fetch_add(1, Ordering::SeqCst);
        match self.next_fault(&self.put_script) {
            Fault::DropRequest => Err(reset()),
            Fault::DropResponse => self.inner.put_clip(key, data).await.and(Err(reset())),
            Fault::Pass => self.inner.put_clip(key, data).await,
        }
    }

    async fn post_event(&self, req: &IngestRequest, attempt: u32) -> Result<UploadReceipt, TransportError> {
        self.post_calls.fetch_add(1, Ordering::SeqCst);
        match self.next_fault(&self.post_script) {
            Fault::DropRequest => Err(reset()),
            Fault::DropResponse => {
                let committed = self.inner.post_event(req, attempt).await;
                if committed.is_ok() {
                    self.posts_dropped_after_commit.fetch_add(1, Ordering::SeqCst);
                }
                committed.and(Err(reset()))
            }
            Fault::Pass => self.inner.post_event(req, attempt).await,
        }
    }

    async fn heartbeat(&self, hb: &EdgeHeartbeat) -> Result<(), TransportError> {
        if !self.online.load(Ordering::SeqCst) {
            return Err(reset());
        }
        self.inner.heartbeat(hb).await
    }
}

// ---------------------------------------------------------------- cloud harness

pub struct Cloud {
    pub state: AppState,
    pub base_url: String,
    pub metrics: Arc<Metrics>,
    pub dir: TempDir,
}

impl Cloud {
    pub async fn start() -> Self {
        Self::start_with_tokens(None).await
    }

    /// Cloud with bearer-token auth: `tokens` maps device token -> tenant.
    pub async fn start_with_tokens(tokens: Option<&[(&str, &str)]>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let metrics = Arc::new(Metrics::default());
        let mut state = AppState::open(dir.path().join("cloud"), metrics.clone()).unwrap();
        if let Some(t) = tokens {
            state = state.with_tokens(t.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect());
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let app = router(state.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self { state, base_url, metrics, dir }
    }

    pub fn dispatcher(&self, cfg: DispatcherConfig) -> Dispatcher {
        Dispatcher::new(self.state.store.clone(), self.state.storage.clone(), self.metrics.clone(), cfg)
    }

    pub fn network(&self) -> Arc<FaultyNetwork<HttpTransport>> {
        FaultyNetwork::new(HttpTransport::new(&self.base_url, self.state.storage.clone()))
    }

    pub fn agent<T: Transport>(&self, tenant: &str, store: &str, transport: T, clock: Arc<FakeClock>) -> EdgeAgent<T> {
        let cfg = EdgeConfig::new(tenant, store, self.dir.path().join("edge").join(tenant).join(store));
        EdgeAgent::open(cfg, transport, self.metrics.clone(), clock).unwrap()
    }
}

// ---------------------------------------------------------------- fixtures

pub fn t0() -> DateTime<Utc> {
    DateTime::from_timestamp(1_764_547_200, 0).unwrap()
}

/// `frames` detections of one physical incident, 100 ms apart.
pub fn incident(
    store: &str,
    camera: &str,
    track: &str,
    start: DateTime<Utc>,
    frames: usize,
    label: &str,
) -> Vec<RawDetection> {
    (0..frames)
        .map(|i| RawDetection {
            store_id: store.into(),
            camera_id: camera.into(),
            track_id: track.into(),
            ts: start + Duration::milliseconds(100 * i as i64),
            label: label.into(),
            confidence: 0.80 + (i % 10) as f64 / 100.0,
            frame_ref: format!("{camera}/{track}/frame-{i:04}"),
        })
        .collect()
}

/// Build a complete phase-B request whose clip is already in object storage (phase A done).
/// Used to drive the cloud directly, bypassing the edge agent.
pub fn committed_clip_request(
    cloud: &Cloud,
    tenant: &str,
    store: &str,
    track: &str,
    start: DateTime<Utc>,
) -> IngestRequest {
    use e2c::edge_agent::EventBundler;
    use e2c::object_storage::ObjectStorage;
    use sha2::{Digest, Sha256};

    let mut bundler = EventBundler::new(tenant, store, std::time::Duration::from_secs(5), "cv-detector-1.4.2");
    for d in incident(store, "cam-1", track, start, 30, "skip_scan") {
        bundler.add(d);
    }
    let b = bundler.flush(start, true).pop().unwrap();
    let key = ObjectStorage::key_for(tenant, store, &b.meta.event_id);
    IngestRequest {
        schema_version: "1.0".into(),
        clip_uri: cloud.state.storage.put(&key, &b.clip).unwrap(),
        clip_sha256: hex::encode(Sha256::digest(&b.clip)),
        clip_size_bytes: b.clip.len() as u64,
        bundle: b.meta,
    }
}

pub async fn post(cloud: &Cloud, req: &serde_json::Value, key: &str) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("{}/v1/events", cloud.base_url))
        .header("Idempotency-Key", key)
        .json(req)
        .send()
        .await
        .unwrap()
}
