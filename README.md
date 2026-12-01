# edge-to-cloud-once

Reference implementation of **at-least-once delivery with an exactly-once effect** for video-derived AI incidents, from flaky store networks to a human review queue. Rust, axum and SQLite (WAL). No Docker, no cloud account.

## Problem

Stores run computer vision on site and fold 30 to 60 frame detections of a suspected incident into one bundle (clip plus metadata) that a human reviews in the cloud. Store networks drop connections at the worst moment, including after the server has committed but before the `200 OK` gets back, so the edge must retry and retries create duplicates. This design delivers every bundle at least once and shows it to a reviewer exactly once, keeps tenants from slowing each other down, and makes a retry storm easy to tell apart from a real duplication bug.

## Architecture

```mermaid
flowchart LR
    subgraph EDGE["Store edge device"]
        B["Semantic bundler<br/>frames to 1 bundle<br/>mints event_id once"] --> O[("SQLite outbox<br/>PENDING<br/>CLIP_UPLOADED<br/>ACKED")]
        O --> W["Retry worker<br/>backoff + jitter"]
    end
    subgraph HANDOFF["Two-phase handoff"]
        S[("A. Object storage<br/>tenant/store/event_id.mp4")]
        API["B. Ingest API<br/>Idempotency-Key = event_id"]
    end
    subgraph CLOUD["Cloud"]
        TX[("One transaction<br/>INSERT event<br/>ON CONFLICT DO NOTHING<br/>+ outbox row if new")]
        TX --> D["Dispatcher<br/>fair per tenant"]
        D --> QA["Queue<br/>tenant A"]
        D --> QB["Queue<br/>tenant B"]
        D -. "poison pill" .-> DLQ[("DLQ")]
    end
    W -- "PUT clip" --> S
    W -- "POST metadata" --> API
    API -. "200 + receipt<br/>(same one on duplicates)" .-> W
    API --> TX
```

## Two-layer deduplication

| | Layer 1: semantic (edge) | Layer 2: transport idempotency (cloud) |
|---|---|---|
| Removes | Many detections of **one physical incident** | Many deliveries of **one bundle** |
| Key | `(store, camera, track)` + time window | `UNIQUE(tenant_id, event_id)` |
| Where | Bundler, before the outbox | `INSERT ... ON CONFLICT DO NOTHING` in the ingest transaction |
| If it breaks | Same incident under **different** `event_id`s | Same `event_id` reviewed twice |
| Signal | `semantic_duplicates_total` rises | `events_deduplicated_total` rises, reviewers see nothing |

`event_id` is created once, when the bundle opens, and is journaled to disk before any network call. Every retry carries that same id. A duplicate gets `200 OK` with the original receipt and `Idempotent-Replayed: true`, so the edge can clear its outbox. The same id with a different incident is a client bug and gets `422`.

## Failure modes and mitigations

| Failure | Mitigation | Proven by |
|---|---|---|
| Connection drops after commit, before the ACK | Edge marks `ACKED` only on a 200 receipt for its own id. Cloud dedups and replays the receipt | `drop_before_ack_yields_exactly_one_queue_item`, `robust_crash_at_every_await_point_is_exactly_once` |
| Concurrent retries | Unique constraint plus `BEGIN IMMEDIATE`. Event row and outbox row commit together | `concurrent_duplicate_posts_enqueue_once` (5 HTTP), `unique_constraint_resolves_thread_race` (32 threads) |
| Store offline, agent crash, late burst | Open bundles are journaled, closed bundles sit in an fsynced outbox, retries use per-store jitter | `offline_outage_then_late_burst_loses_nothing`, `robust_chaos_50_seeds_zero_loss_zero_duplicates` |
| Torn or lost clip | API checks size and checksum before committing and answers `409`, so the edge uploads again while it still has the clip | `fixed_f02_torn_clip_upload...`, `lost_clip_is_reuploaded_after_409` |
| Poison pills | Retried N times, then parked in the DLQ, with redrive. Rows behind it keep flowing. A storage outage pauses dispatch and never counts toward the DLQ | `poison_pills_go_to_dlq_without_blocking`, `fixed_f03_*` |
| Schema drift | Major must match (`2.x` gets 422), minor versions only add fields. Only contract errors (400, 413, 415, 422) quarantine on the edge. 401, 403 and 404 from gateways are retried | `unknown_major_version_is_rejected...`, `fixed_f04_*`, `fixed_f05_*` |

The DLQ only ever holds payloads the consumer cannot process. Network retries live on the edge and offline buffering in the edge outbox.

## Production rollout and observability

**From simulation to production.** Swap SQLite for a replicated SQL database with the same `ON CONFLICT DO NOTHING` plus outbox pattern, the filesystem mock for an S3-compatible object store with presigned uploads and server-side checksums, and the dispatcher for a relay into a queue partitioned by `tenant_id`. Tenant identity comes from the device credential (here a bearer token, in production mTLS), never from the request body.

**Telemetry wiring.** The cloud exposes `/metrics` for Prometheus. Stores sit behind NAT and cannot be scraped, so each agent pushes a heartbeat with its backlog and counters, and the cloud republishes them. In production that heartbeat is an OpenTelemetry OTLP export to a collector. Grafana holds one dashboard per layer (edge, ingest, dispatch) and the alerts below. Logs are JSON lines carrying `tenant_id`, `store_id`, `event_id` and `attempt`. The edge sends its attempt number in `X-Delivery-Attempt`, so one query on `event_id` shows a delivery end to end.

| Metric | Watch for |
|---|---|
| `events_deduplicated_total` / `events_ingested_total` | Dedup ratio by tenant |
| `ingest_requests_total{outcome}` | Any growth in `key_reuse`, `invalid`, `clip_mismatch` |
| `edge_outbox_backlog`, `edge_last_seen_timestamp_seconds` | Stores that stopped draining, or went silent |
| `dlq_messages_total`, `edge_outbox_quarantined`, `edge_clips_lost_total` | Near zero. Page on growth |
| `semantic_duplicates_total` | Zero. Growth means reviewers see duplicates |

**Canary at 5%, 20%, 100% of stores.** Tag telemetry with the agent version and compare the canary cohort with the baseline. Hold each step for one business day. Promote when DLQ, quarantine and semantic duplicate counters are flat, the dedup ratio and p99 ingest latency sit within baseline, and backlogs drain. Roll back automatically on any breach.

**Duplicates spiked after a deploy. Which kind?**

1. `events_deduplicated_total` up, `semantic_duplicates_total` flat. Same-key retries. The system is doing its job and reviewers see nothing. Find what is losing ACKs by comparing retries per store with p99 `ingestion_latency_ms` and the gateway timeout.
2. `semantic_duplicates_total` up, `events_deduplicated_total` flat. Key generation is broken: the edge mints new ids for incidents it already sent, transport dedup cannot see it, reviewers can. Split by agent version and roll back the canary.
3. `ingest_requests_total{outcome="key_reuse"}` up. The opposite bug, one id shared by different incidents.

`broken_key_generation_is_distinguishable_from_retries` runs this drill as a test.

## Known limits

- SQLite has one writer, about 400 to 500 ingests per second here. Fairness applies at dispatch; ingest has no per-tenant rate limit yet.
- Bundler tombstones live in memory. A straggler frame that arrives after an agent restart can open a new incident, which `semantic_duplicates_total` will flag.
- The frame journal uses `synchronous=NORMAL`, so a power cut can drop the last frames of an incident still being collected. Closed bundles are fully fsynced.
- A store that is offline cannot report anything. It shows up as a stale `edge_last_seen_timestamp_seconds`.

## Quickstart

Requires a stable Rust toolchain (1.85+).

```bash
make test    # full suite (or: cargo test)
make chaos   # failure-mode scenarios plus the adversarial suite
make lint    # rustfmt + clippy -D warnings
make demo    # real cloud and edge processes: 5 incidents end to end
```

```text
     Running tests/adversarial.rs
test robust_chaos_50_seeds_zero_loss_zero_duplicates ... ok
test robust_crash_at_every_await_point_is_exactly_once ... ok
test fixed_f01_missing_spool_file_blocks_the_whole_outbox ... ok
...
test result: ok. 47 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 19.02s
     Running tests/chaos.rs
test drop_before_ack_yields_exactly_one_queue_item ... ok
test concurrent_duplicate_posts_enqueue_once ... ok
test offline_outage_then_late_burst_loses_nothing ... ok
test noisy_tenant_cannot_starve_others ... ok
test poison_pills_go_to_dlq_without_blocking ... ok
...
test result: ok. 7 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.67s
```

Chaos tests run a real HTTP server on a random port. A fault-injecting proxy between edge and cloud drops requests before they arrive or responses after the server commits, and a fake clock runs backoff schedules instantly. `tests/adversarial.rs` was written by an independent reviewer: `robust_*` tests passed from the start, `fixed_fNN_*` tests reproduced review findings and now guard the fixes.

<details>
<summary>Repository map</summary>

| Path | Role |
|---|---|
| `src/contracts.rs` | Versioned wire schemas and validation |
| `src/edge_agent.rs` | Bundler, journal, outbox, two-phase handoff, retry worker, heartbeat |
| `src/object_storage.rs` | Deterministic-key object store mock |
| `src/cloud_api.rs` | Ingest API, atomic dedup plus outbox, heartbeat, auth, retention |
| `src/dispatcher.rs` | Fair per-tenant dispatch, poison vs transient errors, DLQ |
| `src/metrics.rs` | Prometheus text metrics and JSON logging |
| `src/main.rs`, `src/bin/e2c-edge.rs` | Cloud and edge binaries |
| `tests/` | Chaos, contract, edge, observability and adversarial suites |

</details>
