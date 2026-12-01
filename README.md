# edge-to-cloud-once

Reference implementation of **at-least-once delivery with an exactly-once effect** for video-derived AI incidents, from flaky store networks to a human review queue. Rust, axum, SQLite (WAL) and `cargo test`. No Docker, no cloud account.

## Problem

On-prem computer vision collapses 30 to 60 frames of a suspected incident (skip-scanning, shoplifting) into one bundle and ships it to the cloud for human review. Store links drop mid-request, sometimes **after** the server commits but **before** the `200 OK` arrives, so the edge must retry, and retries create duplicates. Reviewers must see every incident exactly once, one noisy tenant must never delay another, and operators need to tell a harmless retry storm apart from a real duplication bug.

## Architecture

```mermaid
flowchart LR
    subgraph Store["Store edge device"]
        CV["CV model<br/>per-frame detections"] --> B["Semantic bundler<br/>(store, camera, track, window)<br/>mints event_id once"]
        B --> O[("SQLite outbox<br/>PENDING → CLIP_UPLOADED → ACKED")]
        O --> W["Retry worker<br/>exp backoff + jitter"]
    end
    W -- "Phase A: PUT clip<br/>{tenant}/{store}/{event_id}.mp4" --> S[("Object storage<br/>deterministic keys")]
    W -- "Phase B: POST /v1/events<br/>Idempotency-Key: event_id" --> API["Ingest API"]
    API -- "200 + receipt<br/>(replayed on duplicates)" --> W
    subgraph Cloud
        API --> TX[("One transaction:<br/>INSERT events ON CONFLICT DO NOTHING<br/>+ INSERT outbox_queue if new")]
        TX --> D["Dispatcher<br/>fair round-robin per tenant"]
        D --> QA["Queue: tenant A"]
        D --> QB["Queue: tenant B"]
        D -- "poison pill after N attempts" --> DLQ[("DLQ")]
    end
```

## Two-layer deduplication

| | Layer 1: semantic (edge) | Layer 2: transport idempotency (cloud) |
|---|---|---|
| Removes | Many detections of **one physical incident** | Many deliveries of **one bundle** |
| Key | `(store_id, camera_id, track_id)` + time window | `UNIQUE(tenant_id, event_id)` |
| Where | `EventBundler` before the outbox | `INSERT ... ON CONFLICT DO NOTHING` in the ingest transaction |
| If it breaks | Reviewers get near-identical incidents with **different** `event_id`s | Reviewers get the **same** `event_id` twice |

The contract between the layers is simple: `event_id` is minted once when a bundle opens and persisted before any network call, so every retry carries the same key. A duplicate request gets `200 OK` with the original receipt (header `Idempotent-Replayed: true`), so the edge can clear its outbox. The same key with a different body is a client bug and gets `422`.

## Failure modes and mitigations

| Failure | Mitigation | Proven by |
|---|---|---|
| Connection drops after commit, before ACK | Edge only marks `ACKED` on a 200 receipt for its own `event_id`; cloud dedups and replays the receipt | `drop_before_ack_yields_exactly_one_queue_item` |
| Concurrent retries of the same event | Unique constraint + `BEGIN IMMEDIATE`; event row and outbox row commit atomically | `concurrent_duplicate_posts_enqueue_once` (5 HTTP), `unique_constraint_resolves_thread_race` (32 threads) |
| Store offline, process crash, late burst | Durable SQLite outbox (`synchronous=FULL`), jittered backoff, resume on restart | `offline_outage_then_late_burst_loses_nothing` (10 bundles from 75 frames, 35% chaos on reconnect) |
| Crash between clip upload and POST | `CLIP_UPLOADED` state resumes at phase B; `409` sends it back to phase A; deterministic keys make re-upload safe | `crash_between_phases_resumes_at_phase_b`, `lost_clip_is_reuploaded_after_409` |
| Noisy tenant backlog | Dispatcher takes at most `per_tenant_quota` per tenant per round | `noisy_tenant_cannot_starve_others` (300 vs 1) |
| Poison pills (bit rot, unparseable payload) | Consumer retries N times, then DLQ; healthy rows behind it flow in round one | `poison_pills_go_to_dlq_without_blocking` |
| Schema drift | Versioned contracts, major must match (`2.x` → 422), minor is additive (tolerant reader); edge quarantines non-retryable 4xx as `REJECTED` instead of retrying forever | `unknown_major_version_is_rejected...`, `non_retryable_rejection_is_quarantined...` |

The DLQ is only for payloads the consumer cannot process. Network retries live on the edge and offline buffering lives in the edge outbox. Neither ever reaches the DLQ.

## Production rollout and observability

**Mapping to production.** SQLite becomes Postgres (the same `ON CONFLICT DO NOTHING` + outbox pattern), object storage becomes S3/GCS with presigned PUTs, and the dispatcher becomes a relay into a log or queue partitioned by `tenant_id` (Kafka key or FIFO message group). Tenant identity comes from the device's mTLS certificate, not the body.

**Telemetry.** OpenTelemetry SDK on edge and cloud, exported to Prometheus, dashboards and alerts in Grafana. Every log line is JSON with `tenant_id`, `store_id`, `event_id` and `attempt`, and `X-Delivery-Attempt` carries the edge attempt into cloud logs, so a single `event_id` query shows the full story of a delivery.

| Metric | Watch for |
|---|---|
| `events_ingested_total`, `events_deduplicated_total` | Dedup ratio by tenant |
| `edge_outbox_backlog` | Stores that stopped draining (offline or rejected) |
| `upload_retries_total`, `ingestion_latency_ms` | Network health, p99 vs edge timeout |
| `dlq_messages_total`, `edge_rejected_total` | Should be ~0; page on any growth |
| `semantic_duplicates_total` | Should be 0; this one means reviewers see duplicates |

**Canary 5% → 20% → 100%.** Roll out by store cohort, tagging telemetry with `agent_version`. Promote only after a full business day per step with flat `dlq_messages_total`, `edge_rejected_total` and `semantic_duplicates_total`, a dedup ratio and p99 latency within baseline, and draining backlogs. Any gate breach rolls the cohort back automatically.

**Triage: duplicates spiked after a deploy.** Look at which counter moved.

1. `events_deduplicated_total` up and `semantic_duplicates_total` flat means **same-key retries**. Delivery works and reviewers are unaffected. Find what is losing ACKs (gateway timeout below p99 ingest latency, load balancer resets, a slow DB) by correlating `upload_retries_total` per store with `ingestion_latency_ms`.
2. `semantic_duplicates_total` up and `events_deduplicated_total` flat means **broken key generation**. The edge is minting a new `event_id` for the same incident (regenerated on retry, or a bundling window regression), so transport dedup cannot see it and reviewers can. Split by `agent_version`; if it is the canary cohort, roll back now.
3. Spikes in `422 idempotency key reused` mean the opposite bug: one key shared by different incidents.

`broken_key_generation_is_distinguishable_from_retries` runs this drill as a test.

## Quickstart

Requires a stable Rust toolchain (1.85+).

```bash
make test        # all 21 tests (or: cargo test)
make chaos       # just the failure-mode scenarios
make lint        # rustfmt + clippy -D warnings
make run         # cloud API + dispatcher on 127.0.0.1:8080, metrics at /metrics
```

```text
     Running tests/chaos.rs
test broken_key_generation_is_distinguishable_from_retries ... ok
test concurrent_duplicate_posts_enqueue_once ... ok
test drop_before_ack_yields_exactly_one_queue_item ... ok
test offline_outage_then_late_burst_loses_nothing ... ok
test poison_pills_go_to_dlq_without_blocking ... ok
test unique_constraint_resolves_thread_race ... ok
test noisy_tenant_cannot_starve_others ... ok
test result: ok. 7 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.15s
     Running tests/contracts.rs
test result: ok. 6 passed; 0 failed ...
     Running tests/edge.rs
test result: ok. 6 passed; 0 failed ...
     Running tests/observability.rs
test result: ok. 2 passed; 0 failed ...
```

The chaos tests run a real HTTP server on a random port. A `FaultyNetwork` proxy between edge and cloud drops requests before they arrive or drops responses after the server commits, either scripted or randomly with a fixed seed, and a fake clock makes backoff schedules run instantly.

| Path | Role |
|---|---|
| `src/contracts.rs` | Versioned wire schemas and validation |
| `src/edge_agent.rs` | Bundler, SQLite outbox, two-phase handoff, retry worker |
| `src/object_storage.rs` | Deterministic-key object store mock |
| `src/cloud_api.rs` | Ingest API and the atomic dedup + outbox transaction |
| `src/dispatcher.rs` | Fair per-tenant dispatch, consumer validation, DLQ |
| `src/metrics.rs` | Prometheus text metrics and JSON logging |
| `tests/common/mod.rs` | Fault-injecting proxy, fake clock, cloud harness |
