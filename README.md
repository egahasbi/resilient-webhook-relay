# Resilient Webhook & Event Sync Relay

A production-grade TypeScript monorepo bridging **CRM / Salesforce Platform Events & Outbound Webhooks** and external microservices with cryptographic verification, strict idempotency, backpressure control, circuit breaking, and Dead-Letter Queue (DLQ) replay.

**Live demo:** https://resilient-webhook-relay.ehrdev.my.id

## Problem Statement

Naive webhook integrations between Salesforce/CRM and downstream microservices fail silently under real-world traffic:
1. **At-least-once CRM redeliveries** cause duplicate downstream mutations (double billing, duplicate fulfillment, race-condition overwrites) when `Idempotency-Key` isn't enforced atomically.
2. **Downstream outages or rate limits (`429` / `503`)** cause Salesforce callout timeouts or dropped events unless buffered in a durable outbox.
3. **Uncontrolled retries** trigger thundering herds against recovering microservices.
4. **Missing observability & DLQ tooling** forces engineers to grep logs or manually reconstruct failed payloads.

## Architecture

```text
+-----------------------------------+
| Salesforce / CRM / Webhook Sender |
| (WebhookEventPublisher.cls + HMAC) |
+-----------------+-----------------+
                  |  POST /api/webhooks/ingest
                  |  Headers: X-Relay-Timestamp, X-Relay-Signature, Idempotency-Key
                  v
+-------------------------------------------------------------------+
| Ingestion Gate (Express Raw Body + HMAC-SHA256 + Replay Window)   |
|  1. Verify |now - timestamp| <= 300s                              |
|  2. crypto.timingSafeEqual(HMAC-SHA256("${ts}.${rawBody}"))       |
|  3. Zod schema validation (WebhookIngestSchema)                   |
|  4. Transactional Outbox INSERT ... ON CONFLICT(idempotency_key)  |
|     -> New: 202 Accepted | Duplicate: 200 { status:"deduplicated"}|
+-----------------+-------------------------------------------------+
                  |
                  v
+-------------------------------------------------------------------+
| Durable Store: SQLite (better-sqlite3 WAL) or PostgreSQL (pg)     |
|  - events (status, attempt_count, next_attempt_at, idempotency_key)|
|  - delivery_attempts (full per-attempt timeline & HTTP responses) |
+-----------------+-------------------------------------------------+
                  |
                  v
+-------------------------------------------------------------------+
| Resilient Delivery Worker                                         |
|  - Configurable concurrency + Token Bucket rate limiter           |
|  - Circuit Breaker (CLOSED / OPEN / HALF_OPEN)                    |
|  - Exponential Backoff + Full Jitter (+ Retry-After support)      |
|  - 4xx (non-429) or maxAttempts exceeded -> DEAD_LETTER           |
+--------+-----------------------------------+----------------------+
         |                                   |
         | POST (with Idempotency-Key)       | GET /api/stream (SSE)
         v                                   v
+-------------------------+       +---------------------------------+
| Downstream Microservice |       | React Observability & DLQ UI    |
| (or built-in /mock-target|      | - Live KPIs, p50/p95, CB state  |
|  5-mode fault simulator)|       | - Burst Generator & DLQ Replay  |
+-------------------------+       +---------------------------------+
```

## Tech Stack

- **Backend (`server/`):** Node.js 20+, TypeScript, Express, Zod, `better-sqlite3` (zero-config local default) + PostgreSQL (`pg` via `DATABASE_URL`).
- **Frontend (`client/`):** React, TypeScript, Vite, Tailwind CSS, Lucide Icons, Server-Sent Events (`GET /api/stream`).
- **Shared (`shared/`):** Shared TypeScript contracts and Zod validation schemas.
- **Salesforce DX (`salesforce/`):** `WebhookEventPublisher.cls` & `WebhookEventPublisherTest.cls` demonstrating HMAC-SHA256 signing and deterministic `Idempotency-Key` generation in Apex.

## Quickstart

### 1. Local Development (Zero External Setup)

```bash
npm install
npm run dev
```

- Dashboard UI: `http://localhost:5173`
- Relay API & Mock Downstream: `http://localhost:4000`
- Local SQLite database (`./relay.db`) is created automatically on startup.

### 2. Docker Compose (Relay + PostgreSQL)

```bash
docker compose up --build
```

- Serves both the API and built React console on `http://localhost:4000` backed by PostgreSQL 16.

## 2-Minute Interactive Demo Walkthrough

1. Open `http://localhost:5173`.
2. **Verify healthy ingestion & deduplication:** Click **Send 50 Events + 20% Dups**. Watch ~40 unique events deliver (`202` → `DELIVERED`) and ~10 duplicate deliveries suppress at ingest (`200 deduplicated`), with **Downstream dup writes: 0**.
3. **Simulate downstream outage:** In the **Mock Downstream Microservice** card, click **OUTAGE (100%)**.
4. **Trigger burst during outage:** Click **Send 50 Events + 20% Dups** again. Watch consecutive `503` failures trip the **Circuit Breaker (`OPEN`)**, retry with exponential backoff + jitter, and land in **Dead Letter (DLQ)**.
5. **Inspect failure timeline:** Switch to the **Dead Letter (DLQ)** tab and click **Inspect** on any event to view captured signed headers, JSON payload, and every attempt's status code and latency.
6. **Heal & 100% recover:** Switch `/mock-target` back to **HEALTHY**, then click **Replay All DLQ (N)**. All dead-letter events re-queue and deliver (`DELIVERED`) with **0 duplicate downstream writes**.

## Architectural Trade-Offs

See [docs/ARCHITECTURE_TRADEOFFS.md](docs/ARCHITECTURE_TRADEOFFS.md) for detailed trade-off analysis covering:
- Transactional DB outbox + unique-key idempotency vs. in-memory queues
- Raw-body HMAC-SHA256 verification + timestamp binding
- Exponential backoff with full jitter and `Retry-After` handling
- Token-bucket rate limiting + `CLOSED`/`OPEN`/`HALF_OPEN` circuit breaker semantics
- Idempotent DLQ replay preserving original `idempotency_key` and attempt history

## Quality Gates & Benchmark

```bash
npm run typecheck   # TypeScript checks across shared, server, client
npm run lint        # ESLint across monorepo
npm test            # Vitest unit + Supertest integration suite
npm run build       # Production build for shared, server, client
npm run bench       # Reproducible local throughput, latency & recovery benchmark
```

### Observed Benchmark Run

Run locally on Node.js `v24.22.1` (Windows x64, SQLite `:memory:`, `workerConcurrency=8`) via `npm run bench`:

- **Phase 1 (250 signed requests: 200 unique + 50 duplicates, `HEALTHY` target):**
  - Accepted / Deduplicated: `200` accepted / `50` deduplicated (`0` failed)
  - Ingest throughput: `598.1 req/sec` (`418ms`)
  - End-to-end delivery throughput: `353.4 events/sec` (`566ms`)
  - Delivery latency `p50` / `p95`: `206ms` / `228ms`
  - Duplicate suppression rate: `100.0%` (`0` duplicate downstream writes)
- **Phase 2 (40 events under `OUTAGE` → `DEAD_LETTER` → `HEALTHY` + batch replay):**
  - Replayed from DLQ: `40` in `62ms`
  - DLQ recovery rate: `100.0%` (`240 / 240` delivered, `0` duplicate downstream writes)
