# Resilient Webhook & Event Sync Relay

Delivers events from Salesforce or another CRM to your other services without losing or duplicating them, even when the receiving service is down.

**[Try the live demo](https://resilient-webhook-relay.ehrdev.my.id)**

![Relay console during a simulated outage: 40 events delivered, 40 held for retry, and 20 duplicates blocked](docs/console.webp)

*A simulated outage. The first 40 events were delivered, the next 40 are held safely until the receiver recovers, and 20 duplicates were blocked.*

## The problem

When a CRM sends an event straight to another service, three things often go wrong:

- **The same event arrives twice**, so a customer is billed or an order is shipped twice.
- **The receiver is down or too busy**, and the event is lost.
- **Everything retries at once**, and the service goes down again as soon as it recovers.

## How the relay handles it

| Situation | What the relay does |
|---|---|
| Event arrives | Checks its HMAC-SHA256 signature and age, then saves it to the database before replying |
| Same event sent again | Recognizes the `Idempotency-Key` and does not deliver it twice |
| Receiver returns an error | Retries with growing, randomized delays and respects `Retry-After` |
| Receiver keeps failing | Pauses delivery with a circuit breaker and sends one test event at a time until it recovers |
| Event fails 5 times, or the receiver rejects it as invalid (`4xx`) | Moves it to a dead-letter list, where you can inspect and replay it |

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

## Try it in 2 minutes

Use the [live demo](https://resilient-webhook-relay.ehrdev.my.id), or `http://localhost:5173` if you run it locally.

1. Click **Send 50 Events + 20% Dups**. 40 events are delivered and 10 duplicates are blocked.
2. In the **Mock Downstream Microservice** card, click **OUTAGE (100%)** to take the receiver down.
3. Send 50 more events. After a few errors the circuit breaker opens (`CB: OPEN`) and the new events wait under **In-Flight / Retry**.
4. Click **HEALTHY**. Within a few seconds the waiting events are delivered, with **0 duplicate writes**.
5. Click **Inspect** on any event to see its signed headers, payload, and every delivery attempt.

While the breaker is open, only one test event goes out every 10 seconds, so events take a while to reach the dead-letter list in this demo. The benchmark below covers dead-letter replay.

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
