# Architecture & Engineering Trade-Offs

## 1. Transactional Outbox + DB Unique Key vs. In-Memory Queue

### Why not an in-memory queue (`Array` / `EventEmitter`)?
- **Crash durability:** Process restarts or OOM kills drop in-flight webhooks silently.
- **Duplicate suppression:** An in-memory `Set` resets on restart and fails across horizontally scaled replicas.

### Chosen Design
- Incoming events are persisted synchronously in `events` with a `UNIQUE` constraint on `idempotency_key` before returning `202 Accepted`.
- Duplicate deliveries hit `INSERT OR IGNORE` (SQLite) or `ON CONFLICT (idempotency_key) DO NOTHING` (PostgreSQL) inside a transaction, atomically increment `deduplicated_count`, and return `200 OK` `{ status: "deduplicated" }` without scheduling a downstream write.
- **Zero-config local + production parity:** `SqliteRelayStore` (`better-sqlite3`, WAL mode) requires zero external infrastructure for local dev, while `PostgresRelayStore` (`pg`, activated via `DATABASE_URL`) uses `FOR UPDATE SKIP LOCKED` for multi-worker concurrency in production.

### Trade-Off
- Writes incur ~1–2ms disk/SQL transaction overhead compared to an in-memory buffer, trading sub-millisecond ingest latency for durability and strict at-most-once downstream dispatch per idempotency key.

---

## 2. Raw-Body HMAC-SHA256 + Timestamp Replay Window

### Why raw body instead of `JSON.stringify(req.body)`?
- Parsing and re-serializing JSON can alter whitespace, key ordering, or numeric formatting (`10.0` → `10`), causing valid signatures from Salesforce/CRM senders to fail verification.
- `/api/webhooks/ingest` mounts `express.raw({ type: '*/*' })` so the exact byte buffer received over the wire is verified.

### Canonical Signed Input & Timing-Safe Comparison
- Signature is computed over `${X-Relay-Timestamp}.${rawBody}` using HMAC-SHA256.
- Binding the timestamp into the HMAC prevents an attacker from re-stamping a captured payload with a fresh `X-Relay-Timestamp` header.
- Timestamps outside `±REPLAY_WINDOW_SECONDS` (default `300s`) are rejected with `401` before signature comparison, and digest equality uses `crypto.timingSafeEqual` on equal-length buffers.

---

## 3. Exponential Backoff with Full Jitter

### Why full jitter?
- Fixed intervals or unjittered exponential backoff cause **thundering herds**: when 500 webhooks fail during a 10-second outage, all 500 wake up and hammer the recovering microservice at the exact same millisecond.
- Full jitter (`delay = max(25, floor(random() * min(maxBackoff, base * 2^(attempt-1))))`) spreads retries evenly across the backoff window.
- When a downstream responds with `429 Too Many Requests` and a `Retry-After` header, the worker honors `Retry-After` (capped by `maxBackoffMs`).

### Retry Classification
- **Retryable (`RETRYING`):** `429`, `5xx`, network/DNS errors, and `AbortSignal.timeout` timeouts.
- **Non-retryable (`DEAD_LETTER`):** `4xx` responses other than `429` (e.g., `400`, `404`, `422`) transition directly to `DEAD_LETTER` on the first failure without wasting retry budget.

---

## 4. Per-Target Token Bucket + Circuit Breaker

- **Token Bucket (`TokenBucketRateLimiter`):** Caps sustained throughput and burstiness sent to a downstream microservice so replay bursts or backlog drains do not overwhelm downstream capacity.
- **Circuit Breaker (`CLOSED` → `OPEN` → `HALF_OPEN`):**
  - `5xx` and network errors increment consecutive failures; reaching `cbFailureThreshold` opens the circuit for `cbOpenDurationMs`.
  - While `OPEN`, the dispatcher does not claim queued events or waste retry attempts.
  - After cooldown, the breaker enters `HALF_OPEN` and permits a **single** trial probe at a time. Reaching `cbHalfOpenSuccessThreshold` consecutive successes closes the circuit; any probe failure immediately re-opens it.
  - `429` responses trigger backoff/rate-limit deferral without tripping the outage circuit breaker.

---

## 5. Safe DLQ Replay Without Breaking Idempotency

- Events exhausting `maxAttempts` or hitting permanent `4xx` errors move to `DEAD_LETTER` with full captured headers, JSON payload, and every `delivery_attempts` row preserved.
- Replaying a single event (`POST /api/events/:id/replay`) or batch (`POST /api/dlq/replay-batch`) transitions `DEAD_LETTER` → `PENDING`, extends `max_attempts = attempt_count + config.maxAttempts`, and **preserves the original `idempotency_key`** and prior attempt history.
- Downstream targets continue receiving the exact same `Idempotency-Key` header, guaranteeing zero duplicate side effects even across manual replays.
