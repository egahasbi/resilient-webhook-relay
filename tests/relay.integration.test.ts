import { EventEmitter } from 'node:events';
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import request from 'supertest';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { createRelayApp, type RelayAppContext } from '../server/src/app.js';
import { PostgresRelayStore } from '../server/src/db/postgresStore.js';
import { signPayload } from '../server/src/security/hmac.js';

const SECRET = 'integration-test-secret';

function makeSignedHeaders(rawBody: string, timestampOffsetSec = 0) {
  const ts = Math.floor(Date.now() / 1000) + timestampOffsetSec;
  const sig = signPayload(SECRET, ts, rawBody);
  return {
    'Content-Type': 'application/json',
    'X-Relay-Timestamp': String(ts),
    'X-Relay-Signature': sig,
  };
}

async function waitFor(
  predicate: () => Promise<boolean>,
  timeoutMs = 5000,
  intervalMs = 30,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

describe('Resilient Webhook Relay integration', () => {
  const cleanups: Array<() => Promise<void>> = [];

  afterEach(async () => {
    while (cleanups.length > 0) {
      const fn = cleanups.pop()!;
      await fn();
    }
  });

  async function startTestServer(
    overrides: Parameters<typeof createRelayApp>[0] = {},
  ): Promise<{ ctx: RelayAppContext; baseUrl: string }> {
    const ctx = await createRelayApp({
      sqlitePath: ':memory:',
      webhookSecret: SECRET,
      workerPollMs: 25,
      baseBackoffMs: 30,
      maxBackoffMs: 120,
      maxAttempts: 3,
      cbFailureThreshold: 3,
      cbOpenDurationMs: 250,
      cbHalfOpenSuccessThreshold: 2,
      rateLimitCapacity: 100,
      rateLimitRefillPerSec: 100,
      autoStartWorker: false,
      ...overrides,
    });

    const server = await new Promise<http.Server>((resolve) => {
      const s = ctx.app.listen(0, '127.0.0.1', () => resolve(s));
    });
    const port = (server.address() as AddressInfo).port;
    const baseUrl = `http://127.0.0.1:${port}`;

    // Point dispatcher at this ephemeral server's /mock-target unless overridden
    if (!overrides.targetUrl) {
      (ctx.config as { targetUrl: string }).targetUrl =
        `${baseUrl}/mock-target/events`;
    }

    ctx.dispatcher.start();

    cleanups.push(async () => {
      await ctx.close();
      await new Promise<void>((resolve, reject) => {
        server.close((err) => (err ? reject(err) : resolve()));
      });
    });

    return { ctx, baseUrl };
  }

  it('rejects invalid HMAC signatures, stale timestamps, and invalid Zod payloads', async () => {
    const { ctx } = await startTestServer();

    const validBody = JSON.stringify({
      eventId: 'evt_sec_1',
      source: 'salesforce.platform_event',
      eventType: 'AccountUpdated__e',
      idempotencyKey: 'key_sec_1',
      occurredAt: new Date().toISOString(),
      payload: { name: 'Acme' },
    });

    // Wrong signature
    const badSigRes = await request(ctx.app)
      .post('/api/webhooks/ingest')
      .set('Content-Type', 'application/json')
      .set('X-Relay-Timestamp', String(Math.floor(Date.now() / 1000)))
      .set('X-Relay-Signature', 'sha256=' + '0'.repeat(64))
      .send(validBody);
    expect(badSigRes.status).toBe(401);
    expect(badSigRes.body.code).toBe('SIGNATURE_MISMATCH');

    // Replay window expired (600s old > 300s default)
    const staleHeaders = makeSignedHeaders(validBody, -600);
    const staleRes = await request(ctx.app)
      .post('/api/webhooks/ingest')
      .set(staleHeaders)
      .send(validBody);
    expect(staleRes.status).toBe(401);
    expect(staleRes.body.code).toBe('REPLAY_WINDOW_EXCEEDED');

    // Valid signature, invalid payload schema
    const invalidPayload = JSON.stringify({ eventId: '', payload: {} });
    const badSchemaRes = await request(ctx.app)
      .post('/api/webhooks/ingest')
      .set(makeSignedHeaders(invalidPayload))
      .send(invalidPayload);
    expect(badSchemaRes.status).toBe(400);
    expect(badSchemaRes.body.code).toBe('VALIDATION_ERROR');
  });

  it('suppresses concurrent duplicate idempotencyKeys with zero duplicate downstream writes', async () => {
    const { ctx, baseUrl } = await startTestServer();

    const payload = JSON.stringify({
      eventId: 'evt_dup_1',
      source: 'salesforce.platform_event',
      eventType: 'OpportunityClosedWon__e',
      idempotencyKey: 'sf_opp_006_dup_test',
      occurredAt: new Date().toISOString(),
      payload: { amount: 42000 },
    });

    const responses = await Promise.all(
      Array.from({ length: 10 }, () =>
        fetch(`${baseUrl}/api/webhooks/ingest`, {
          method: 'POST',
          headers: makeSignedHeaders(payload),
          body: payload,
        }),
      ),
    );

    const statuses = responses.map((r) => r.status);
    expect(statuses.filter((s) => s === 202)).toHaveLength(1);
    expect(statuses.filter((s) => s === 200)).toHaveLength(9);

    await waitFor(async () => {
      const m = await ctx.store.getMetricsSnapshot();
      return m.deliveredCount === 1;
    });

    const metrics = await ctx.store.getMetricsSnapshot();
    expect(metrics.totalIngested).toBe(10);
    expect(metrics.deduplicatedCount).toBe(9);
    expect(ctx.mockTarget.getSnapshot().uniqueKeysReceived).toBe(1);
    expect(ctx.mockTarget.getSnapshot().duplicateWritesDetected).toBe(0);
  });

  it('retries with backoff, transitions to DEAD_LETTER on outage, and replays cleanly to DELIVERED', async () => {
    const { ctx } = await startTestServer({
      maxAttempts: 3,
      cbFailureThreshold: 10, // Keep circuit closed so single event completes all 3 attempts promptly
    });

    ctx.mockTarget.setMode('OUTAGE');

    const body = JSON.stringify({
      eventId: 'evt_dlq_1',
      source: 'salesforce.platform_event',
      eventType: 'CaseEscalated__e',
      idempotencyKey: 'sf_case_dlq_1',
      occurredAt: new Date().toISOString(),
      payload: { priority: 'High' },
    });

    const ingestRes = await request(ctx.app)
      .post('/api/webhooks/ingest')
      .set(makeSignedHeaders(body))
      .send(body);
    expect(ingestRes.status).toBe(202);
    const rowId = ingestRes.body.id as string;

    await waitFor(async () => {
      const detail = await ctx.store.getEventWithAttempts(rowId);
      return detail?.event.status === 'DEAD_LETTER';
    });

    const dlqDetail = await ctx.store.getEventWithAttempts(rowId);
    expect(dlqDetail?.event.attemptCount).toBe(3);
    expect(dlqDetail?.attempts).toHaveLength(3);
    expect(dlqDetail?.attempts.every((a) => a.statusCode === 503)).toBe(true);

    // Restore target to HEALTHY and replay from DLQ
    ctx.mockTarget.setMode('HEALTHY');

    const replayRes = await request(ctx.app)
      .post(`/api/events/${rowId}/replay`)
      .send();
    expect(replayRes.status).toBe(200);
    expect(replayRes.body.replayed).toBe(1);

    await waitFor(async () => {
      const detail = await ctx.store.getEventWithAttempts(rowId);
      return detail?.event.status === 'DELIVERED';
    });

    const deliveredDetail = await ctx.store.getEventWithAttempts(rowId);
    expect(deliveredDetail?.attempts).toHaveLength(4);
    expect(deliveredDetail?.attempts[3]?.outcome).toBe('SUCCESS');
    expect(ctx.mockTarget.getSnapshot().uniqueKeysReceived).toBe(1);
    expect(ctx.mockTarget.getSnapshot().duplicateWritesDetected).toBe(0);
  });

  it('sends non-retryable 4xx responses directly to DEAD_LETTER without retrying', async () => {
    // Spin up a tiny target server returning 422 Unprocessable Entity
    const targetServer = http.createServer((_req, res) => {
      res.writeHead(422, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Invalid schema at target' }));
    });
    await new Promise<void>((resolve) =>
      targetServer.listen(0, '127.0.0.1', () => resolve()),
    );
    const targetPort = (targetServer.address() as AddressInfo).port;
    cleanups.push(
      () =>
        new Promise<void>((resolve, reject) =>
          targetServer.close((err) => (err ? reject(err) : resolve())),
        ),
    );

    const { ctx } = await startTestServer({
      targetUrl: `http://127.0.0.1:${targetPort}/events`,
      maxAttempts: 5,
    });

    const body = JSON.stringify({
      eventId: 'evt_perm_422',
      source: 'crm.webhook',
      eventType: 'InvalidRecord',
      idempotencyKey: 'perm_422_key',
      occurredAt: new Date().toISOString(),
      payload: { bad: true },
    });

    const res = await request(ctx.app)
      .post('/api/webhooks/ingest')
      .set(makeSignedHeaders(body))
      .send(body);
    expect(res.status).toBe(202);
    const rowId = res.body.id as string;

    await waitFor(async () => {
      const d = await ctx.store.getEventWithAttempts(rowId);
      return d?.event.status === 'DEAD_LETTER';
    });

    const detail = await ctx.store.getEventWithAttempts(rowId);
    expect(detail?.event.attemptCount).toBe(1);
    expect(detail?.attempts[0]?.outcome).toBe('PERMANENT_ERROR');
    expect(detail?.attempts[0]?.statusCode).toBe(422);
  });

  it('opens circuit breaker during outage and recovers to CLOSED after target heals', async () => {
    const { ctx } = await startTestServer({
      maxAttempts: 6,
      cbFailureThreshold: 3,
      cbOpenDurationMs: 250,
      cbHalfOpenSuccessThreshold: 2,
      baseBackoffMs: 40,
      maxBackoffMs: 100,
    });

    ctx.mockTarget.setMode('OUTAGE');

    // Ingest 4 events to trip threshold=3
    for (let i = 0; i < 4; i++) {
      const body = JSON.stringify({
        eventId: `evt_cb_${i}`,
        source: 'salesforce.platform_event',
        eventType: 'AccountUpdated__e',
        idempotencyKey: `cb_key_${i}`,
        occurredAt: new Date().toISOString(),
        payload: { index: i },
      });
      await request(ctx.app)
        .post('/api/webhooks/ingest')
        .set(makeSignedHeaders(body))
        .send(body);
    }

    await waitFor(
      async () => ctx.dispatcher.circuitBreaker.getSnapshot().state === 'OPEN',
    );
    expect(ctx.dispatcher.circuitBreaker.getSnapshot().state).toBe('OPEN');

    // Heal target and wait for HALF_OPEN -> CLOSED recovery
    ctx.mockTarget.setMode('HEALTHY');

    await waitFor(async () => {
      const m = await ctx.store.getMetricsSnapshot();
      return (
        ctx.dispatcher.circuitBreaker.getSnapshot().state === 'CLOSED' &&
        m.deliveredCount === 4
      );
    }, 6000);

    expect(ctx.dispatcher.circuitBreaker.getSnapshot().state).toBe('CLOSED');
    expect(ctx.mockTarget.getSnapshot().uniqueKeysReceived).toBe(4);
  });

  it('delivers the simulator burst when the public Host cannot be called back', async () => {
    const { baseUrl } = await startTestServer();

    // Behind a TLS proxy the public hostname answers plain HTTP with a redirect,
    // so the server must not use it to reach itself.
    const res = await request(baseUrl)
      .post('/api/simulator/burst')
      .set('Host', 'relay.example.invalid')
      .send({ count: 10, duplicateRatio: 0.2 });

    expect(res.status).toBe(200);
    expect(res.body).toMatchObject({ accepted: 8, deduplicated: 2, failed: 0 });
  });

  it('survives dropped Postgres connections, both idle and checked out', async () => {
    // Nothing connects until a query runs, so no database is needed here.
    const store = new PostgresRelayStore('postgres://u:p@127.0.0.1:1/none');
    const { pool } = store as unknown as { pool: EventEmitter };
    const client = new EventEmitter();
    pool.emit('connect', client);

    expect(() => pool.emit('error', new Error('idle client lost'))).not.toThrow();
    expect(() => client.emit('error', new Error('busy client lost'))).not.toThrow();
    await store.close();
  });

  it('answers 500 and keeps running while the database is failing', async () => {
    const { ctx, baseUrl } = await startTestServer();
    const down = new Error('database is down');
    vi.spyOn(ctx.store, 'listEvents').mockRejectedValue(down);
    const claim = vi.spyOn(ctx.store, 'claimDueEvents').mockRejectedValue(down);

    const res = await request(baseUrl).get('/api/events').timeout(2000);
    expect(res.status).toBe(500);
    expect(res.body).toEqual({ error: 'Internal server error' });

    // The worker keeps polling instead of dying on the first failed claim.
    await waitFor(async () => claim.mock.calls.length >= 3);
    expect((await request(baseUrl).get('/api/health')).status).toBe(200);
  });

  it('redelivers an event whose result could not be saved, instead of losing it', async () => {
    const { ctx } = await startTestServer({ deliveryTimeoutMs: 100 });
    vi.spyOn(ctx.store, 'recordAttemptAndTransition').mockRejectedValueOnce(
      new Error('database is down'),
    );

    const body = JSON.stringify({
      eventId: 'evt_stuck_1',
      source: 'salesforce.platform_event',
      eventType: 'CaseEscalated__e',
      idempotencyKey: 'sf_case_stuck_1',
      occurredAt: new Date().toISOString(),
      payload: { priority: 'High' },
    });
    const ingest = await request(ctx.app)
      .post('/api/webhooks/ingest')
      .set(makeSignedHeaders(body))
      .send(body);
    expect(ingest.status).toBe(202);
    const rowId = ingest.body.id as string;

    await waitFor(async () => {
      const detail = await ctx.store.getEventWithAttempts(rowId);
      return detail?.event.status === 'DELIVERED';
    });

    // Sent twice (at-least-once), written downstream once thanks to the Idempotency-Key.
    expect(ctx.mockTarget.getSnapshot().uniqueKeysReceived).toBe(1);
    const detail = await ctx.store.getEventWithAttempts(rowId);
    expect(detail?.attempts).toHaveLength(1);
  });

  it('requeues only events that have been in PROCESSING too long', async () => {
    const { ctx } = await startTestServer();
    await ctx.dispatcher.stop();
    await ctx.store.ingestEvent({
      eventId: 'evt_claim_1',
      source: 'salesforce.platform_event',
      eventType: 'CaseEscalated__e',
      idempotencyKey: 'sf_case_claim_1',
      occurredAt: new Date().toISOString(),
      payload: {},
      headers: {},
      maxAttempts: 3,
    });
    const claimedAt = new Date().toISOString();
    expect(await ctx.store.claimDueEvents(1, claimedAt)).toHaveLength(1);

    const before = new Date(Date.parse(claimedAt) - 1000).toISOString();
    const after = new Date(Date.parse(claimedAt) + 1000).toISOString();
    expect(await ctx.store.requeueStaleEvents(before)).toBe(0);
    expect(await ctx.store.requeueStaleEvents(after)).toBe(1);
    expect((await ctx.store.getMetricsSnapshot()).pendingCount).toBe(1);
  });
});
