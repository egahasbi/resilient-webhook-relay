import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import cors from 'cors';
import express, {
  type NextFunction,
  type Request,
  type RequestHandler,
  type Response,
} from 'express';
import {
  BurstSimulationSchema,
  ReplayBatchSchema,
  WebhookIngestSchema,
  type BurstSimulationResponse,
  type EventStatus,
  type RelayMetrics,
  type WebhookIngestPayload,
} from '@relay/shared';
import { loadConfig, type RelayConfig } from './config.js';
import { createStore, type RelayStore } from './db/index.js';
import { createMockTargetRouter } from './mockTarget/router.js';
import { MockTargetService } from './mockTarget/service.js';
import { signPayload, verifyHmacSignature } from './security/hmac.js';
import { SseHub } from './sse/hub.js';
import { DeliveryDispatcher } from './worker/dispatcher.js';

export interface RelayAppContext {
  app: express.Express;
  config: RelayConfig;
  store: RelayStore;
  dispatcher: DeliveryDispatcher;
  mockTarget: MockTargetService;
  sseHub: SseHub;
  close: () => Promise<void>;
}

const VALID_STATUSES = new Set<EventStatus>([
  'PENDING',
  'PROCESSING',
  'RETRYING',
  'DELIVERED',
  'DEAD_LETTER',
]);

// Express 4 does not catch rejected promises, so one failed query would end the process.
const asyncRoute =
  <P = Record<string, string>>(handler: (req: Request<P>, res: Response) => Promise<void>): RequestHandler<P> =>
  (req, res, next) => {
    handler(req, res).catch(next);
  };

export async function createRelayApp(
  overrides: Partial<RelayConfig> = {},
): Promise<RelayAppContext> {
  const config = loadConfig(overrides);
  const store = await createStore(config);

  let scheduleBroadcast: (reason: string) => void = () => {};

  const mockTarget = new MockTargetService(() => {
    scheduleBroadcast('mock_target');
  });

  const dispatcher = new DeliveryDispatcher(store, config, {
    onUpdate: (reason) => {
      scheduleBroadcast(reason);
    },
  });

  const getMetrics = async (): Promise<RelayMetrics> => {
    const storeMetrics = await store.getMetricsSnapshot();
    return {
      ...storeMetrics,
      circuitBreaker: dispatcher.circuitBreaker.getSnapshot(),
      rateLimiter: dispatcher.rateLimiter.getSnapshot(),
      mockTarget: mockTarget.getSnapshot(),
      timestamp: new Date().toISOString(),
    };
  };

  const sseHub = new SseHub(getMetrics);
  scheduleBroadcast = (reason) => sseHub.scheduleBroadcast(reason);
  sseHub.startHeartbeat();

  if (config.autoStartWorker) {
    dispatcher.start();
  }

  const app = express();
  app.use(cors());

  // Built-in mock downstream microservice
  app.use('/mock-target', createMockTargetRouter(mockTarget));

  // Healthcheck
  app.get('/api/health', (_req, res) => {
    res.json({
      ok: true,
      db: config.databaseUrl ? 'postgres' : 'sqlite',
      targetUrl: config.targetUrl,
      timestamp: new Date().toISOString(),
    });
  });

  // Secure webhook ingestion with raw body capture + HMAC-SHA256 + replay window
  app.post(
    '/api/webhooks/ingest',
    express.raw({ type: '*/*', limit: '1mb' }),
    asyncRoute(async (req, res) => {
      const rawBody = Buffer.isBuffer(req.body)
        ? req.body
        : Buffer.from(
            typeof req.body === 'string'
              ? req.body
              : JSON.stringify(req.body ?? ''),
            'utf8',
          );

      const verification = verifyHmacSignature({
        secret: config.webhookSecret,
        signatureHeader: req.header('x-relay-signature'),
        timestampHeader: req.header('x-relay-timestamp'),
        rawBody,
        replayWindowSeconds: config.replayWindowSeconds,
      });

      if (!verification.ok) {
        res.status(verification.status).json({
          error: verification.message,
          code: verification.code,
        });
        return;
      }

      let parsedJson: unknown;
      try {
        parsedJson = JSON.parse(rawBody.toString('utf8'));
      } catch {
        res.status(400).json({
          error: 'Invalid JSON payload',
          code: 'INVALID_JSON',
        });
        return;
      }

      const validation = WebhookIngestSchema.safeParse(parsedJson);
      if (!validation.success) {
        res.status(400).json({
          error: 'Payload validation failed',
          code: 'VALIDATION_ERROR',
          details: validation.error.flatten(),
        });
        return;
      }

      const capturedHeaders: Record<string, string> = {};
      for (const name of [
        'content-type',
        'x-relay-signature',
        'x-relay-timestamp',
        'idempotency-key',
        'user-agent',
      ]) {
        const value = req.header(name);
        if (value) capturedHeaders[name] = value;
      }

      const result = await store.ingestEvent({
        ...validation.data,
        headers: capturedHeaders,
        maxAttempts: config.maxAttempts,
      });

      if (result.outcome === 'deduplicated') {
        sseHub.scheduleBroadcast('event_deduplicated');
        res.status(200).json({
          status: 'deduplicated',
          id: result.existingId,
          eventId: result.eventId,
          idempotencyKey: result.idempotencyKey,
        });
        return;
      }

      dispatcher.nudge();
      sseHub.scheduleBroadcast('event_ingested');
      res.status(202).json({
        status: 'accepted',
        id: result.event.id,
        eventId: result.event.eventId,
        idempotencyKey: result.event.idempotencyKey,
      });
    }),
  );

  // Metrics & SSE stream
  app.get('/api/metrics', asyncRoute(async (_req, res) => {
    const metrics = await getMetrics();
    res.json(metrics);
  }));

  app.get('/api/stream', asyncRoute(async (req, res) => {
    req.setTimeout(0);
    await sseHub.addClient(res);
  }));

  // Event & DLQ inspection
  app.get('/api/events', asyncRoute(async (req, res) => {
    const statusParam =
      typeof req.query.status === 'string' ? req.query.status : undefined;
    const status =
      statusParam && VALID_STATUSES.has(statusParam as EventStatus)
        ? (statusParam as EventStatus)
        : undefined;
    const search =
      typeof req.query.search === 'string' ? req.query.search : undefined;
    const limit =
      typeof req.query.limit === 'string' ? Number(req.query.limit) : 50;
    const offset =
      typeof req.query.offset === 'string' ? Number(req.query.offset) : 0;

    const result = await store.listEvents({
      status,
      search,
      limit: Number.isFinite(limit) ? limit : 50,
      offset: Number.isFinite(offset) ? offset : 0,
    });
    res.json(result);
  }));

  app.get('/api/events/:id', asyncRoute<{ id: string }>(async (req, res) => {
    const data = await store.getEventWithAttempts(req.params.id);
    if (!data) {
      res.status(404).json({ error: 'Event not found' });
      return;
    }
    res.json(data);
  }));

  // DLQ single & batch replay
  app.post('/api/events/:id/replay', asyncRoute<{ id: string }>(async (req, res) => {
    const existing = await store.getEventWithAttempts(req.params.id);
    if (!existing) {
      res.status(404).json({ error: 'Event not found' });
      return;
    }
    if (existing.event.status !== 'DEAD_LETTER') {
      res.status(409).json({
        error: `Only DEAD_LETTER events can be replayed (current status: ${existing.event.status})`,
      });
      return;
    }

    const replayed = await store.replayEvent(
      req.params.id,
      config.maxAttempts,
    );
    if (!replayed) {
      res.status(409).json({ error: 'Event could not be replayed' });
      return;
    }

    dispatcher.nudge();
    sseHub.scheduleBroadcast('dlq_replay');
    res.json({
      replayed: 1,
      eventIds: [replayed.id],
      event: replayed,
    });
  }));

  app.post('/api/dlq/replay-batch', express.json(), asyncRoute(async (req, res) => {
    const parsed = ReplayBatchSchema.safeParse(req.body ?? {});
    if (!parsed.success) {
      res.status(400).json({
        error: 'Invalid replay batch request',
        details: parsed.error.flatten(),
      });
      return;
    }

    const replayedIds = await store.replayDeadLetterBatch(
      config.maxAttempts,
      parsed.data.ids,
      parsed.data.limit,
    );

    if (replayedIds.length > 0) {
      dispatcher.nudge();
      sseHub.scheduleBroadcast('dlq_replay_batch');
    }

    res.json({
      replayed: replayedIds.length,
      eventIds: replayedIds,
    });
  }));

  // Self-contained Salesforce/CRM Burst Simulator
  app.post('/api/simulator/burst', express.json(), async (req, res) => {
    const parsed = BurstSimulationSchema.safeParse(req.body ?? {});
    if (!parsed.success) {
      res.status(400).json({
        error: 'Invalid burst request',
        details: parsed.error.flatten(),
      });
      return;
    }

    const { count, duplicateRatio, source, eventType } = parsed.data;
    const uniqueCount = Math.max(1, Math.round(count * (1 - duplicateRatio)));
    const duplicatesCount = count - uniqueCount;

    const uniqueEvents: WebhookIngestPayload[] = [];
    const batchId = crypto.randomUUID().slice(0, 8);
    const nowIso = new Date().toISOString();

    for (let i = 0; i < uniqueCount; i++) {
      const eventId = `evt_${batchId}_${String(i + 1).padStart(3, '0')}`;
      uniqueEvents.push({
        eventId,
        source,
        eventType,
        idempotencyKey: `sf_${batchId}_${i + 1}`,
        occurredAt: nowIso,
        payload: {
          accountId: `001xx000003DG${String(100 + i)}`,
          opportunityId: `006xx000004Op${String(200 + i)}`,
          stageName: 'Closed Won',
          amount: 12500 + i * 250,
          currency: 'USD',
          sequence: i + 1,
        },
      });
    }

    const allToSend: WebhookIngestPayload[] = [...uniqueEvents];
    for (let i = 0; i < duplicatesCount; i++) {
      const original = uniqueEvents[i % uniqueEvents.length]!;
      allToSend.push({
        ...original,
        // Simulate Salesforce Platform Event redelivery with same idempotencyKey
        occurredAt: new Date().toISOString(),
      });
    }

    // Interleave duplicates realistically across the burst
    for (let i = allToSend.length - 1; i > 0; i--) {
      const j = Math.floor(Math.random() * (i + 1));
      const tmp = allToSend[i]!;
      allToSend[i] = allToSend[j]!;
      allToSend[j] = tmp;
    }

    // Call ourselves over loopback. The public Host behind a TLS proxy answers plain
    // HTTP with a redirect, which turns the POST into a failure.
    const ingestUrl = `http://127.0.0.1:${req.socket.localPort ?? config.port}/api/webhooks/ingest`;
    const startedMs = Date.now();

    let accepted = 0;
    let deduplicated = 0;
    let failed = 0;

    const concurrency = 20;
    for (let i = 0; i < allToSend.length; i += concurrency) {
      const chunk = allToSend.slice(i, i + concurrency);
      await Promise.all(
        chunk.map(async (item) => {
          const rawBody = JSON.stringify(item);
          const timestampSec = Math.floor(Date.now() / 1000);
          const signature = signPayload(
            config.webhookSecret,
            timestampSec,
            rawBody,
          );

          try {
            const response = await fetch(ingestUrl, {
              method: 'POST',
              headers: {
                'Content-Type': 'application/json',
                'X-Relay-Timestamp': String(timestampSec),
                'X-Relay-Signature': signature,
                'Idempotency-Key': item.idempotencyKey,
              },
              body: rawBody,
            });
            if (response.status === 202) accepted += 1;
            else if (response.status === 200) deduplicated += 1;
            else failed += 1;
          } catch {
            failed += 1;
          }
        }),
      );
    }

    const result: BurstSimulationResponse = {
      requested: count,
      uniqueSent: uniqueCount,
      duplicatesSent: duplicatesCount,
      accepted,
      deduplicated,
      failed,
      durationMs: Date.now() - startedMs,
    };

    sseHub.scheduleBroadcast('burst_completed');
    res.json(result);
  });

  app.post('/api/simulator/circuit-breaker/reset', (_req, res) => {
    dispatcher.circuitBreaker.reset();
    dispatcher.nudge();
    sseHub.scheduleBroadcast('circuit_breaker_reset');
    res.json(dispatcher.circuitBreaker.getSnapshot());
  });

  app.post('/api/simulator/reset', asyncRoute(async (_req, res) => {
    await store.resetAll();
    mockTarget.reset();
    dispatcher.circuitBreaker.reset();
    sseHub.scheduleBroadcast('simulator_reset');
    res.json({ ok: true });
  }));

  // Serve built client static files in production if present
  const clientDistPath = path.resolve(process.cwd(), 'client/dist');
  const altClientDistPath = path.resolve(process.cwd(), '../client/dist');
  const staticDir = fs.existsSync(clientDistPath)
    ? clientDistPath
    : fs.existsSync(altClientDistPath)
      ? altClientDistPath
      : null;

  if (staticDir && process.env.NODE_ENV === 'production') {
    app.use(express.static(staticDir));
    app.get('*', (req, res, next) => {
      if (
        req.path.startsWith('/api') ||
        req.path.startsWith('/mock-target')
      ) {
        next();
        return;
      }
      res.sendFile(path.join(staticDir, 'index.html'));
    });
  }

  // Body-parser errors keep their 4xx status; anything else is a 500 without internals.
  app.use((err: Error & { status?: number }, _req: Request, res: Response, next: NextFunction) => {
    if (res.headersSent) {
      next(err);
      return;
    }
    const status = err.status && err.status < 500 ? err.status : 500;
    if (status === 500) console.error('[relay-server] request failed:', err.message);
    res.status(status).json({ error: status === 500 ? 'Internal server error' : err.message });
  });

  return {
    app,
    config,
    store,
    dispatcher,
    mockTarget,
    sseHub,
    close: async () => {
      sseHub.stop();
      await dispatcher.stop();
      await store.close();
    },
  };
}
