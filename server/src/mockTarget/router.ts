import express from 'express';
import { MockTargetModeSchema } from '@relay/shared';
import type { MockTargetService } from './service.js';

export function createMockTargetRouter(service: MockTargetService): express.Router {
  const router = express.Router();

  router.post('/events', express.json(), async (req, res) => {
    const body = (req.body ?? {}) as Record<string, unknown>;
    const idempotencyKey =
      (req.header('idempotency-key') ??
        (typeof body.idempotencyKey === 'string' ? body.idempotencyKey : '')) ||
      'unknown-key';
    const eventId =
      (req.header('x-relay-event-id') ??
        (typeof body.eventId === 'string' ? body.eventId : '')) ||
      'unknown-event';
    const eventType =
      (req.header('x-relay-event-type') ??
        (typeof body.eventType === 'string' ? body.eventType : '')) ||
      'unknown-type';

    const result = await service.handleIncoming({
      idempotencyKey,
      eventId,
      eventType,
    });

    if (result.headers) {
      for (const [k, v] of Object.entries(result.headers)) {
        res.setHeader(k, v);
      }
    }

    res.status(result.statusCode).json(result.body);
  });

  router.get('/status', (_req, res) => {
    res.json(service.getSnapshot());
  });

  router.post('/mode', express.json(), (req, res) => {
    const parsed = MockTargetModeSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        error: 'Invalid mock target mode',
        details: parsed.error.flatten(),
      });
      return;
    }

    service.setMode(parsed.data.mode);
    res.json(service.getSnapshot());
  });

  router.post('/reset', (_req, res) => {
    service.reset();
    res.json(service.getSnapshot());
  });

  return router;
}
