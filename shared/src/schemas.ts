import { z } from 'zod';

export const WebhookIngestSchema = z.object({
  eventId: z.string().trim().min(1, 'eventId is required').max(128),
  source: z.string().trim().min(1, 'source is required').max(128),
  eventType: z.string().trim().min(1, 'eventType is required').max(128),
  idempotencyKey: z
    .string()
    .trim()
    .min(1, 'idempotencyKey is required')
    .max(256),
  occurredAt: z
    .string()
    .trim()
    .refine((val) => !Number.isNaN(Date.parse(val)), {
      message: 'occurredAt must be a valid ISO-8601 timestamp',
    }),
  payload: z.record(z.unknown()),
});

export const MockTargetModeSchema = z.object({
  mode: z.enum(['HEALTHY', 'SLOW', 'RATE_LIMITED', 'FLAKY', 'OUTAGE']),
});

export const BurstSimulationSchema = z.object({
  count: z.number().int().min(1).max(500).default(50),
  duplicateRatio: z.number().min(0).max(0.9).default(0.2),
  source: z.string().trim().min(1).max(128).default('salesforce.platform_event'),
  eventType: z.string().trim().min(1).max(128).default('OpportunityClosedWon__e'),
});

export const ReplayBatchSchema = z.object({
  ids: z.array(z.string().min(1)).optional(),
  limit: z.number().int().min(1).max(500).default(100),
});
