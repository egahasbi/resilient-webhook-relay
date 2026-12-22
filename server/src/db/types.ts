import type {
  DeliveryAttempt,
  EventStatus,
  EventWithAttempts,
  RelayEvent,
} from '@relay/shared';

export interface IngestEventInput {
  eventId: string;
  source: string;
  eventType: string;
  idempotencyKey: string;
  occurredAt: string;
  payload: Record<string, unknown>;
  headers: Record<string, string>;
  maxAttempts: number;
}

export type IngestEventResult =
  | { outcome: 'accepted'; event: RelayEvent }
  | {
      outcome: 'deduplicated';
      existingId: string;
      eventId: string;
      idempotencyKey: string;
    };

export interface RecordAttemptInput {
  eventRowId: string;
  attemptNumber: number;
  targetUrl: string;
  statusCode: number | null;
  durationMs: number;
  outcome: DeliveryAttempt['outcome'];
  errorMessage: string | null;
  responseBody: string | null;
  nextStatus: EventStatus;
  nextAttemptAt: string;
  deliveryLatencyMs: number | null;
  deliveredAt: string | null;
}

export interface ListEventsQuery {
  status?: EventStatus;
  search?: string;
  limit?: number;
  offset?: number;
}

export interface StoreMetricsSnapshot {
  totalIngested: number;
  deduplicatedCount: number;
  deliveredCount: number;
  pendingCount: number;
  retryingCount: number;
  processingCount: number;
  deadLetterCount: number;
  p50LatencyMs: number | null;
  p95LatencyMs: number | null;
}

export interface RelayStore {
  init(): Promise<void>;
  close(): Promise<void>;
  ingestEvent(input: IngestEventInput): Promise<IngestEventResult>;
  claimDueEvents(limit: number, nowIso: string): Promise<RelayEvent[]>;
  recordAttemptAndTransition(input: RecordAttemptInput): Promise<RelayEvent>;
  releaseClaimedEvents(ids: string[], nextAttemptAtIso: string): Promise<void>;
  /** Puts events claimed before the cutoff and still PROCESSING back in the queue. */
  requeueStaleEvents(claimedBeforeIso: string): Promise<number>;
  listEvents(query: ListEventsQuery): Promise<{ events: RelayEvent[]; total: number }>;
  getEventWithAttempts(id: string): Promise<EventWithAttempts | null>;
  replayEvent(id: string, additionalAttempts: number): Promise<RelayEvent | null>;
  replayDeadLetterBatch(
    additionalAttempts: number,
    ids?: string[],
    limit?: number,
  ): Promise<string[]>;
  getMetricsSnapshot(): Promise<StoreMetricsSnapshot>;
  resetAll(): Promise<void>;
}

export function computePercentile(sortedAsc: number[], p: number): number | null {
  if (sortedAsc.length === 0) return null;
  const idx = Math.min(
    sortedAsc.length - 1,
    Math.max(0, Math.ceil(p * sortedAsc.length) - 1),
  );
  return sortedAsc[idx] ?? null;
}
