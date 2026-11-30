export type EventStatus =
  | 'PENDING'
  | 'PROCESSING'
  | 'RETRYING'
  | 'DELIVERED'
  | 'DEAD_LETTER';

export type CircuitBreakerState = 'CLOSED' | 'OPEN' | 'HALF_OPEN';

export type MockTargetMode =
  | 'HEALTHY'
  | 'SLOW'
  | 'RATE_LIMITED'
  | 'FLAKY'
  | 'OUTAGE';

export interface WebhookIngestPayload {
  eventId: string;
  source: string;
  eventType: string;
  idempotencyKey: string;
  occurredAt: string;
  payload: Record<string, unknown>;
}

export interface RelayEvent {
  id: string;
  eventId: string;
  source: string;
  eventType: string;
  idempotencyKey: string;
  occurredAt: string;
  payload: Record<string, unknown>;
  headers: Record<string, string>;
  status: EventStatus;
  attemptCount: number;
  maxAttempts: number;
  nextAttemptAt: string;
  lastError: string | null;
  lastStatusCode: number | null;
  deliveryLatencyMs: number | null;
  createdAt: string;
  updatedAt: string;
  deliveredAt: string | null;
}

export interface DeliveryAttempt {
  id: string;
  eventRowId: string;
  attemptNumber: number;
  targetUrl: string;
  statusCode: number | null;
  durationMs: number;
  outcome: 'SUCCESS' | 'RETRYABLE_ERROR' | 'PERMANENT_ERROR' | 'CIRCUIT_OPEN';
  errorMessage: string | null;
  responseBody: string | null;
  createdAt: string;
}

export interface EventWithAttempts {
  event: RelayEvent;
  attempts: DeliveryAttempt[];
}

export interface CircuitBreakerSnapshot {
  state: CircuitBreakerState;
  consecutiveFailures: number;
  halfOpenSuccesses: number;
  openedAt: string | null;
  nextAttemptAt: string | null;
}

export interface RateLimiterSnapshot {
  tokens: number;
  capacity: number;
  refillPerSec: number;
}

export interface MockTargetSnapshot {
  mode: MockTargetMode;
  totalReceived: number;
  uniqueKeysReceived: number;
  duplicateWritesDetected: number;
  lastStatusCode: number | null;
  recentDeliveries: Array<{
    idempotencyKey: string;
    eventId: string;
    eventType: string;
    receivedAt: string;
    statusCode: number;
  }>;
}

export interface RelayMetrics {
  totalIngested: number;
  deduplicatedCount: number;
  deliveredCount: number;
  pendingCount: number;
  retryingCount: number;
  processingCount: number;
  deadLetterCount: number;
  p50LatencyMs: number | null;
  p95LatencyMs: number | null;
  circuitBreaker: CircuitBreakerSnapshot;
  rateLimiter: RateLimiterSnapshot;
  mockTarget: MockTargetSnapshot;
  timestamp: string;
}

export interface IngestResponse {
  status: 'accepted' | 'deduplicated';
  id?: string;
  eventId: string;
  idempotencyKey: string;
}

export interface BurstSimulationRequest {
  count?: number;
  duplicateRatio?: number;
  source?: string;
  eventType?: string;
}

export interface BurstSimulationResponse {
  requested: number;
  uniqueSent: number;
  duplicatesSent: number;
  accepted: number;
  deduplicated: number;
  failed: number;
  durationMs: number;
}

export interface ReplayResponse {
  replayed: number;
  eventIds: string[];
}
