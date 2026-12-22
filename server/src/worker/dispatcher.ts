import type { DeliveryAttempt, EventStatus, RelayEvent } from '@relay/shared';
import type { RelayConfig } from '../config.js';
import type { RelayStore } from '../db/types.js';
import { computeBackoffDelayMs, isRetryableStatus } from './backoff.js';
import { CircuitBreaker } from './circuitBreaker.js';
import { TokenBucketRateLimiter } from './tokenBucket.js';

export interface DispatcherHooks {
  onUpdate?: (reason: string) => void;
}

const errorText = (err: unknown) => (err instanceof Error ? err.message : String(err));

export class DeliveryDispatcher {
  private readonly store: RelayStore;
  private readonly config: RelayConfig;
  readonly circuitBreaker: CircuitBreaker;
  readonly rateLimiter: TokenBucketRateLimiter;
  private readonly hooks: DispatcherHooks;

  private timer: NodeJS.Timeout | null = null;
  private running = false;
  private tickInProgress = false;
  private nudgeRequested = false;
  private lastRequeueMs = 0;
  private readonly activeDeliveries = new Set<Promise<void>>();

  constructor(
    store: RelayStore,
    config: RelayConfig,
    hooks: DispatcherHooks = {},
  ) {
    this.store = store;
    this.config = config;
    this.hooks = hooks;
    this.circuitBreaker = new CircuitBreaker({
      failureThreshold: config.cbFailureThreshold,
      openDurationMs: config.cbOpenDurationMs,
      halfOpenSuccessThreshold: config.cbHalfOpenSuccessThreshold,
      onStateChange: () => this.hooks.onUpdate?.('circuit_breaker'),
    });
    this.rateLimiter = new TokenBucketRateLimiter(
      config.rateLimitCapacity,
      config.rateLimitRefillPerSec,
    );
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.timer = setInterval(() => {
      void this.tick();
    }, this.config.workerPollMs);
    this.timer.unref();
    void this.tick();
  }

  async stop(): Promise<void> {
    this.running = false;
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
    if (this.activeDeliveries.size > 0) {
      await Promise.allSettled(Array.from(this.activeDeliveries));
    }
  }

  nudge(): void {
    if (!this.running) return;
    if (this.tickInProgress) {
      this.nudgeRequested = true;
      return;
    }
    queueMicrotask(() => {
      void this.tick();
    });
  }

  async processOnce(): Promise<number> {
    return this.runTickInternal();
  }

  private async tick(): Promise<void> {
    if (!this.running || this.tickInProgress) return;
    this.tickInProgress = true;
    try {
      do {
        this.nudgeRequested = false;
        await this.runTickInternal();
      } while (this.running && this.nudgeRequested);
    } catch (err) {
      // The next poll retries; a database outage must not become an unhandled rejection.
      console.error('[relay-server] worker tick failed:', errorText(err));
    } finally {
      this.tickInProgress = false;
    }
  }

  // A claim whose result was never saved (database outage) would stay PROCESSING forever.
  // No live delivery outlasts its timeout, so three times that means it was abandoned.
  private async requeueStale(): Promise<void> {
    const now = Date.now();
    if (now - this.lastRequeueMs < this.config.deliveryTimeoutMs) return;
    this.lastRequeueMs = now;

    const cutoff = new Date(now - this.config.deliveryTimeoutMs * 3).toISOString();
    const requeued = await this.store.requeueStaleEvents(cutoff);
    if (requeued > 0) {
      console.warn(`[relay-server] requeued ${requeued} abandoned event(s)`);
      this.hooks.onUpdate?.('events_requeued');
    }
  }

  private async runTickInternal(): Promise<number> {
    await this.requeueStale();

    const availableSlots =
      this.config.workerConcurrency - this.activeDeliveries.size;
    if (availableSlots <= 0) return 0;

    const cbAllowance = this.circuitBreaker.maxAllowedDispatches();
    if (cbAllowance <= 0) return 0;

    const claimLimit = Math.min(availableSlots, cbAllowance);
    const nowIso = new Date().toISOString();
    const dueEvents = await this.store.claimDueEvents(claimLimit, nowIso);
    if (dueEvents.length === 0) return 0;

    const dispatched: Promise<void>[] = [];
    const deferredIds: string[] = [];

    for (const event of dueEvents) {
      if (!this.rateLimiter.tryConsume(1)) {
        deferredIds.push(event.id);
        continue;
      }

      if (!this.circuitBreaker.acquireSlot()) {
        deferredIds.push(event.id);
        continue;
      }

      const task = this.deliverEvent(event)
        .catch((err) => {
          console.error('[relay-server] delivery not recorded:', errorText(err));
        })
        .finally(() => {
          this.activeDeliveries.delete(task);
          if (this.running) {
            this.nudge();
          }
        });
      this.activeDeliveries.add(task);
      dispatched.push(task);
    }

    if (deferredIds.length > 0) {
      const deferMs = Math.max(100, this.rateLimiter.msUntilNextToken());
      const nextIso = new Date(Date.now() + deferMs).toISOString();
      await this.store.releaseClaimedEvents(deferredIds, nextIso);
    }

    if (dispatched.length > 0) {
      await Promise.allSettled(dispatched);
    }

    return dispatched.length;
  }

  private async deliverEvent(event: RelayEvent): Promise<void> {
    const attemptNumber = event.attemptCount + 1;
    const startedMs = Date.now();
    let statusCode: number | null = null;
    let responseBody: string | null = null;
    let errorMessage: string | null = null;
    let retryAfterHeader: string | null = null;
    let delivered = false;

    try {
      const res = await fetch(this.config.targetUrl, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Relay-Event-Id': event.eventId,
          'X-Relay-Event-Type': event.eventType,
          'X-Relay-Source': event.source,
          'X-Relay-Attempt': String(attemptNumber),
          'Idempotency-Key': event.idempotencyKey,
        },
        body: JSON.stringify({
          eventId: event.eventId,
          source: event.source,
          eventType: event.eventType,
          idempotencyKey: event.idempotencyKey,
          occurredAt: event.occurredAt,
          payload: event.payload,
        }),
        signal: AbortSignal.timeout(this.config.deliveryTimeoutMs),
      });

      statusCode = res.status;
      retryAfterHeader = res.headers.get('retry-after');
      const rawText = await res.text();
      responseBody = rawText.slice(0, 500);

      delivered = res.ok;
      if (!delivered) {
        errorMessage = `HTTP ${statusCode}${responseBody ? `: ${responseBody}` : ''}`;
      }
    } catch (err) {
      errorMessage = err instanceof Error ? err.message : String(err);
    }

    // Saved outside the try: a failed database write must not count as a failed delivery.
    if (delivered) {
      const durationMs = Date.now() - startedMs;
      const deliveredAt = new Date().toISOString();
      const deliveryLatencyMs = Math.max(
        0,
        Date.now() - Date.parse(event.createdAt),
      );

      this.circuitBreaker.recordSuccess();

      await this.store.recordAttemptAndTransition({
        eventRowId: event.id,
        attemptNumber,
        targetUrl: this.config.targetUrl,
        statusCode,
        durationMs,
        outcome: 'SUCCESS',
        errorMessage: null,
        responseBody,
        nextStatus: 'DELIVERED',
        nextAttemptAt: deliveredAt,
        deliveryLatencyMs,
        deliveredAt,
      });

      this.hooks.onUpdate?.('event_delivered');
      return;
    }

    const durationMs = Date.now() - startedMs;
    const retryable =
      statusCode === null || isRetryableStatus(statusCode);

    // Trip circuit breaker on network errors or 5xx (not 429 rate-limit or 4xx client errors)
    if (statusCode === null || statusCode >= 500) {
      this.circuitBreaker.recordFailure();
    }

    let nextStatus: EventStatus;
    let outcome: DeliveryAttempt['outcome'];
    let nextAttemptAt: string;

    if (!retryable) {
      nextStatus = 'DEAD_LETTER';
      outcome = 'PERMANENT_ERROR';
      nextAttemptAt = new Date().toISOString();
    } else if (attemptNumber >= event.maxAttempts) {
      nextStatus = 'DEAD_LETTER';
      outcome = 'RETRYABLE_ERROR';
      nextAttemptAt = new Date().toISOString();
    } else {
      const delayMs = computeBackoffDelayMs({
        attemptNumber,
        baseBackoffMs: this.config.baseBackoffMs,
        maxBackoffMs: this.config.maxBackoffMs,
        retryAfterHeader,
      });
      nextStatus = 'RETRYING';
      outcome = 'RETRYABLE_ERROR';
      nextAttemptAt = new Date(Date.now() + delayMs).toISOString();
    }

    await this.store.recordAttemptAndTransition({
      eventRowId: event.id,
      attemptNumber,
      targetUrl: this.config.targetUrl,
      statusCode,
      durationMs,
      outcome,
      errorMessage,
      responseBody,
      nextStatus,
      nextAttemptAt,
      deliveryLatencyMs: null,
      deliveredAt: null,
    });

    this.hooks.onUpdate?.(
      nextStatus === 'DEAD_LETTER' ? 'event_dead_letter' : 'event_retrying',
    );
  }
}
