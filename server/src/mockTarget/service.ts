import type { MockTargetMode, MockTargetSnapshot } from '@relay/shared';

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export class MockTargetService {
  private mode: MockTargetMode = 'HEALTHY';
  private totalReceived = 0;
  private readonly seenKeys = new Set<string>();
  private duplicateWritesDetected = 0;
  private lastStatusCode: number | null = null;
  private recentDeliveries: MockTargetSnapshot['recentDeliveries'] = [];
  private readonly onUpdate?: () => void;

  constructor(onUpdate?: () => void) {
    this.onUpdate = onUpdate;
  }

  getMode(): MockTargetMode {
    return this.mode;
  }

  setMode(mode: MockTargetMode): void {
    this.mode = mode;
    this.onUpdate?.();
  }

  reset(): void {
    this.totalReceived = 0;
    this.seenKeys.clear();
    this.duplicateWritesDetected = 0;
    this.lastStatusCode = null;
    this.recentDeliveries = [];
    this.onUpdate?.();
  }

  async handleIncoming(params: {
    idempotencyKey: string;
    eventId: string;
    eventType: string;
  }): Promise<{
    statusCode: number;
    headers?: Record<string, string>;
    body: Record<string, unknown>;
  }> {
    this.totalReceived += 1;

    if (this.mode === 'SLOW') {
      await sleep(800);
    } else if (this.mode === 'RATE_LIMITED') {
      this.lastStatusCode = 429;
      this.onUpdate?.();
      return {
        statusCode: 429,
        headers: { 'Retry-After': '1' },
        body: {
          error: 'Downstream rate limit exceeded',
          mode: this.mode,
        },
      };
    } else if (this.mode === 'OUTAGE') {
      this.lastStatusCode = 503;
      this.onUpdate?.();
      return {
        statusCode: 503,
        body: {
          error: 'Downstream microservice unavailable (simulated outage)',
          mode: this.mode,
        },
      };
    } else if (this.mode === 'FLAKY') {
      if (Math.random() < 0.5) {
        this.lastStatusCode = 503;
        this.onUpdate?.();
        return {
          statusCode: 503,
          body: {
            error: 'Transient 503 failure (simulated flaky target)',
            mode: this.mode,
          },
        };
      }
    }

    // Successful downstream write (HEALTHY, SLOW, or non-failing FLAKY)
    if (this.seenKeys.has(params.idempotencyKey)) {
      this.duplicateWritesDetected += 1;
    } else {
      this.seenKeys.add(params.idempotencyKey);
    }

    this.lastStatusCode = 200;
    this.recentDeliveries.unshift({
      idempotencyKey: params.idempotencyKey,
      eventId: params.eventId,
      eventType: params.eventType,
      receivedAt: new Date().toISOString(),
      statusCode: 200,
    });
    if (this.recentDeliveries.length > 25) {
      this.recentDeliveries.length = 25;
    }

    this.onUpdate?.();
    return {
      statusCode: 200,
      body: {
        received: true,
        idempotencyKey: params.idempotencyKey,
        mode: this.mode,
      },
    };
  }

  getSnapshot(): MockTargetSnapshot {
    return {
      mode: this.mode,
      totalReceived: this.totalReceived,
      uniqueKeysReceived: this.seenKeys.size,
      duplicateWritesDetected: this.duplicateWritesDetected,
      lastStatusCode: this.lastStatusCode,
      recentDeliveries: [...this.recentDeliveries],
    };
  }
}
