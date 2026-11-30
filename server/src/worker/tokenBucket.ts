import type { RateLimiterSnapshot } from '@relay/shared';

export class TokenBucketRateLimiter {
  private tokens: number;
  private lastRefillMs: number;
  private readonly capacity: number;
  private readonly refillPerSec: number;
  private readonly nowFn: () => number;

  constructor(
    capacity: number,
    refillPerSec: number,
    nowFn: () => number = Date.now,
  ) {
    this.capacity = Math.max(1, capacity);
    this.refillPerSec = Math.max(0.1, refillPerSec);
    this.tokens = this.capacity;
    this.nowFn = nowFn;
    this.lastRefillMs = nowFn();
  }

  private refill(): void {
    const now = this.nowFn();
    const elapsedSec = Math.max(0, (now - this.lastRefillMs) / 1000);
    if (elapsedSec > 0) {
      this.tokens = Math.min(
        this.capacity,
        this.tokens + elapsedSec * this.refillPerSec,
      );
      this.lastRefillMs = now;
    }
  }

  tryConsume(count = 1): boolean {
    this.refill();
    if (this.tokens >= count) {
      this.tokens -= count;
      return true;
    }
    return false;
  }

  msUntilNextToken(): number {
    this.refill();
    if (this.tokens >= 1) return 0;
    const deficit = 1 - this.tokens;
    return Math.ceil((deficit / this.refillPerSec) * 1000);
  }

  getSnapshot(): RateLimiterSnapshot {
    this.refill();
    return {
      tokens: Number(this.tokens.toFixed(2)),
      capacity: this.capacity,
      refillPerSec: this.refillPerSec,
    };
  }
}
