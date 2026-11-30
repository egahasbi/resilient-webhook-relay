import type {
  CircuitBreakerSnapshot,
  CircuitBreakerState,
} from '@relay/shared';

export interface CircuitBreakerOptions {
  failureThreshold: number;
  openDurationMs: number;
  halfOpenSuccessThreshold: number;
  nowFn?: () => number;
  onStateChange?: (snapshot: CircuitBreakerSnapshot) => void;
}

export class CircuitBreaker {
  private state: CircuitBreakerState = 'CLOSED';
  private consecutiveFailures = 0;
  private halfOpenSuccesses = 0;
  private halfOpenProbeInFlight = false;
  private openedAtMs: number | null = null;
  private readonly failureThreshold: number;
  private readonly openDurationMs: number;
  private readonly halfOpenSuccessThreshold: number;
  private readonly nowFn: () => number;
  private readonly onStateChange?: (snapshot: CircuitBreakerSnapshot) => void;

  constructor(options: CircuitBreakerOptions) {
    this.failureThreshold = Math.max(1, options.failureThreshold);
    this.openDurationMs = Math.max(100, options.openDurationMs);
    this.halfOpenSuccessThreshold = Math.max(
      1,
      options.halfOpenSuccessThreshold,
    );
    this.nowFn = options.nowFn ?? Date.now;
    this.onStateChange = options.onStateChange;
  }

  private refreshOpenToHalfOpen(): void {
    if (this.state === 'OPEN' && this.openedAtMs !== null) {
      const now = this.nowFn();
      if (now - this.openedAtMs >= this.openDurationMs) {
        this.state = 'HALF_OPEN';
        this.halfOpenSuccesses = 0;
        this.halfOpenProbeInFlight = false;
        this.onStateChange?.(this.getSnapshot());
      }
    }
  }

  /**
   * Returns max number of requests that can currently be dispatched:
   * - CLOSED: Infinity
   * - HALF_OPEN: 1 (if no probe in flight), else 0
   * - OPEN: 0
   */
  maxAllowedDispatches(): number {
    this.refreshOpenToHalfOpen();
    if (this.state === 'CLOSED') return Number.POSITIVE_INFINITY;
    if (this.state === 'HALF_OPEN') {
      return this.halfOpenProbeInFlight ? 0 : 1;
    }
    return 0;
  }

  acquireSlot(): boolean {
    this.refreshOpenToHalfOpen();
    if (this.state === 'CLOSED') return true;
    if (this.state === 'HALF_OPEN') {
      if (this.halfOpenProbeInFlight) return false;
      this.halfOpenProbeInFlight = true;
      return true;
    }
    return false;
  }

  recordSuccess(): void {
    if (this.state === 'HALF_OPEN') {
      this.halfOpenProbeInFlight = false;
      this.halfOpenSuccesses += 1;
      if (this.halfOpenSuccesses >= this.halfOpenSuccessThreshold) {
        this.state = 'CLOSED';
        this.consecutiveFailures = 0;
        this.halfOpenSuccesses = 0;
        this.openedAtMs = null;
      }
      this.onStateChange?.(this.getSnapshot());
      return;
    }

    if (this.consecutiveFailures > 0) {
      this.consecutiveFailures = 0;
      this.onStateChange?.(this.getSnapshot());
    }
  }

  recordFailure(): void {
    const now = this.nowFn();

    if (this.state === 'HALF_OPEN') {
      this.halfOpenProbeInFlight = false;
      this.state = 'OPEN';
      this.openedAtMs = now;
      this.halfOpenSuccesses = 0;
      this.onStateChange?.(this.getSnapshot());
      return;
    }

    if (this.state === 'CLOSED') {
      this.consecutiveFailures += 1;
      if (this.consecutiveFailures >= this.failureThreshold) {
        this.state = 'OPEN';
        this.openedAtMs = now;
        this.halfOpenSuccesses = 0;
      }
      this.onStateChange?.(this.getSnapshot());
    }
  }

  reset(): void {
    this.state = 'CLOSED';
    this.consecutiveFailures = 0;
    this.halfOpenSuccesses = 0;
    this.halfOpenProbeInFlight = false;
    this.openedAtMs = null;
    this.onStateChange?.(this.getSnapshot());
  }

  getSnapshot(): CircuitBreakerSnapshot {
    this.refreshOpenToHalfOpen();
    return {
      state: this.state,
      consecutiveFailures: this.consecutiveFailures,
      halfOpenSuccesses: this.halfOpenSuccesses,
      openedAt:
        this.openedAtMs !== null
          ? new Date(this.openedAtMs).toISOString()
          : null,
      nextAttemptAt:
        this.state === 'OPEN' && this.openedAtMs !== null
          ? new Date(this.openedAtMs + this.openDurationMs).toISOString()
          : null,
    };
  }
}
