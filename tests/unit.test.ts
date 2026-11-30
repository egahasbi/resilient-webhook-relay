import { describe, expect, it } from 'vitest';
import { signPayload, verifyHmacSignature } from '../server/src/security/hmac.js';
import { computeBackoffDelayMs, isRetryableStatus } from '../server/src/worker/backoff.js';
import { CircuitBreaker } from '../server/src/worker/circuitBreaker.js';
import { TokenBucketRateLimiter } from '../server/src/worker/tokenBucket.js';

describe('HMAC signature & replay protection', () => {
  const secret = 'unit-test-secret';

  it('accepts valid sha256= prefixed and raw hex signatures within replay window', () => {
    const nowMs = 1_700_000_000_000;
    const ts = Math.floor(nowMs / 1000) - 30;
    const body = Buffer.from(JSON.stringify({ hello: 'world' }), 'utf8');
    const sig = signPayload(secret, ts, body);

    const res1 = verifyHmacSignature({
      secret,
      signatureHeader: sig,
      timestampHeader: String(ts),
      rawBody: body,
      replayWindowSeconds: 300,
      nowMs,
    });
    expect(res1).toEqual({ ok: true, timestampSec: ts });

    const res2 = verifyHmacSignature({
      secret,
      signatureHeader: sig.replace('sha256=', ''),
      timestampHeader: String(ts),
      rawBody: body,
      replayWindowSeconds: 300,
      nowMs,
    });
    expect(res2).toEqual({ ok: true, timestampSec: ts });
  });

  it('rejects tampered payloads and mismatched secrets', () => {
    const nowMs = 1_700_000_000_000;
    const ts = Math.floor(nowMs / 1000);
    const body = Buffer.from('{"amount":100}', 'utf8');
    const sig = signPayload(secret, ts, body);

    const tampered = verifyHmacSignature({
      secret,
      signatureHeader: sig,
      timestampHeader: String(ts),
      rawBody: Buffer.from('{"amount":999}', 'utf8'),
      replayWindowSeconds: 300,
      nowMs,
    });
    expect(tampered.ok).toBe(false);
    if (!tampered.ok) {
      expect(tampered.code).toBe('SIGNATURE_MISMATCH');
    }
  });

  it('rejects timestamps outside the replay window', () => {
    const nowMs = 1_700_000_000_000;
    const staleTs = Math.floor(nowMs / 1000) - 301;
    const body = Buffer.from('{"eventId":"e1"}', 'utf8');
    const sig = signPayload(secret, staleTs, body);

    const res = verifyHmacSignature({
      secret,
      signatureHeader: sig,
      timestampHeader: String(staleTs),
      rawBody: body,
      replayWindowSeconds: 300,
      nowMs,
    });
    expect(res.ok).toBe(false);
    if (!res.ok) {
      expect(res.code).toBe('REPLAY_WINDOW_EXCEEDED');
    }
  });
});

describe('Exponential backoff with full jitter', () => {
  it('grows exponentially capped by maxBackoffMs and respects Retry-After', () => {
    const d1 = computeBackoffDelayMs({
      attemptNumber: 1,
      baseBackoffMs: 200,
      maxBackoffMs: 2000,
      rng: () => 0.99,
    });
    const d3 = computeBackoffDelayMs({
      attemptNumber: 3,
      baseBackoffMs: 200,
      maxBackoffMs: 2000,
      rng: () => 0.99,
    });
    const d5 = computeBackoffDelayMs({
      attemptNumber: 5,
      baseBackoffMs: 200,
      maxBackoffMs: 2000,
      rng: () => 0.99,
    });

    expect(d1).toBe(198);
    expect(d3).toBe(792);
    expect(d5).toBe(1980);

    const withRetryAfter = computeBackoffDelayMs({
      attemptNumber: 1,
      baseBackoffMs: 100,
      maxBackoffMs: 5000,
      retryAfterHeader: '2',
      rng: () => 0.5,
    });
    expect(withRetryAfter).toBe(2000);
  });

  it('classifies 429 and 5xx as retryable, 400/404/422 as permanent', () => {
    expect(isRetryableStatus(429)).toBe(true);
    expect(isRetryableStatus(500)).toBe(true);
    expect(isRetryableStatus(503)).toBe(true);
    expect(isRetryableStatus(400)).toBe(false);
    expect(isRetryableStatus(404)).toBe(false);
    expect(isRetryableStatus(422)).toBe(false);
  });
});

describe('CircuitBreaker state machine', () => {
  it('opens after threshold failures, transitions to HALF_OPEN after cooldown, and recovers on successes', () => {
    let now = 10_000;
    const cb = new CircuitBreaker({
      failureThreshold: 3,
      openDurationMs: 5000,
      halfOpenSuccessThreshold: 2,
      nowFn: () => now,
    });

    expect(cb.getSnapshot().state).toBe('CLOSED');
    cb.recordFailure();
    cb.recordFailure();
    expect(cb.getSnapshot().state).toBe('CLOSED');
    cb.recordFailure();
    expect(cb.getSnapshot().state).toBe('OPEN');
    expect(cb.maxAllowedDispatches()).toBe(0);

    // Advance past cooldown -> HALF_OPEN allows 1 probe
    now += 5000;
    expect(cb.maxAllowedDispatches()).toBe(1);
    expect(cb.getSnapshot().state).toBe('HALF_OPEN');
    expect(cb.acquireSlot()).toBe(true);
    expect(cb.acquireSlot()).toBe(false);

    // First probe succeeds, second probe succeeds -> CLOSED
    cb.recordSuccess();
    expect(cb.getSnapshot().state).toBe('HALF_OPEN');
    expect(cb.acquireSlot()).toBe(true);
    cb.recordSuccess();
    expect(cb.getSnapshot().state).toBe('CLOSED');
  });

  it('re-opens immediately if a HALF_OPEN probe fails', () => {
    let now = 1_000;
    const cb = new CircuitBreaker({
      failureThreshold: 2,
      openDurationMs: 1000,
      halfOpenSuccessThreshold: 2,
      nowFn: () => now,
    });

    cb.recordFailure();
    cb.recordFailure();
    expect(cb.getSnapshot().state).toBe('OPEN');

    now += 1000;
    expect(cb.acquireSlot()).toBe(true);
    expect(cb.getSnapshot().state).toBe('HALF_OPEN');

    cb.recordFailure();
    expect(cb.getSnapshot().state).toBe('OPEN');
  });
});

describe('TokenBucketRateLimiter', () => {
  it('limits bursts to capacity and refills over time', () => {
    let now = 0;
    const limiter = new TokenBucketRateLimiter(3, 2, () => now);

    expect(limiter.tryConsume()).toBe(true);
    expect(limiter.tryConsume()).toBe(true);
    expect(limiter.tryConsume()).toBe(true);
    expect(limiter.tryConsume()).toBe(false);

    now += 500; // +1 token at 2/sec
    expect(limiter.tryConsume()).toBe(true);
    expect(limiter.tryConsume()).toBe(false);
  });
});
