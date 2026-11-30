export interface BackoffOptions {
  attemptNumber: number; // 1-based attempt that just failed
  baseBackoffMs: number;
  maxBackoffMs: number;
  retryAfterHeader?: string | null;
  rng?: () => number;
}

/**
 * Computes exponential backoff with AWS-style full jitter:
 *   cap = min(maxBackoffMs, baseBackoffMs * 2^(attemptNumber - 1))
 *   delay = floor(rng() * cap) (with a minimum floor of 25ms)
 * If Retry-After header is present (seconds), honors it up to maxBackoffMs.
 */
export function computeBackoffDelayMs(options: BackoffOptions): number {
  const {
    attemptNumber,
    baseBackoffMs,
    maxBackoffMs,
    retryAfterHeader,
    rng = Math.random,
  } = options;

  const exponent = Math.max(0, attemptNumber - 1);
  const exponentialCap = Math.min(maxBackoffMs, baseBackoffMs * 2 ** exponent);
  const jittered = Math.max(25, Math.floor(rng() * exponentialCap));

  if (retryAfterHeader) {
    const seconds = Number(retryAfterHeader.trim());
    if (Number.isFinite(seconds) && seconds > 0) {
      const retryAfterMs = Math.min(maxBackoffMs, Math.round(seconds * 1000));
      return Math.max(jittered, retryAfterMs);
    }
  }

  return jittered;
}

export function isRetryableStatus(statusCode: number): boolean {
  return statusCode === 429 || statusCode >= 500;
}
