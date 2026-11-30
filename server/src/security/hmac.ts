import crypto from 'node:crypto';

export interface VerifyHmacOptions {
  secret: string;
  signatureHeader: string | undefined;
  timestampHeader: string | undefined;
  rawBody: Buffer;
  replayWindowSeconds: number;
  nowMs?: number;
}

export type VerifyHmacResult =
  | { ok: true; timestampSec: number }
  | { ok: false; status: 401; code: string; message: string };

/**
 * Generates a canonical HMAC-SHA256 signature over `${timestampSec}.${rawBody}`.
 */
export function signPayload(
  secret: string,
  timestampSec: number,
  rawBody: Buffer | string,
): string {
  const payloadBuf = Buffer.isBuffer(rawBody)
    ? rawBody
    : Buffer.from(rawBody, 'utf8');
  const prefix = Buffer.from(`${timestampSec}.`, 'utf8');
  const mac = crypto
    .createHmac('sha256', secret)
    .update(Buffer.concat([prefix, payloadBuf]))
    .digest('hex');
  return `sha256=${mac}`;
}

/**
 * Verifies X-Relay-Timestamp replay tolerance and X-Relay-Signature via timingSafeEqual.
 */
export function verifyHmacSignature(options: VerifyHmacOptions): VerifyHmacResult {
  const {
    secret,
    signatureHeader,
    timestampHeader,
    rawBody,
    replayWindowSeconds,
    nowMs = Date.now(),
  } = options;

  if (!timestampHeader || !timestampHeader.trim()) {
    return {
      ok: false,
      status: 401,
      code: 'MISSING_TIMESTAMP',
      message: 'Missing X-Relay-Timestamp header',
    };
  }

  const timestampSec = Number(timestampHeader.trim());
  if (!Number.isFinite(timestampSec) || timestampSec <= 0) {
    return {
      ok: false,
      status: 401,
      code: 'INVALID_TIMESTAMP',
      message: 'X-Relay-Timestamp must be a valid Unix epoch in seconds',
    };
  }

  const nowSec = Math.floor(nowMs / 1000);
  if (Math.abs(nowSec - timestampSec) > replayWindowSeconds) {
    return {
      ok: false,
      status: 401,
      code: 'REPLAY_WINDOW_EXCEEDED',
      message: `Timestamp outside allowed ${replayWindowSeconds}s replay window`,
    };
  }

  if (!signatureHeader || !signatureHeader.trim()) {
    return {
      ok: false,
      status: 401,
      code: 'MISSING_SIGNATURE',
      message: 'Missing X-Relay-Signature header',
    };
  }

  const normalized = signatureHeader.trim().toLowerCase();
  const providedHex = normalized.startsWith('sha256=')
    ? normalized.slice('sha256='.length)
    : normalized;

  if (!/^[0-9a-f]{64}$/.test(providedHex)) {
    return {
      ok: false,
      status: 401,
      code: 'INVALID_SIGNATURE_FORMAT',
      message: 'X-Relay-Signature must be a SHA-256 hex digest',
    };
  }

  const expectedSignature = signPayload(secret, timestampSec, rawBody);
  const expectedHex = expectedSignature.slice('sha256='.length);

  const providedBuf = Buffer.from(providedHex, 'hex');
  const expectedBuf = Buffer.from(expectedHex, 'hex');

  if (
    providedBuf.length !== expectedBuf.length ||
    !crypto.timingSafeEqual(providedBuf, expectedBuf)
  ) {
    return {
      ok: false,
      status: 401,
      code: 'SIGNATURE_MISMATCH',
      message: 'HMAC-SHA256 signature verification failed',
    };
  }

  return { ok: true, timestampSec };
}
