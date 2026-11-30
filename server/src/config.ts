export interface RelayConfig {
  port: number;
  webhookSecret: string;
  replayWindowSeconds: number;
  sqlitePath: string;
  databaseUrl?: string;
  targetUrl: string;
  workerConcurrency: number;
  workerPollMs: number;
  maxAttempts: number;
  baseBackoffMs: number;
  maxBackoffMs: number;
  deliveryTimeoutMs: number;
  rateLimitCapacity: number;
  rateLimitRefillPerSec: number;
  cbFailureThreshold: number;
  cbOpenDurationMs: number;
  cbHalfOpenSuccessThreshold: number;
  autoStartWorker: boolean;
}

function numEnv(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  const parsed = Number(raw);
  return Number.isFinite(parsed) ? parsed : fallback;
}

export function loadConfig(overrides: Partial<RelayConfig> = {}): RelayConfig {
  const port = overrides.port ?? numEnv('PORT', 4000);
  return {
    port,
    webhookSecret:
      overrides.webhookSecret ??
      process.env.WEBHOOK_SECRET ??
      'dev-relay-hmac-secret-change-me',
    replayWindowSeconds:
      overrides.replayWindowSeconds ?? numEnv('REPLAY_WINDOW_SECONDS', 300),
    sqlitePath: overrides.sqlitePath ?? process.env.SQLITE_PATH ?? './relay.db',
    databaseUrl: overrides.databaseUrl ?? process.env.DATABASE_URL,
    targetUrl:
      overrides.targetUrl ??
      process.env.TARGET_URL ??
      `http://localhost:${port}/mock-target/events`,
    workerConcurrency:
      overrides.workerConcurrency ?? numEnv('WORKER_CONCURRENCY', 4),
    workerPollMs: overrides.workerPollMs ?? numEnv('WORKER_POLL_MS', 200),
    maxAttempts: overrides.maxAttempts ?? numEnv('MAX_ATTEMPTS', 5),
    baseBackoffMs: overrides.baseBackoffMs ?? numEnv('BASE_BACKOFF_MS', 250),
    maxBackoffMs: overrides.maxBackoffMs ?? numEnv('MAX_BACKOFF_MS', 8000),
    deliveryTimeoutMs:
      overrides.deliveryTimeoutMs ?? numEnv('DELIVERY_TIMEOUT_MS', 3000),
    rateLimitCapacity:
      overrides.rateLimitCapacity ?? numEnv('RATE_LIMIT_CAPACITY', 30),
    rateLimitRefillPerSec:
      overrides.rateLimitRefillPerSec ?? numEnv('RATE_LIMIT_REFILL_PER_SEC', 20),
    cbFailureThreshold:
      overrides.cbFailureThreshold ?? numEnv('CB_FAILURE_THRESHOLD', 5),
    cbOpenDurationMs:
      overrides.cbOpenDurationMs ?? numEnv('CB_OPEN_DURATION_MS', 10000),
    cbHalfOpenSuccessThreshold:
      overrides.cbHalfOpenSuccessThreshold ??
      numEnv('CB_HALF_OPEN_SUCCESS_THRESHOLD', 2),
    autoStartWorker: overrides.autoStartWorker ?? true,
  };
}
