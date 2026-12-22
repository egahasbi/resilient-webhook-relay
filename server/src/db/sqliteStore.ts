import crypto from 'node:crypto';
import Database from 'better-sqlite3';
import type {
  DeliveryAttempt,
  EventStatus,
  EventWithAttempts,
  RelayEvent,
} from '@relay/shared';
import {
  computePercentile,
  type IngestEventInput,
  type IngestEventResult,
  type ListEventsQuery,
  type RecordAttemptInput,
  type RelayStore,
  type StoreMetricsSnapshot,
} from './types.js';

interface EventRow {
  id: string;
  event_id: string;
  source: string;
  event_type: string;
  idempotency_key: string;
  occurred_at: string;
  payload_json: string;
  headers_json: string;
  status: EventStatus;
  attempt_count: number;
  max_attempts: number;
  next_attempt_at: string;
  last_error: string | null;
  last_status_code: number | null;
  delivery_latency_ms: number | null;
  created_at: string;
  updated_at: string;
  delivered_at: string | null;
}

interface AttemptRow {
  id: string;
  event_row_id: string;
  attempt_number: number;
  target_url: string;
  status_code: number | null;
  duration_ms: number;
  outcome: DeliveryAttempt['outcome'];
  error_message: string | null;
  response_body: string | null;
  created_at: string;
}

function mapEventRow(row: EventRow): RelayEvent {
  return {
    id: row.id,
    eventId: row.event_id,
    source: row.source,
    eventType: row.event_type,
    idempotencyKey: row.idempotency_key,
    occurredAt: row.occurred_at,
    payload: JSON.parse(row.payload_json) as Record<string, unknown>,
    headers: JSON.parse(row.headers_json) as Record<string, string>,
    status: row.status,
    attemptCount: row.attempt_count,
    maxAttempts: row.max_attempts,
    nextAttemptAt: row.next_attempt_at,
    lastError: row.last_error,
    lastStatusCode: row.last_status_code,
    deliveryLatencyMs: row.delivery_latency_ms,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
    deliveredAt: row.delivered_at,
  };
}

function mapAttemptRow(row: AttemptRow): DeliveryAttempt {
  return {
    id: row.id,
    eventRowId: row.event_row_id,
    attemptNumber: row.attempt_number,
    targetUrl: row.target_url,
    statusCode: row.status_code,
    durationMs: row.duration_ms,
    outcome: row.outcome,
    errorMessage: row.error_message,
    responseBody: row.response_body,
    createdAt: row.created_at,
  };
}

export class SqliteRelayStore implements RelayStore {
  private readonly db: Database.Database;

  constructor(dbPath: string) {
    this.db = new Database(dbPath);
    this.db.pragma('journal_mode = WAL');
    this.db.pragma('busy_timeout = 5000');
    this.db.pragma('foreign_keys = ON');
  }

  async init(): Promise<void> {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS events (
        id TEXT PRIMARY KEY,
        event_id TEXT NOT NULL,
        source TEXT NOT NULL,
        event_type TEXT NOT NULL,
        idempotency_key TEXT NOT NULL UNIQUE,
        occurred_at TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        headers_json TEXT NOT NULL,
        status TEXT NOT NULL,
        attempt_count INTEGER NOT NULL DEFAULT 0,
        max_attempts INTEGER NOT NULL DEFAULT 5,
        next_attempt_at TEXT NOT NULL,
        last_error TEXT,
        last_status_code INTEGER,
        delivery_latency_ms INTEGER,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        delivered_at TEXT
      );

      CREATE INDEX IF NOT EXISTS idx_events_status_next_attempt
        ON events(status, next_attempt_at);

      CREATE INDEX IF NOT EXISTS idx_events_created_at
        ON events(created_at DESC);

      CREATE TABLE IF NOT EXISTS delivery_attempts (
        id TEXT PRIMARY KEY,
        event_row_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
        attempt_number INTEGER NOT NULL,
        target_url TEXT NOT NULL,
        status_code INTEGER,
        duration_ms INTEGER NOT NULL,
        outcome TEXT NOT NULL,
        error_message TEXT,
        response_body TEXT,
        created_at TEXT NOT NULL
      );

      CREATE INDEX IF NOT EXISTS idx_attempts_event_row
        ON delivery_attempts(event_row_id, attempt_number);

      CREATE TABLE IF NOT EXISTS relay_stats (
        key TEXT PRIMARY KEY,
        value INTEGER NOT NULL DEFAULT 0
      );

      INSERT OR IGNORE INTO relay_stats (key, value) VALUES ('deduplicated_count', 0);

      -- Recover any events left in PROCESSING if server restarted mid-flight
      UPDATE events
      SET status = CASE WHEN attempt_count > 0 THEN 'RETRYING' ELSE 'PENDING' END,
          updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
      WHERE status = 'PROCESSING';
    `);
  }

  async requeueStaleEvents(claimedBeforeIso: string): Promise<number> {
    return this.db
      .prepare(
        `UPDATE events
         SET status = CASE WHEN attempt_count > 0 THEN 'RETRYING' ELSE 'PENDING' END,
             updated_at = ?
         WHERE status = 'PROCESSING' AND updated_at < ?`,
      )
      .run(new Date().toISOString(), claimedBeforeIso).changes;
  }

  async close(): Promise<void> {
    this.db.close();
  }

  async ingestEvent(input: IngestEventInput): Promise<IngestEventResult> {
    const tx = this.db.transaction((data: IngestEventInput): IngestEventResult => {
      const nowIso = new Date().toISOString();
      const id = crypto.randomUUID();

      const info = this.db
        .prepare(
          `INSERT OR IGNORE INTO events (
            id, event_id, source, event_type, idempotency_key, occurred_at,
            payload_json, headers_json, status, attempt_count, max_attempts,
            next_attempt_at, created_at, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', 0, ?, ?, ?, ?)`,
        )
        .run(
          id,
          data.eventId,
          data.source,
          data.eventType,
          data.idempotencyKey,
          data.occurredAt,
          JSON.stringify(data.payload),
          JSON.stringify(data.headers),
          data.maxAttempts,
          nowIso,
          nowIso,
          nowIso,
        );

      if (info.changes === 0) {
        this.db
          .prepare(
            `UPDATE relay_stats SET value = value + 1 WHERE key = 'deduplicated_count'`,
          )
          .run();

        const existing = this.db
          .prepare(
            `SELECT id, event_id, idempotency_key FROM events WHERE idempotency_key = ?`,
          )
          .get(data.idempotencyKey) as {
          id: string;
          event_id: string;
          idempotency_key: string;
        };

        return {
          outcome: 'deduplicated',
          existingId: existing.id,
          eventId: existing.event_id,
          idempotencyKey: existing.idempotency_key,
        };
      }

      const row = this.db
        .prepare(`SELECT * FROM events WHERE id = ?`)
        .get(id) as EventRow;

      return {
        outcome: 'accepted',
        event: mapEventRow(row),
      };
    });

    return tx(input);
  }

  async claimDueEvents(limit: number, nowIso: string): Promise<RelayEvent[]> {
    const tx = this.db.transaction((): RelayEvent[] => {
      const candidates = this.db
        .prepare(
          `SELECT id FROM events
           WHERE status IN ('PENDING', 'RETRYING')
             AND next_attempt_at <= ?
           ORDER BY next_attempt_at ASC, created_at ASC
           LIMIT ?`,
        )
        .all(nowIso, limit) as Array<{ id: string }>;

      if (candidates.length === 0) return [];

      const ids = candidates.map((c) => c.id);
      const placeholders = ids.map(() => '?').join(',');

      this.db
        .prepare(
          `UPDATE events
           SET status = 'PROCESSING', updated_at = ?
           WHERE id IN (${placeholders}) AND status IN ('PENDING', 'RETRYING')`,
        )
        .run(nowIso, ...ids);

      const claimed = this.db
        .prepare(
          `SELECT * FROM events WHERE id IN (${placeholders}) AND status = 'PROCESSING'
           ORDER BY next_attempt_at ASC, created_at ASC`,
        )
        .all(...ids) as EventRow[];

      return claimed.map(mapEventRow);
    });

    return tx();
  }

  async recordAttemptAndTransition(
    input: RecordAttemptInput,
  ): Promise<RelayEvent> {
    const tx = this.db.transaction((data: RecordAttemptInput): RelayEvent => {
      const nowIso = new Date().toISOString();
      const attemptId = crypto.randomUUID();

      this.db
        .prepare(
          `INSERT INTO delivery_attempts (
            id, event_row_id, attempt_number, target_url, status_code,
            duration_ms, outcome, error_message, response_body, created_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          attemptId,
          data.eventRowId,
          data.attemptNumber,
          data.targetUrl,
          data.statusCode,
          data.durationMs,
          data.outcome,
          data.errorMessage,
          data.responseBody,
          nowIso,
        );

      this.db
        .prepare(
          `UPDATE events
           SET status = ?,
               attempt_count = ?,
               next_attempt_at = ?,
               last_error = ?,
               last_status_code = ?,
               delivery_latency_ms = COALESCE(?, delivery_latency_ms),
               delivered_at = COALESCE(?, delivered_at),
               updated_at = ?
           WHERE id = ?`,
        )
        .run(
          data.nextStatus,
          data.attemptNumber,
          data.nextAttemptAt,
          data.errorMessage,
          data.statusCode,
          data.deliveryLatencyMs,
          data.deliveredAt,
          nowIso,
          data.eventRowId,
        );

      const updated = this.db
        .prepare(`SELECT * FROM events WHERE id = ?`)
        .get(data.eventRowId) as EventRow;

      return mapEventRow(updated);
    });

    return tx(input);
  }

  async releaseClaimedEvents(
    ids: string[],
    nextAttemptAtIso: string,
  ): Promise<void> {
    if (ids.length === 0) return;
    const nowIso = new Date().toISOString();
    const placeholders = ids.map(() => '?').join(',');
    this.db
      .prepare(
        `UPDATE events
         SET status = CASE WHEN attempt_count > 0 THEN 'RETRYING' ELSE 'PENDING' END,
             next_attempt_at = ?,
             updated_at = ?
         WHERE id IN (${placeholders}) AND status = 'PROCESSING'`,
      )
      .run(nextAttemptAtIso, nowIso, ...ids);
  }

  async listEvents(
    query: ListEventsQuery,
  ): Promise<{ events: RelayEvent[]; total: number }> {
    const conditions: string[] = [];
    const params: unknown[] = [];

    if (query.status) {
      conditions.push('status = ?');
      params.push(query.status);
    }

    if (query.search && query.search.trim()) {
      const term = `%${query.search.trim()}%`;
      conditions.push(
        '(event_id LIKE ? OR idempotency_key LIKE ? OR event_type LIKE ? OR source LIKE ?)',
      );
      params.push(term, term, term, term);
    }

    const whereClause =
      conditions.length > 0 ? `WHERE ${conditions.join(' AND ')}` : '';
    const limit = Math.min(200, Math.max(1, query.limit ?? 50));
    const offset = Math.max(0, query.offset ?? 0);

    const totalRow = this.db
      .prepare(`SELECT COUNT(*) as total FROM events ${whereClause}`)
      .get(...params) as { total: number };

    const rows = this.db
      .prepare(
        `SELECT * FROM events ${whereClause}
         ORDER BY created_at DESC
         LIMIT ? OFFSET ?`,
      )
      .all(...params, limit, offset) as EventRow[];

    return {
      events: rows.map(mapEventRow),
      total: totalRow.total,
    };
  }

  async getEventWithAttempts(id: string): Promise<EventWithAttempts | null> {
    const row = this.db
      .prepare(`SELECT * FROM events WHERE id = ?`)
      .get(id) as EventRow | undefined;
    if (!row) return null;

    const attempts = this.db
      .prepare(
        `SELECT * FROM delivery_attempts
         WHERE event_row_id = ?
         ORDER BY attempt_number ASC`,
      )
      .all(id) as AttemptRow[];

    return {
      event: mapEventRow(row),
      attempts: attempts.map(mapAttemptRow),
    };
  }

  async replayEvent(
    id: string,
    additionalAttempts: number,
  ): Promise<RelayEvent | null> {
    const nowIso = new Date().toISOString();
    const info = this.db
      .prepare(
        `UPDATE events
         SET status = 'PENDING',
             max_attempts = attempt_count + ?,
             next_attempt_at = ?,
             last_error = NULL,
             updated_at = ?
         WHERE id = ? AND status = 'DEAD_LETTER'`,
      )
      .run(additionalAttempts, nowIso, nowIso, id);

    if (info.changes === 0) return null;

    const updated = this.db
      .prepare(`SELECT * FROM events WHERE id = ?`)
      .get(id) as EventRow;
    return mapEventRow(updated);
  }

  async replayDeadLetterBatch(
    additionalAttempts: number,
    ids?: string[],
    limit = 100,
  ): Promise<string[]> {
    const tx = this.db.transaction((): string[] => {
      const nowIso = new Date().toISOString();
      let targetIds: string[];

      if (ids && ids.length > 0) {
        const placeholders = ids.map(() => '?').join(',');
        const rows = this.db
          .prepare(
            `SELECT id FROM events WHERE id IN (${placeholders}) AND status = 'DEAD_LETTER'`,
          )
          .all(...ids) as Array<{ id: string }>;
        targetIds = rows.map((r) => r.id);
      } else {
        const rows = this.db
          .prepare(
            `SELECT id FROM events WHERE status = 'DEAD_LETTER' ORDER BY created_at ASC LIMIT ?`,
          )
          .all(limit) as Array<{ id: string }>;
        targetIds = rows.map((r) => r.id);
      }

      if (targetIds.length === 0) return [];

      const placeholders = targetIds.map(() => '?').join(',');
      this.db
        .prepare(
          `UPDATE events
           SET status = 'PENDING',
               max_attempts = attempt_count + ?,
               next_attempt_at = ?,
               last_error = NULL,
               updated_at = ?
           WHERE id IN (${placeholders}) AND status = 'DEAD_LETTER'`,
        )
        .run(additionalAttempts, nowIso, nowIso, ...targetIds);

      return targetIds;
    });

    return tx();
  }

  async getMetricsSnapshot(): Promise<StoreMetricsSnapshot> {
    const counts = this.db
      .prepare(
        `SELECT
           COUNT(*) as total,
           SUM(CASE WHEN status = 'DELIVERED' THEN 1 ELSE 0 END) as delivered,
           SUM(CASE WHEN status = 'PENDING' THEN 1 ELSE 0 END) as pending,
           SUM(CASE WHEN status = 'RETRYING' THEN 1 ELSE 0 END) as retrying,
           SUM(CASE WHEN status = 'PROCESSING' THEN 1 ELSE 0 END) as processing,
           SUM(CASE WHEN status = 'DEAD_LETTER' THEN 1 ELSE 0 END) as dead_letter
         FROM events`,
      )
      .get() as {
      total: number;
      delivered: number | null;
      pending: number | null;
      retrying: number | null;
      processing: number | null;
      dead_letter: number | null;
    };

    const dedupRow = this.db
      .prepare(`SELECT value FROM relay_stats WHERE key = 'deduplicated_count'`)
      .get() as { value: number } | undefined;

    const latencyRows = this.db
      .prepare(
        `SELECT delivery_latency_ms FROM events
         WHERE status = 'DELIVERED' AND delivery_latency_ms IS NOT NULL
         ORDER BY delivery_latency_ms ASC`,
      )
      .all() as Array<{ delivery_latency_ms: number }>;

    const latencies = latencyRows.map((r) => r.delivery_latency_ms);
    const totalUnique = counts.total ?? 0;
    const deduplicatedCount = dedupRow?.value ?? 0;

    return {
      totalIngested: totalUnique + deduplicatedCount,
      deduplicatedCount,
      deliveredCount: counts.delivered ?? 0,
      pendingCount: counts.pending ?? 0,
      retryingCount: counts.retrying ?? 0,
      processingCount: counts.processing ?? 0,
      deadLetterCount: counts.dead_letter ?? 0,
      p50LatencyMs: computePercentile(latencies, 0.5),
      p95LatencyMs: computePercentile(latencies, 0.95),
    };
  }

  async resetAll(): Promise<void> {
    this.db.exec(`
      DELETE FROM delivery_attempts;
      DELETE FROM events;
      UPDATE relay_stats SET value = 0 WHERE key = 'deduplicated_count';
    `);
  }
}
