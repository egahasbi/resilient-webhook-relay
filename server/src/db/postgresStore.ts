import crypto from 'node:crypto';
import { Pool } from 'pg';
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

interface PgEventRow {
  id: string;
  event_id: string;
  source: string;
  event_type: string;
  idempotency_key: string;
  occurred_at: string;
  payload_json: Record<string, unknown>;
  headers_json: Record<string, string>;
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

interface PgAttemptRow {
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

function mapPgEventRow(row: PgEventRow): RelayEvent {
  return {
    id: row.id,
    eventId: row.event_id,
    source: row.source,
    eventType: row.event_type,
    idempotencyKey: row.idempotency_key,
    occurredAt: row.occurred_at,
    payload: row.payload_json,
    headers: row.headers_json,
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

function mapPgAttemptRow(row: PgAttemptRow): DeliveryAttempt {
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

export class PostgresRelayStore implements RelayStore {
  private readonly pool: Pool;

  constructor(connectionString: string) {
    this.pool = new Pool({ connectionString });

    // A dropped connection (database restart, network blip) must not end the process.
    // Idle clients report through the pool; checked-out clients report on themselves.
    const logDropped = (err: Error) =>
      console.error('[relay-server] database connection lost:', err.message);
    this.pool.on('error', logDropped);
    this.pool.on('connect', (client) => client.on('error', logDropped));
  }

  async init(): Promise<void> {
    await this.pool.query(`
      CREATE TABLE IF NOT EXISTS events (
        id TEXT PRIMARY KEY,
        event_id TEXT NOT NULL,
        source TEXT NOT NULL,
        event_type TEXT NOT NULL,
        idempotency_key TEXT NOT NULL UNIQUE,
        occurred_at TEXT NOT NULL,
        payload_json JSONB NOT NULL,
        headers_json JSONB NOT NULL,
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
        value BIGINT NOT NULL DEFAULT 0
      );

      INSERT INTO relay_stats (key, value)
      VALUES ('deduplicated_count', 0)
      ON CONFLICT (key) DO NOTHING;

      UPDATE events
      SET status = CASE WHEN attempt_count > 0 THEN 'RETRYING' ELSE 'PENDING' END,
          updated_at = NOW()::text
      WHERE status = 'PROCESSING';
    `);
  }

  async requeueStaleEvents(claimedBeforeIso: string): Promise<number> {
    const result = await this.pool.query(
      `UPDATE events
       SET status = CASE WHEN attempt_count > 0 THEN 'RETRYING' ELSE 'PENDING' END,
           updated_at = $2
       WHERE status = 'PROCESSING' AND updated_at < $1`,
      [claimedBeforeIso, new Date().toISOString()],
    );
    return result.rowCount ?? 0;
  }

  async close(): Promise<void> {
    await this.pool.end();
  }

  async ingestEvent(input: IngestEventInput): Promise<IngestEventResult> {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const nowIso = new Date().toISOString();
      const id = crypto.randomUUID();

      const inserted = await client.query<PgEventRow>(
        `INSERT INTO events (
          id, event_id, source, event_type, idempotency_key, occurred_at,
          payload_json, headers_json, status, attempt_count, max_attempts,
          next_attempt_at, created_at, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8::jsonb, 'PENDING', 0, $9, $10, $11, $12)
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING *`,
        [
          id,
          input.eventId,
          input.source,
          input.eventType,
          input.idempotencyKey,
          input.occurredAt,
          JSON.stringify(input.payload),
          JSON.stringify(input.headers),
          input.maxAttempts,
          nowIso,
          nowIso,
          nowIso,
        ],
      );

      if (inserted.rowCount === 0) {
        await client.query(
          `UPDATE relay_stats SET value = value + 1 WHERE key = 'deduplicated_count'`,
        );
        const existing = await client.query<{
          id: string;
          event_id: string;
          idempotency_key: string;
        }>(
          `SELECT id, event_id, idempotency_key FROM events WHERE idempotency_key = $1`,
          [input.idempotencyKey],
        );
        await client.query('COMMIT');
        const row = existing.rows[0]!;
        return {
          outcome: 'deduplicated',
          existingId: row.id,
          eventId: row.event_id,
          idempotencyKey: row.idempotency_key,
        };
      }

      await client.query('COMMIT');
      return {
        outcome: 'accepted',
        event: mapPgEventRow(inserted.rows[0]!),
      };
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }

  async claimDueEvents(limit: number, nowIso: string): Promise<RelayEvent[]> {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const claimed = await client.query<PgEventRow>(
        `WITH due AS (
          SELECT id FROM events
          WHERE status IN ('PENDING', 'RETRYING')
            AND next_attempt_at <= $1
          ORDER BY next_attempt_at ASC, created_at ASC
          LIMIT $2
          FOR UPDATE SKIP LOCKED
        )
        UPDATE events e
        SET status = 'PROCESSING', updated_at = $1
        FROM due
        WHERE e.id = due.id
        RETURNING e.*`,
        [nowIso, limit],
      );
      await client.query('COMMIT');
      return claimed.rows.map(mapPgEventRow);
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }

  async recordAttemptAndTransition(
    input: RecordAttemptInput,
  ): Promise<RelayEvent> {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const nowIso = new Date().toISOString();
      const attemptId = crypto.randomUUID();

      await client.query(
        `INSERT INTO delivery_attempts (
          id, event_row_id, attempt_number, target_url, status_code,
          duration_ms, outcome, error_message, response_body, created_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
        [
          attemptId,
          input.eventRowId,
          input.attemptNumber,
          input.targetUrl,
          input.statusCode,
          input.durationMs,
          input.outcome,
          input.errorMessage,
          input.responseBody,
          nowIso,
        ],
      );

      const updated = await client.query<PgEventRow>(
        `UPDATE events
         SET status = $1,
             attempt_count = $2,
             next_attempt_at = $3,
             last_error = $4,
             last_status_code = $5,
             delivery_latency_ms = COALESCE($6, delivery_latency_ms),
             delivered_at = COALESCE($7, delivered_at),
             updated_at = $8
         WHERE id = $9
         RETURNING *`,
        [
          input.nextStatus,
          input.attemptNumber,
          input.nextAttemptAt,
          input.errorMessage,
          input.statusCode,
          input.deliveryLatencyMs,
          input.deliveredAt,
          nowIso,
          input.eventRowId,
        ],
      );

      await client.query('COMMIT');
      return mapPgEventRow(updated.rows[0]!);
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }

  async releaseClaimedEvents(
    ids: string[],
    nextAttemptAtIso: string,
  ): Promise<void> {
    if (ids.length === 0) return;
    const nowIso = new Date().toISOString();
    await this.pool.query(
      `UPDATE events
       SET status = CASE WHEN attempt_count > 0 THEN 'RETRYING' ELSE 'PENDING' END,
           next_attempt_at = $1,
           updated_at = $2
       WHERE id = ANY($3::text[]) AND status = 'PROCESSING'`,
      [nextAttemptAtIso, nowIso, ids],
    );
  }

  async listEvents(
    query: ListEventsQuery,
  ): Promise<{ events: RelayEvent[]; total: number }> {
    const conditions: string[] = [];
    const params: unknown[] = [];

    if (query.status) {
      params.push(query.status);
      conditions.push(`status = $${params.length}`);
    }

    if (query.search && query.search.trim()) {
      params.push(`%${query.search.trim()}%`);
      const idx = params.length;
      conditions.push(
        `(event_id ILIKE $${idx} OR idempotency_key ILIKE $${idx} OR event_type ILIKE $${idx} OR source ILIKE $${idx})`,
      );
    }

    const whereClause =
      conditions.length > 0 ? `WHERE ${conditions.join(' AND ')}` : '';
    const limit = Math.min(200, Math.max(1, query.limit ?? 50));
    const offset = Math.max(0, query.offset ?? 0);

    const countRes = await this.pool.query<{ total: string }>(
      `SELECT COUNT(*)::text as total FROM events ${whereClause}`,
      params,
    );

    const listParams = [...params, limit, offset];
    const rowsRes = await this.pool.query<PgEventRow>(
      `SELECT * FROM events ${whereClause}
       ORDER BY created_at DESC
       LIMIT $${listParams.length - 1} OFFSET $${listParams.length}`,
      listParams,
    );

    return {
      events: rowsRes.rows.map(mapPgEventRow),
      total: Number(countRes.rows[0]?.total ?? 0),
    };
  }

  async getEventWithAttempts(id: string): Promise<EventWithAttempts | null> {
    const eventRes = await this.pool.query<PgEventRow>(
      `SELECT * FROM events WHERE id = $1`,
      [id],
    );
    const row = eventRes.rows[0];
    if (!row) return null;

    const attemptsRes = await this.pool.query<PgAttemptRow>(
      `SELECT * FROM delivery_attempts
       WHERE event_row_id = $1
       ORDER BY attempt_number ASC`,
      [id],
    );

    return {
      event: mapPgEventRow(row),
      attempts: attemptsRes.rows.map(mapPgAttemptRow),
    };
  }

  async replayEvent(
    id: string,
    additionalAttempts: number,
  ): Promise<RelayEvent | null> {
    const nowIso = new Date().toISOString();
    const res = await this.pool.query<PgEventRow>(
      `UPDATE events
       SET status = 'PENDING',
           max_attempts = attempt_count + $1,
           next_attempt_at = $2,
           last_error = NULL,
           updated_at = $2
       WHERE id = $3 AND status = 'DEAD_LETTER'
       RETURNING *`,
      [additionalAttempts, nowIso, id],
    );
    return res.rows[0] ? mapPgEventRow(res.rows[0]) : null;
  }

  async replayDeadLetterBatch(
    additionalAttempts: number,
    ids?: string[],
    limit = 100,
  ): Promise<string[]> {
    const nowIso = new Date().toISOString();
    if (ids && ids.length > 0) {
      const res = await this.pool.query<{ id: string }>(
        `UPDATE events
         SET status = 'PENDING',
             max_attempts = attempt_count + $1,
             next_attempt_at = $2,
             last_error = NULL,
             updated_at = $2
         WHERE id = ANY($3::text[]) AND status = 'DEAD_LETTER'
         RETURNING id`,
        [additionalAttempts, nowIso, ids],
      );
      return res.rows.map((r) => r.id);
    }

    const res = await this.pool.query<{ id: string }>(
      `WITH target AS (
        SELECT id FROM events
        WHERE status = 'DEAD_LETTER'
        ORDER BY created_at ASC
        LIMIT $1
      )
      UPDATE events e
      SET status = 'PENDING',
          max_attempts = attempt_count + $2,
          next_attempt_at = $3,
          last_error = NULL,
          updated_at = $3
      FROM target
      WHERE e.id = target.id AND e.status = 'DEAD_LETTER'
      RETURNING e.id`,
      [limit, additionalAttempts, nowIso],
    );
    return res.rows.map((r) => r.id);
  }

  async getMetricsSnapshot(): Promise<StoreMetricsSnapshot> {
    const countsRes = await this.pool.query<{
      total: string;
      delivered: string;
      pending: string;
      retrying: string;
      processing: string;
      dead_letter: string;
    }>(`
      SELECT
        COUNT(*)::text as total,
        COUNT(*) FILTER (WHERE status = 'DELIVERED')::text as delivered,
        COUNT(*) FILTER (WHERE status = 'PENDING')::text as pending,
        COUNT(*) FILTER (WHERE status = 'RETRYING')::text as retrying,
        COUNT(*) FILTER (WHERE status = 'PROCESSING')::text as processing,
        COUNT(*) FILTER (WHERE status = 'DEAD_LETTER')::text as dead_letter
      FROM events
    `);

    const dedupRes = await this.pool.query<{ value: string }>(
      `SELECT value::text FROM relay_stats WHERE key = 'deduplicated_count'`,
    );

    const latencyRes = await this.pool.query<{ delivery_latency_ms: number }>(
      `SELECT delivery_latency_ms FROM events
       WHERE status = 'DELIVERED' AND delivery_latency_ms IS NOT NULL
       ORDER BY delivery_latency_ms ASC`,
    );

    const c = countsRes.rows[0]!;
    const totalUnique = Number(c.total);
    const deduplicatedCount = Number(dedupRes.rows[0]?.value ?? 0);
    const latencies = latencyRes.rows.map((r) => r.delivery_latency_ms);

    return {
      totalIngested: totalUnique + deduplicatedCount,
      deduplicatedCount,
      deliveredCount: Number(c.delivered),
      pendingCount: Number(c.pending),
      retryingCount: Number(c.retrying),
      processingCount: Number(c.processing),
      deadLetterCount: Number(c.dead_letter),
      p50LatencyMs: computePercentile(latencies, 0.5),
      p95LatencyMs: computePercentile(latencies, 0.95),
    };
  }

  async resetAll(): Promise<void> {
    await this.pool.query(`
      TRUNCATE TABLE delivery_attempts, events;
      UPDATE relay_stats SET value = 0 WHERE key = 'deduplicated_count';
    `);
  }
}
