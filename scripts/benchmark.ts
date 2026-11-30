import crypto from 'node:crypto';
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import { createRelayApp } from '../server/src/app.js';
import { signPayload } from '../server/src/security/hmac.js';

const SECRET = 'benchmark-hmac-secret';

async function waitFor(
  predicate: () => Promise<boolean>,
  timeoutMs = 15000,
  intervalMs = 25,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(`Benchmark timed out after ${timeoutMs}ms`);
}

async function sendSignedBurst(
  ingestUrl: string,
  uniqueCount: number,
  duplicateCount: number,
  prefix: string,
): Promise<{
  accepted: number;
  deduplicated: number;
  failed: number;
  ingestDurationMs: number;
}> {
  const uniquePayloads = Array.from({ length: uniqueCount }, (_, i) => ({
    eventId: `evt_${prefix}_${i + 1}`,
    source: 'salesforce.platform_event',
    eventType: 'OpportunityClosedWon__e',
    idempotencyKey: `bench_${prefix}_${i + 1}`,
    occurredAt: new Date().toISOString(),
    payload: {
      accountId: `001xx00000Bench${i + 1}`,
      amount: 10000 + i * 100,
    },
  }));

  const requests = [...uniquePayloads];
  for (let i = 0; i < duplicateCount; i++) {
    requests.push({ ...uniquePayloads[i % uniquePayloads.length]! });
  }

  const startedMs = Date.now();
  let accepted = 0;
  let deduplicated = 0;
  let failed = 0;

  const concurrency = 25;
  for (let i = 0; i < requests.length; i += concurrency) {
    const chunk = requests.slice(i, i + concurrency);
    await Promise.all(
      chunk.map(async (item) => {
        const rawBody = JSON.stringify(item);
        const ts = Math.floor(Date.now() / 1000);
        const sig = signPayload(SECRET, ts, rawBody);
        const res = await fetch(ingestUrl, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            'X-Relay-Timestamp': String(ts),
            'X-Relay-Signature': sig,
            'Idempotency-Key': item.idempotencyKey,
          },
          body: rawBody,
        });
        if (res.status === 202) accepted += 1;
        else if (res.status === 200) deduplicated += 1;
        else failed += 1;
      }),
    );
  }

  return {
    accepted,
    deduplicated,
    failed,
    ingestDurationMs: Math.max(1, Date.now() - startedMs),
  };
}

async function main(): Promise<void> {
  const ctx = await createRelayApp({
    sqlitePath: ':memory:',
    webhookSecret: SECRET,
    workerConcurrency: 8,
    workerPollMs: 15,
    maxAttempts: 2,
    baseBackoffMs: 25,
    maxBackoffMs: 80,
    rateLimitCapacity: 500,
    rateLimitRefillPerSec: 500,
    cbFailureThreshold: 10,
    cbOpenDurationMs: 200,
    cbHalfOpenSuccessThreshold: 2,
    autoStartWorker: false,
  });

  const server = await new Promise<http.Server>((resolve) => {
    const s = ctx.app.listen(0, '127.0.0.1', () => resolve(s));
  });
  const port = (server.address() as AddressInfo).port;
  const baseUrl = `http://127.0.0.1:${port}`;
  (ctx.config as { targetUrl: string }).targetUrl =
    `${baseUrl}/mock-target/events`;
  ctx.dispatcher.start();

  try {
    const ingestUrl = `${baseUrl}/api/webhooks/ingest`;
    const runId = crypto.randomUUID().slice(0, 6);

    console.log('=== Resilient Webhook Relay Benchmark ===');
    console.log(`Target: ${baseUrl} (SQLite :memory:, workerConcurrency=8)`);

    // Phase 1: Healthy burst (200 unique + 50 duplicate)
    const phase1Unique = 200;
    const phase1Dups = 50;
    const deliveryStartMs = Date.now();
    const burst1 = await sendSignedBurst(
      ingestUrl,
      phase1Unique,
      phase1Dups,
      `p1_${runId}`,
    );

    await waitFor(async () => {
      const m = await ctx.store.getMetricsSnapshot();
      return m.deliveredCount >= phase1Unique;
    });
    const phase1TotalMs = Math.max(1, Date.now() - deliveryStartMs);
    const metrics1 = await ctx.store.getMetricsSnapshot();
    const target1 = ctx.mockTarget.getSnapshot();

    const ingestThroughput = (
      ((phase1Unique + phase1Dups) / burst1.ingestDurationMs) *
      1000
    ).toFixed(1);
    const deliveryThroughput = (
      (phase1Unique / phase1TotalMs) *
      1000
    ).toFixed(1);
    const dupSuppressionRate = (
      (burst1.deduplicated / phase1Dups) *
      100
    ).toFixed(1);

    console.log('\n[Phase 1: Healthy Burst + Duplicate Suppression]');
    console.log(`  Requests sent        : ${phase1Unique + phase1Dups} (${phase1Unique} unique, ${phase1Dups} duplicates)`);
    console.log(`  Accepted / Deduped   : ${burst1.accepted} accepted / ${burst1.deduplicated} deduplicated (${burst1.failed} failed)`);
    console.log(`  Ingest throughput    : ${ingestThroughput} req/sec (${burst1.ingestDurationMs}ms)`);
    console.log(`  Delivery throughput  : ${deliveryThroughput} events/sec (${phase1TotalMs}ms end-to-end)`);
    console.log(`  Latency p50 / p95    : ${metrics1.p50LatencyMs ?? 'n/a'}ms / ${metrics1.p95LatencyMs ?? 'n/a'}ms`);
    console.log(`  Duplicate suppression: ${dupSuppressionRate}% (downstream duplicate writes: ${target1.duplicateWritesDetected})`);

    // Phase 2: Simulated outage -> DLQ -> Heal -> Replay
    const phase2Count = 40;
    ctx.mockTarget.setMode('OUTAGE');

    await sendSignedBurst(ingestUrl, phase2Count, 0, `p2_${runId}`);
    await waitFor(async () => {
      const m = await ctx.store.getMetricsSnapshot();
      return m.deadLetterCount >= phase2Count;
    });

    ctx.mockTarget.setMode('HEALTHY');
    ctx.dispatcher.circuitBreaker.reset();

    const replayStartMs = Date.now();
    const replayRes = await fetch(`${baseUrl}/api/dlq/replay-batch`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ limit: 100 }),
    });
    const replayJson = (await replayRes.json()) as { replayed: number };

    await waitFor(async () => {
      const m = await ctx.store.getMetricsSnapshot();
      return (
        m.deadLetterCount === 0 &&
        m.deliveredCount >= phase1Unique + phase2Count
      );
    });
    const replayDurationMs = Math.max(1, Date.now() - replayStartMs);
    const finalMetrics = await ctx.store.getMetricsSnapshot();
    const finalTarget = ctx.mockTarget.getSnapshot();
    const dlqRecoveryRate = (
      ((finalMetrics.deliveredCount - phase1Unique) / phase2Count) *
      100
    ).toFixed(1);

    console.log('\n[Phase 2: Outage -> DLQ -> Replay Recovery]');
    console.log(`  Outage events to DLQ : ${phase2Count}`);
    console.log(`  Replayed from DLQ    : ${replayJson.replayed} in ${replayDurationMs}ms`);
    console.log(`  DLQ recovery rate    : ${dlqRecoveryRate}%`);
    console.log(`  Final delivered      : ${finalMetrics.deliveredCount} / ${phase1Unique + phase2Count}`);
    console.log(`  Downstream dup writes: ${finalTarget.duplicateWritesDetected}`);
    console.log('=========================================');
  } finally {
    await ctx.close();
    await new Promise<void>((resolve, reject) => {
      server.close((err) => (err ? reject(err) : resolve()));
    });
  }
}

main().catch((err) => {
  console.error('Benchmark failed:', err);
  process.exit(1);
});
