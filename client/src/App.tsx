import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  Activity,
  AlertOctagon,
  CheckCircle2,
  Clock,
  CopyCheck,
  Database,
  Eye,
  Flame,
  Gauge,
  RefreshCw,
  RotateCcw,
  Search,
  Send,
  ServerCrash,
  ShieldCheck,
  Trash2,
  Zap,
} from 'lucide-react';
import type {
  BurstSimulationResponse,
  CircuitBreakerState,
  EventStatus,
  EventWithAttempts,
  MockTargetMode,
  RelayEvent,
  RelayMetrics,
} from '@relay/shared';
import {
  fetchEventDetail,
  fetchEvents,
  fetchMetrics,
  replayDlqBatch,
  replaySingleEvent,
  resetCircuitBreaker,
  resetSimulator,
  setMockTargetMode,
  triggerBurstSimulation,
} from './api';
import { EventInspectorModal } from './components/EventInspectorModal';

const STATUS_TABS: Array<{ label: string; value: EventStatus | 'ALL' }> = [
  { label: 'All Events', value: 'ALL' },
  { label: 'Dead Letter (DLQ)', value: 'DEAD_LETTER' },
  { label: 'Delivered', value: 'DELIVERED' },
  { label: 'Retrying', value: 'RETRYING' },
  { label: 'Pending', value: 'PENDING' },
  { label: 'Processing', value: 'PROCESSING' },
];

const MOCK_MODES: Array<{
  mode: MockTargetMode;
  label: string;
  desc: string;
  accent: string;
}> = [
  {
    mode: 'HEALTHY',
    label: 'HEALTHY',
    desc: '200 OK (~10ms)',
    accent: 'border-emerald-500/40 bg-emerald-500/15 text-emerald-300',
  },
  {
    mode: 'SLOW',
    label: 'SLOW (800ms)',
    desc: '200 OK + 800ms',
    accent: 'border-sky-500/40 bg-sky-500/15 text-sky-300',
  },
  {
    mode: 'RATE_LIMITED',
    label: 'RATE_LIMITED',
    desc: '429 Retry-After',
    accent: 'border-amber-500/40 bg-amber-500/15 text-amber-300',
  },
  {
    mode: 'FLAKY',
    label: 'FLAKY (50%)',
    desc: '50% 503 / 50% 200',
    accent: 'border-orange-500/40 bg-orange-500/15 text-orange-300',
  },
  {
    mode: 'OUTAGE',
    label: 'OUTAGE (100%)',
    desc: '100% 503 Error',
    accent: 'border-rose-500/40 bg-rose-500/15 text-rose-300',
  },
];

function statusBadgeClass(status: EventStatus): string {
  switch (status) {
    case 'DELIVERED':
      return 'bg-emerald-500/15 text-emerald-300 border-emerald-500/30';
    case 'DEAD_LETTER':
      return 'bg-rose-500/15 text-rose-300 border-rose-500/30';
    case 'RETRYING':
      return 'bg-amber-500/15 text-amber-300 border-amber-500/30';
    case 'PROCESSING':
      return 'bg-indigo-500/15 text-indigo-300 border-indigo-500/30';
    case 'PENDING':
    default:
      return 'bg-slate-700/40 text-slate-300 border-slate-600/40';
  }
}

function breakerBadgeClass(state: CircuitBreakerState): string {
  switch (state) {
    case 'CLOSED':
      return 'border-emerald-500/40 bg-emerald-500/10 text-emerald-300';
    case 'HALF_OPEN':
      return 'border-amber-500/40 bg-amber-500/10 text-amber-300';
    case 'OPEN':
      return 'border-rose-500/40 bg-rose-500/15 text-rose-300';
  }
}

export function App() {
  const [metrics, setMetrics] = useState<RelayMetrics | null>(null);
  const [events, setEvents] = useState<RelayEvent[]>([]);
  const [totalEvents, setTotalEvents] = useState(0);
  const [statusFilter, setStatusFilter] = useState<EventStatus | 'ALL'>('ALL');
  const [searchTerm, setSearchTerm] = useState('');
  const [sseConnected, setSseConnected] = useState(false);

  // Simulator controls
  const [burstCount, setBurstCount] = useState(50);
  const [duplicatePct, setDuplicatePct] = useState(20);
  const [eventType, setEventType] = useState('OpportunityClosedWon__e');
  const [burstRunning, setBurstRunning] = useState(false);
  const [lastBurst, setLastBurst] = useState<BurstSimulationResponse | null>(
    null,
  );
  const [modeUpdating, setModeUpdating] = useState(false);
  const [replayingAll, setReplayingAll] = useState(false);
  const [replayingId, setReplayingId] = useState<string | null>(null);
  const [bannerError, setBannerError] = useState<string | null>(null);

  // Inspector modal
  const [inspectedId, setInspectedId] = useState<string | null>(null);
  const [inspectedDetail, setInspectedDetail] =
    useState<EventWithAttempts | null>(null);
  const [inspectorLoading, setInspectorLoading] = useState(false);

  const filterRef = useRef({ statusFilter, searchTerm });
  filterRef.current = { statusFilter, searchTerm };

  const loadEvents = useCallback(async () => {
    try {
      const { statusFilter: st, searchTerm: q } = filterRef.current;
      const res = await fetchEvents({ status: st, search: q, limit: 100 });
      setEvents(res.events);
      setTotalEvents(res.total);
    } catch (err) {
      setBannerError(err instanceof Error ? err.message : 'Failed to load events');
    }
  }, []);

  const refreshInspectorIfOpen = useCallback(async (id: string | null) => {
    if (!id) return;
    try {
      const detail = await fetchEventDetail(id);
      setInspectedDetail(detail);
    } catch {
      // Ignore refresh failure if event was cleared
    }
  }, []);

  useEffect(() => {
    void fetchMetrics().then(setMetrics).catch(() => {});
    void loadEvents();
  }, [loadEvents]);

  useEffect(() => {
    void loadEvents();
  }, [statusFilter, searchTerm, loadEvents]);

  useEffect(() => {
    const source = new EventSource('/api/stream');
    let refreshTimeout: ReturnType<typeof setTimeout> | null = null;

    source.onopen = () => {
      setSseConnected(true);
    };

    source.addEventListener('metrics', (evt) => {
      try {
        const parsed = JSON.parse((evt as MessageEvent).data) as RelayMetrics;
        setMetrics(parsed);
        if (refreshTimeout) clearTimeout(refreshTimeout);
        refreshTimeout = setTimeout(() => {
          void loadEvents();
          void refreshInspectorIfOpen(inspectedId);
        }, 120);
      } catch {
        // Ignore malformed SSE payload
      }
    });

    source.onerror = () => {
      setSseConnected(false);
    };

    return () => {
      if (refreshTimeout) clearTimeout(refreshTimeout);
      source.close();
    };
  }, [loadEvents, refreshInspectorIfOpen, inspectedId]);

  const handleOpenInspector = async (id: string) => {
    setInspectedId(id);
    setInspectorLoading(true);
    try {
      const detail = await fetchEventDetail(id);
      setInspectedDetail(detail);
    } catch (err) {
      setBannerError(err instanceof Error ? err.message : 'Failed to load event');
    } finally {
      setInspectorLoading(false);
    }
  };

  const handleCloseInspector = () => {
    setInspectedId(null);
    setInspectedDetail(null);
  };

  const handleModeChange = async (mode: MockTargetMode) => {
    setModeUpdating(true);
    setBannerError(null);
    try {
      await setMockTargetMode(mode);
      const m = await fetchMetrics();
      setMetrics(m);
    } catch (err) {
      setBannerError(err instanceof Error ? err.message : 'Mode update failed');
    } finally {
      setModeUpdating(false);
    }
  };

  const handleBurst = async (countOverride?: number, dupOverride?: number) => {
    setBurstRunning(true);
    setBannerError(null);
    try {
      const res = await triggerBurstSimulation({
        count: countOverride ?? burstCount,
        duplicateRatio: (dupOverride ?? duplicatePct) / 100,
        source: 'salesforce.platform_event',
        eventType,
      });
      setLastBurst(res);
      await loadEvents();
      const m = await fetchMetrics();
      setMetrics(m);
    } catch (err) {
      setBannerError(err instanceof Error ? err.message : 'Burst failed');
    } finally {
      setBurstRunning(false);
    }
  };

  const handleReplaySingle = async (id: string) => {
    setReplayingId(id);
    setBannerError(null);
    try {
      await replaySingleEvent(id);
      await loadEvents();
      await refreshInspectorIfOpen(id);
    } catch (err) {
      setBannerError(err instanceof Error ? err.message : 'Replay failed');
    } finally {
      setReplayingId(null);
    }
  };

  const handleReplayAllDlq = async () => {
    setReplayingAll(true);
    setBannerError(null);
    try {
      await replayDlqBatch();
      await loadEvents();
    } catch (err) {
      setBannerError(err instanceof Error ? err.message : 'Batch replay failed');
    } finally {
      setReplayingAll(false);
    }
  };

  const handleResetDemo = async () => {
    setBannerError(null);
    try {
      await resetSimulator();
      setLastBurst(null);
      handleCloseInspector();
      await loadEvents();
      const m = await fetchMetrics();
      setMetrics(m);
    } catch (err) {
      setBannerError(err instanceof Error ? err.message : 'Reset failed');
    }
  };

  const activeQueueCount = useMemo(() => {
    if (!metrics) return 0;
    return (
      metrics.pendingCount + metrics.retryingCount + metrics.processingCount
    );
  }, [metrics]);

  const dedupPct = useMemo(() => {
    if (!metrics || metrics.totalIngested === 0) return '0.0';
    return ((metrics.deduplicatedCount / metrics.totalIngested) * 100).toFixed(
      1,
    );
  }, [metrics]);

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100">
      {/* Top Header */}
      <header className="sticky top-0 z-30 border-b border-slate-800/80 bg-slate-950/90 backdrop-blur-md">
        <div className="mx-auto flex max-w-7xl flex-wrap items-center justify-between gap-4 px-4 py-3.5 sm:px-6">
          <div className="flex items-center gap-3">
            <div className="flex h-10 w-10 items-center justify-center rounded-xl bg-indigo-600/20 text-indigo-400 ring-1 ring-indigo-500/30">
              <Zap className="h-5 w-5" />
            </div>
            <div>
              <h1 className="text-base font-bold tracking-tight text-white sm:text-lg">
                Resilient Webhook &amp; Event Sync Relay
              </h1>
              <p className="text-xs text-slate-400">
                HMAC-Verified Outbox · Idempotency · Circuit Breaker · DLQ Replay
              </p>
            </div>
          </div>

          <div className="flex flex-wrap items-center gap-2.5 text-xs">
            {/* SSE live badge */}
            <span
              className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-1 font-medium ${
                sseConnected
                  ? 'border-emerald-500/30 bg-emerald-500/10 text-emerald-300'
                  : 'border-amber-500/30 bg-amber-500/10 text-amber-300'
              }`}
            >
              <span
                className={`h-2 w-2 rounded-full ${
                  sseConnected ? 'animate-pulse bg-emerald-400' : 'bg-amber-400'
                }`}
              />
              {sseConnected ? 'SSE LIVE' : 'RECONNECTING'}
            </span>

            {/* Circuit breaker badge */}
            {metrics && (
              <div className="flex items-center gap-1.5">
                <span
                  className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-1 font-mono font-semibold ${breakerBadgeClass(
                    metrics.circuitBreaker.state,
                  )}`}
                >
                  <Activity className="h-3.5 w-3.5" />
                  CB: {metrics.circuitBreaker.state}
                </span>
                {metrics.circuitBreaker.state !== 'CLOSED' && (
                  <button
                    type="button"
                    onClick={() => void resetCircuitBreaker()}
                    className="rounded-lg border border-slate-700 bg-slate-800 px-2 py-1 text-[11px] font-medium text-slate-200 hover:bg-slate-700"
                  >
                    Reset CB
                  </button>
                )}
              </div>
            )}

            {/* Token bucket gauge */}
            {metrics && (
              <span className="inline-flex items-center gap-1.5 rounded-full border border-slate-800 bg-slate-900 px-2.5 py-1 font-mono text-slate-300">
                <Gauge className="h-3.5 w-3.5 text-sky-400" />
                Tokens: {metrics.rateLimiter.tokens}/
                {metrics.rateLimiter.capacity}
              </span>
            )}

            <button
              type="button"
              onClick={() => void handleResetDemo()}
              className="inline-flex items-center gap-1.5 rounded-lg border border-slate-800 bg-slate-900 px-3 py-1.5 font-medium text-slate-300 transition hover:border-slate-700 hover:bg-slate-800 hover:text-white"
            >
              <Trash2 className="h-3.5 w-3.5" />
              Reset Demo
            </button>
          </div>
        </div>
      </header>

      <main className="mx-auto max-w-7xl space-y-6 px-4 py-6 sm:px-6">
        {bannerError && (
          <div className="flex items-center justify-between rounded-xl border border-rose-500/40 bg-rose-950/40 px-4 py-3 text-sm text-rose-200">
            <span>{bannerError}</span>
            <button
              type="button"
              onClick={() => setBannerError(null)}
              className="text-xs underline"
            >
              Dismiss
            </button>
          </div>
        )}

        {/* KPI Metrics Strip */}
        <section className="grid grid-cols-2 gap-3 sm:grid-cols-3 lg:grid-cols-6">
          <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4">
            <div className="flex items-center justify-between text-xs text-slate-400">
              <span>Total Ingested</span>
              <Database className="h-4 w-4 text-indigo-400" />
            </div>
            <div className="mt-2 font-mono text-2xl font-bold text-white">
              {metrics?.totalIngested ?? 0}
            </div>
            <div className="mt-1 text-[11px] text-slate-400">
              HMAC + Zod verified
            </div>
          </div>

          <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4">
            <div className="flex items-center justify-between text-xs text-slate-400">
              <span>Deduplicated</span>
              <CopyCheck className="h-4 w-4 text-sky-400" />
            </div>
            <div className="mt-2 font-mono text-2xl font-bold text-sky-300">
              {metrics?.deduplicatedCount ?? 0}
            </div>
            <div className="mt-1 text-[11px] text-slate-400">
              {dedupPct}% suppressed at ingest
            </div>
          </div>

          <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4">
            <div className="flex items-center justify-between text-xs text-slate-400">
              <span>Delivered</span>
              <CheckCircle2 className="h-4 w-4 text-emerald-400" />
            </div>
            <div className="mt-2 font-mono text-2xl font-bold text-emerald-400">
              {metrics?.deliveredCount ?? 0}
            </div>
            <div className="mt-1 text-[11px] text-slate-400">
              Downstream dup writes:{' '}
              <span className="font-semibold text-emerald-300">
                {metrics?.mockTarget.duplicateWritesDetected ?? 0}
              </span>
            </div>
          </div>

          <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4">
            <div className="flex items-center justify-between text-xs text-slate-400">
              <span>In-Flight / Retry</span>
              <RefreshCw className="h-4 w-4 text-amber-400" />
            </div>
            <div className="mt-2 font-mono text-2xl font-bold text-amber-300">
              {activeQueueCount}
            </div>
            <div className="mt-1 text-[11px] text-slate-400">
              {metrics?.retryingCount ?? 0} retrying · {metrics?.pendingCount ?? 0} pending
            </div>
          </div>

          <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4">
            <div className="flex items-center justify-between text-xs text-slate-400">
              <span>Dead-Letter (DLQ)</span>
              <AlertOctagon className="h-4 w-4 text-rose-400" />
            </div>
            <div className="mt-2 font-mono text-2xl font-bold text-rose-400">
              {metrics?.deadLetterCount ?? 0}
            </div>
            <div className="mt-1 text-[11px] text-slate-400">
              Ready for safe replay
            </div>
          </div>

          <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4">
            <div className="flex items-center justify-between text-xs text-slate-400">
              <span>Latency p50 / p95</span>
              <Clock className="h-4 w-4 text-violet-400" />
            </div>
            <div className="mt-2 font-mono text-xl font-bold text-white">
              {metrics?.p50LatencyMs !== null && metrics?.p50LatencyMs !== undefined
                ? `${metrics.p50LatencyMs}ms`
                : '—'}{' '}
              <span className="text-sm font-normal text-slate-400">
                /{' '}
                {metrics?.p95LatencyMs !== null && metrics?.p95LatencyMs !== undefined
                  ? `${metrics.p95LatencyMs}ms`
                  : '—'}
              </span>
            </div>
            <div className="mt-1 text-[11px] text-slate-400">
              Ingest → downstream 2xx
            </div>
          </div>
        </section>

        {/* Interactive 2-Minute Demo Simulator */}
        <section className="grid gap-4 lg:grid-cols-2">
          {/* Burst Generator */}
          <div className="rounded-2xl border border-slate-800 bg-slate-900/60 p-5">
            <div className="flex items-start justify-between gap-4">
              <div>
                <h2 className="flex items-center gap-2 text-sm font-semibold text-white">
                  <Flame className="h-4 w-4 text-indigo-400" />
                  CRM / Salesforce Burst Generator
                </h2>
                <p className="mt-1 text-xs text-slate-400">
                  Signs real Platform Events with HMAC-SHA256 &amp; injects
                  duplicate <code className="text-slate-300">Idempotency-Key</code>{' '}
                  deliveries.
                </p>
              </div>
              <button
                type="button"
                disabled={burstRunning}
                onClick={() => void handleBurst(50, 20)}
                className="shrink-0 rounded-xl bg-indigo-600 px-3.5 py-2 text-xs font-semibold text-white shadow-sm transition hover:bg-indigo-500 disabled:opacity-50"
              >
                {burstRunning ? 'Sending...' : 'Send 50 Events + 20% Dups'}
              </button>
            </div>

            <div className="mt-4 grid grid-cols-1 gap-3 sm:grid-cols-3">
              <label className="block text-xs">
                <span className="text-slate-400">Event Count</span>
                <input
                  type="number"
                  min={1}
                  max={500}
                  value={burstCount}
                  onChange={(e) => setBurstCount(Number(e.target.value) || 1)}
                  className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-xs text-white focus:border-indigo-500 focus:outline-none"
                />
              </label>

              <label className="block text-xs">
                <span className="text-slate-400">Duplicate Ratio (%)</span>
                <input
                  type="number"
                  min={0}
                  max={90}
                  value={duplicatePct}
                  onChange={(e) => setDuplicatePct(Number(e.target.value) || 0)}
                  className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-xs text-white focus:border-indigo-500 focus:outline-none"
                />
              </label>

              <label className="block text-xs">
                <span className="text-slate-400">Platform Event Type</span>
                <select
                  value={eventType}
                  onChange={(e) => setEventType(e.target.value)}
                  className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-xs text-white focus:border-indigo-500 focus:outline-none"
                >
                  <option value="OpportunityClosedWon__e">
                    OpportunityClosedWon__e
                  </option>
                  <option value="AccountUpdated__e">AccountUpdated__e</option>
                  <option value="CaseEscalated__e">CaseEscalated__e</option>
                </select>
              </label>
            </div>

            <div className="mt-4 flex flex-wrap items-center justify-between gap-3">
              <button
                type="button"
                disabled={burstRunning}
                onClick={() => void handleBurst()}
                className="inline-flex items-center gap-1.5 rounded-lg border border-indigo-500/40 bg-indigo-500/15 px-3 py-1.5 text-xs font-medium text-indigo-200 transition hover:bg-indigo-500/25 disabled:opacity-50"
              >
                <Send className="h-3.5 w-3.5" />
                Run Custom Burst ({burstCount} events, {duplicatePct}% dups)
              </button>

              {lastBurst && (
                <div className="font-mono text-[11px] text-slate-300">
                  Last burst: <span className="text-emerald-300">{lastBurst.accepted} accepted</span> ·{' '}
                  <span className="text-sky-300">{lastBurst.deduplicated} deduped</span> ·{' '}
                  {lastBurst.durationMs}ms
                </div>
              )}
            </div>
          </div>

          {/* Mock Downstream Microservice Controls */}
          <div className="rounded-2xl border border-slate-800 bg-slate-900/60 p-5">
            <div className="flex items-start justify-between gap-4">
              <div>
                <h2 className="flex items-center gap-2 text-sm font-semibold text-white">
                  <ServerCrash className="h-4 w-4 text-emerald-400" />
                  Mock Downstream Microservice (<code>/mock-target</code>)
                </h2>
                <p className="mt-1 text-xs text-slate-400">
                  Toggle failure modes live to trigger backoff, circuit breaker
                  tripping, and DLQ capture.
                </p>
              </div>
              <div className="flex items-center gap-1.5 rounded-lg border border-emerald-500/30 bg-emerald-500/10 px-2.5 py-1 text-[11px] font-medium text-emerald-300">
                <ShieldCheck className="h-3.5 w-3.5" />
                {metrics?.mockTarget.uniqueKeysReceived ?? 0} unique writes ·{' '}
                {metrics?.mockTarget.duplicateWritesDetected ?? 0} dups
              </div>
            </div>

            <div className="mt-4 grid grid-cols-2 gap-2 sm:grid-cols-5">
              {MOCK_MODES.map((item) => {
                const active = metrics?.mockTarget.mode === item.mode;
                return (
                  <button
                    key={item.mode}
                    type="button"
                    disabled={modeUpdating}
                    onClick={() => void handleModeChange(item.mode)}
                    className={`rounded-xl border px-2.5 py-2 text-left transition ${
                      active
                        ? `${item.accent} ring-1 ring-white/25`
                        : 'border-slate-800 bg-slate-950/60 text-slate-300 hover:border-slate-700 hover:bg-slate-900'
                    }`}
                  >
                    <div className="font-mono text-[11px] font-bold">
                      {item.label}
                    </div>
                    <div className="mt-0.5 text-[10px] opacity-80">
                      {item.desc}
                    </div>
                  </button>
                );
              })}
            </div>

            <div className="mt-4 flex flex-wrap items-center justify-between gap-2 rounded-xl border border-slate-800/80 bg-slate-950/60 px-3.5 py-2 text-xs text-slate-400">
              <span>
                Demo Script: Set <strong className="text-rose-300">OUTAGE</strong> →
                Send Burst → Watch events land in <strong className="text-rose-300">DLQ</strong> →
                Switch to <strong className="text-emerald-300">HEALTHY</strong> → Click{' '}
                <strong className="text-indigo-300">Replay All DLQ</strong>.
              </span>
            </div>
          </div>
        </section>

        {/* Events & Dead-Letter Queue Console */}
        <section className="rounded-2xl border border-slate-800 bg-slate-900/60">
          <div className="flex flex-wrap items-center justify-between gap-3 border-b border-slate-800 px-5 py-4">
            <div className="flex flex-wrap items-center gap-1.5">
              {STATUS_TABS.map((tab) => {
                const active = statusFilter === tab.value;
                return (
                  <button
                    key={tab.value}
                    type="button"
                    onClick={() => setStatusFilter(tab.value)}
                    className={`rounded-lg px-3 py-1.5 text-xs font-medium transition ${
                      active
                        ? 'bg-indigo-600 text-white'
                        : 'bg-slate-950/70 text-slate-400 hover:bg-slate-800 hover:text-slate-200'
                    }`}
                  >
                    {tab.label}
                    {tab.value === 'DEAD_LETTER' &&
                      metrics &&
                      metrics.deadLetterCount > 0 && (
                        <span className="ml-1.5 rounded-full bg-rose-500 px-1.5 py-0.5 font-mono text-[10px] text-white">
                          {metrics.deadLetterCount}
                        </span>
                      )}
                  </button>
                );
              })}
            </div>

            <div className="flex flex-wrap items-center gap-2.5">
              <div className="relative">
                <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-slate-400" />
                <input
                  type="text"
                  placeholder="Search eventId, key, type..."
                  value={searchTerm}
                  onChange={(e) => setSearchTerm(e.target.value)}
                  className="w-56 rounded-lg border border-slate-700 bg-slate-950 py-1.5 pr-3 pl-8 text-xs text-white placeholder:text-slate-500 focus:border-indigo-500 focus:outline-none"
                />
              </div>

              {metrics && metrics.deadLetterCount > 0 && (
                <button
                  type="button"
                  disabled={replayingAll}
                  onClick={() => void handleReplayAllDlq()}
                  className="inline-flex items-center gap-1.5 rounded-lg bg-rose-600 px-3.5 py-1.5 text-xs font-semibold text-white transition hover:bg-rose-500 disabled:opacity-50"
                >
                  <RotateCcw className="h-3.5 w-3.5" />
                  {replayingAll
                    ? 'Replaying DLQ...'
                    : `Replay All DLQ (${metrics.deadLetterCount})`}
                </button>
              )}
            </div>
          </div>

          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-800 bg-slate-950/50 text-[11px] uppercase tracking-wider text-slate-400">
                <tr>
                  <th className="px-4 py-3">Status</th>
                  <th className="px-4 py-3">Event ID / Type</th>
                  <th className="px-4 py-3">Idempotency Key</th>
                  <th className="px-4 py-3">Attempts</th>
                  <th className="px-4 py-3">Last HTTP / Latency</th>
                  <th className="px-4 py-3">Last Error</th>
                  <th className="px-4 py-3 text-right">Actions</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70">
                {events.length === 0 ? (
                  <tr>
                    <td
                      colSpan={7}
                      className="px-4 py-12 text-center text-sm text-slate-400"
                    >
                      No events match the current filter. Trigger a burst above
                      to see real-time ingestion and delivery.
                    </td>
                  </tr>
                ) : (
                  events.map((evt) => (
                    <tr
                      key={evt.id}
                      className="transition hover:bg-slate-800/40"
                    >
                      <td className="px-4 py-3 whitespace-nowrap">
                        <span
                          className={`inline-flex rounded-md border px-2 py-0.5 font-mono text-[11px] font-semibold ${statusBadgeClass(
                            evt.status,
                          )}`}
                        >
                          {evt.status}
                        </span>
                      </td>
                      <td className="px-4 py-3">
                        <div className="font-mono font-medium text-white">
                          {evt.eventId}
                        </div>
                        <div className="text-[11px] text-slate-400">
                          {evt.eventType}
                        </div>
                      </td>
                      <td className="px-4 py-3 font-mono text-[11px] text-slate-300">
                        {evt.idempotencyKey}
                      </td>
                      <td className="px-4 py-3 font-mono text-slate-300">
                        {evt.attemptCount} / {evt.maxAttempts}
                      </td>
                      <td className="px-4 py-3 font-mono text-slate-300">
                        {evt.lastStatusCode ?? '—'}{' '}
                        {evt.deliveryLatencyMs !== null
                          ? `· ${evt.deliveryLatencyMs}ms`
                          : ''}
                      </td>
                      <td className="max-w-xs truncate px-4 py-3 font-mono text-[11px] text-rose-300">
                        {evt.lastError ?? '—'}
                      </td>
                      <td className="px-4 py-3 text-right whitespace-nowrap">
                        <div className="inline-flex items-center gap-1.5">
                          <button
                            type="button"
                            onClick={() => void handleOpenInspector(evt.id)}
                            className="inline-flex items-center gap-1 rounded-md border border-slate-700 bg-slate-800 px-2.5 py-1 text-[11px] font-medium text-slate-200 hover:bg-slate-700"
                          >
                            <Eye className="h-3 w-3" />
                            Inspect
                          </button>
                          {evt.status === 'DEAD_LETTER' && (
                            <button
                              type="button"
                              disabled={replayingId === evt.id}
                              onClick={() => void handleReplaySingle(evt.id)}
                              className="inline-flex items-center gap-1 rounded-md bg-indigo-600 px-2.5 py-1 text-[11px] font-medium text-white hover:bg-indigo-500 disabled:opacity-50"
                            >
                              <RotateCcw className="h-3 w-3" />
                              Replay
                            </button>
                          )}
                        </div>
                      </td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
          {totalEvents > events.length && (
            <div className="border-t border-slate-800 px-5 py-2.5 text-xs text-slate-400">
              Showing {events.length} of {totalEvents} matching events
            </div>
          )}
        </section>
      </main>

      <EventInspectorModal
        detail={inspectedDetail}
        loading={inspectorLoading}
        replaying={replayingId === inspectedId && inspectedId !== null}
        onClose={handleCloseInspector}
        onReplay={(id) => void handleReplaySingle(id)}
      />
    </div>
  );
}

export default App;
