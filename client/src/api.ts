import type {
  BurstSimulationRequest,
  BurstSimulationResponse,
  EventStatus,
  EventWithAttempts,
  MockTargetMode,
  MockTargetSnapshot,
  RelayEvent,
  RelayMetrics,
  ReplayResponse,
} from '@relay/shared';

async function requestJson<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, init);
  if (!res.ok) {
    const text = await res.text();
    throw new Error(text || `HTTP ${res.status}`);
  }
  return (await res.json()) as T;
}

export function fetchMetrics(): Promise<RelayMetrics> {
  return requestJson<RelayMetrics>('/api/metrics');
}

export function fetchEvents(params: {
  status?: EventStatus | 'ALL';
  search?: string;
  limit?: number;
}): Promise<{ events: RelayEvent[]; total: number }> {
  const qs = new URLSearchParams();
  if (params.status && params.status !== 'ALL') qs.set('status', params.status);
  if (params.search && params.search.trim()) qs.set('search', params.search.trim());
  qs.set('limit', String(params.limit ?? 100));
  return requestJson<{ events: RelayEvent[]; total: number }>(
    `/api/events?${qs.toString()}`,
  );
}

export function fetchEventDetail(id: string): Promise<EventWithAttempts> {
  return requestJson<EventWithAttempts>(`/api/events/${encodeURIComponent(id)}`);
}

export function replaySingleEvent(id: string): Promise<ReplayResponse> {
  return requestJson<ReplayResponse>(
    `/api/events/${encodeURIComponent(id)}/replay`,
    { method: 'POST' },
  );
}

export function replayDlqBatch(ids?: string[]): Promise<ReplayResponse> {
  return requestJson<ReplayResponse>('/api/dlq/replay-batch', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(ids ? { ids } : { limit: 250 }),
  });
}

export function setMockTargetMode(
  mode: MockTargetMode,
): Promise<MockTargetSnapshot> {
  return requestJson<MockTargetSnapshot>('/mock-target/mode', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ mode }),
  });
}

export function triggerBurstSimulation(
  body: BurstSimulationRequest,
): Promise<BurstSimulationResponse> {
  return requestJson<BurstSimulationResponse>('/api/simulator/burst', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
}

export function resetCircuitBreaker(): Promise<void> {
  return requestJson('/api/simulator/circuit-breaker/reset', {
    method: 'POST',
  });
}

export function resetSimulator(): Promise<{ ok: boolean }> {
  return requestJson<{ ok: boolean }>('/api/simulator/reset', {
    method: 'POST',
  });
}
