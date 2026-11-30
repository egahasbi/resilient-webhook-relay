import { RotateCcw, X, Clock, CheckCircle2, AlertTriangle, XCircle } from 'lucide-react';
import type { EventWithAttempts } from '@relay/shared';

interface Props {
  detail: EventWithAttempts | null;
  loading: boolean;
  replaying: boolean;
  onClose: () => void;
  onReplay: (id: string) => void;
}

export function EventInspectorModal({
  detail,
  loading,
  replaying,
  onClose,
  onReplay,
}: Props) {
  if (!detail && !loading) return null;

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-end bg-slate-950/75 backdrop-blur-xs">
      <div className="flex h-full w-full max-w-2xl flex-col border-l border-slate-800 bg-slate-900 shadow-2xl">
        <div className="flex items-center justify-between border-b border-slate-800 px-6 py-4">
          <div>
            <h2 className="text-lg font-semibold text-white">
              Event &amp; Attempt Inspector
            </h2>
            {detail && (
              <p className="mt-0.5 font-mono text-xs text-slate-400">
                {detail.event.eventId} · key={detail.event.idempotencyKey}
              </p>
            )}
          </div>
          <div className="flex items-center gap-2">
            {detail && detail.event.status === 'DEAD_LETTER' && (
              <button
                type="button"
                disabled={replaying}
                onClick={() => onReplay(detail.event.id)}
                className="inline-flex items-center gap-1.5 rounded-lg bg-indigo-600 px-3 py-1.5 text-xs font-medium text-white transition hover:bg-indigo-500 disabled:opacity-50"
              >
                <RotateCcw className="h-3.5 w-3.5" />
                {replaying ? 'Replaying...' : 'Replay Event'}
              </button>
            )}
            <button
              type="button"
              onClick={onClose}
              className="rounded-lg p-1.5 text-slate-400 hover:bg-slate-800 hover:text-white"
              aria-label="Close inspector"
            >
              <X className="h-5 w-5" />
            </button>
          </div>
        </div>

        <div className="flex-1 space-y-6 overflow-y-auto p-6">
          {loading || !detail ? (
            <div className="py-12 text-center text-sm text-slate-400">
              Loading event timeline...
            </div>
          ) : (
            <>
              {/* Metadata grid */}
              <div className="grid grid-cols-2 gap-3 rounded-xl border border-slate-800 bg-slate-950/60 p-4 text-xs sm:grid-cols-3">
                <div>
                  <span className="text-slate-400">Status</span>
                  <div className="mt-1 font-semibold text-white">
                    {detail.event.status}
                  </div>
                </div>
                <div>
                  <span className="text-slate-400">Source</span>
                  <div className="mt-1 font-mono text-slate-200">
                    {detail.event.source}
                  </div>
                </div>
                <div>
                  <span className="text-slate-400">Event Type</span>
                  <div className="mt-1 font-mono text-slate-200">
                    {detail.event.eventType}
                  </div>
                </div>
                <div>
                  <span className="text-slate-400">Attempts</span>
                  <div className="mt-1 font-mono text-slate-200">
                    {detail.event.attemptCount} / {detail.event.maxAttempts}
                  </div>
                </div>
                <div>
                  <span className="text-slate-400">Last HTTP Status</span>
                  <div className="mt-1 font-mono text-slate-200">
                    {detail.event.lastStatusCode ?? '—'}
                  </div>
                </div>
                <div>
                  <span className="text-slate-400">Delivery Latency</span>
                  <div className="mt-1 font-mono text-slate-200">
                    {detail.event.deliveryLatencyMs !== null
                      ? `${detail.event.deliveryLatencyMs} ms`
                      : '—'}
                  </div>
                </div>
              </div>

              {detail.event.lastError && (
                <div className="rounded-xl border border-rose-500/30 bg-rose-950/30 p-3.5 text-xs text-rose-200">
                  <span className="font-semibold text-rose-300">
                    Last Error:{' '}
                  </span>
                  <span className="font-mono">{detail.event.lastError}</span>
                </div>
              )}

              {/* Attempt timeline */}
              <div>
                <h3 className="mb-3 text-sm font-semibold text-slate-200">
                  Delivery Attempt Timeline ({detail.attempts.length})
                </h3>
                {detail.attempts.length === 0 ? (
                  <p className="rounded-lg border border-slate-800 bg-slate-950/40 p-4 text-xs text-slate-400">
                    No delivery attempts recorded yet.
                  </p>
                ) : (
                  <div className="space-y-2.5">
                    {detail.attempts.map((attempt) => {
                      const isSuccess = attempt.outcome === 'SUCCESS';
                      const isPerm = attempt.outcome === 'PERMANENT_ERROR';
                      return (
                        <div
                          key={attempt.id}
                          className="rounded-xl border border-slate-800 bg-slate-950/60 p-3.5 text-xs"
                        >
                          <div className="flex items-center justify-between gap-2">
                            <div className="flex items-center gap-2">
                              {isSuccess ? (
                                <CheckCircle2 className="h-4 w-4 text-emerald-400" />
                              ) : isPerm ? (
                                <XCircle className="h-4 w-4 text-rose-400" />
                              ) : (
                                <AlertTriangle className="h-4 w-4 text-amber-400" />
                              )}
                              <span className="font-semibold text-white">
                                Attempt #{attempt.attemptNumber}
                              </span>
                              <span
                                className={`rounded px-1.5 py-0.5 font-mono text-[11px] ${
                                  isSuccess
                                    ? 'bg-emerald-500/15 text-emerald-300'
                                    : isPerm
                                      ? 'bg-rose-500/15 text-rose-300'
                                      : 'bg-amber-500/15 text-amber-300'
                                }`}
                              >
                                {attempt.outcome}
                              </span>
                              {attempt.statusCode !== null && (
                                <span className="rounded bg-slate-800 px-1.5 py-0.5 font-mono text-[11px] text-slate-300">
                                  HTTP {attempt.statusCode}
                                </span>
                              )}
                            </div>
                            <div className="flex items-center gap-2 font-mono text-[11px] text-slate-400">
                              <Clock className="h-3 w-3" />
                              {attempt.durationMs}ms ·{' '}
                              {new Date(attempt.createdAt).toLocaleTimeString()}
                            </div>
                          </div>
                          {attempt.errorMessage && (
                            <p className="mt-2 font-mono text-[11px] text-rose-300">
                              {attempt.errorMessage}
                            </p>
                          )}
                          {attempt.responseBody && (
                            <pre className="mt-2 overflow-x-auto rounded bg-slate-900 p-2 font-mono text-[11px] text-slate-300">
                              {attempt.responseBody}
                            </pre>
                          )}
                        </div>
                      );
                    })}
                  </div>
                )}
              </div>

              {/* Headers */}
              <div>
                <h3 className="mb-2 text-sm font-semibold text-slate-200">
                  Captured Request Headers
                </h3>
                <pre className="overflow-x-auto rounded-xl border border-slate-800 bg-slate-950 p-3.5 font-mono text-xs text-slate-300">
                  {JSON.stringify(detail.event.headers, null, 2)}
                </pre>
              </div>

              {/* Payload */}
              <div>
                <h3 className="mb-2 text-sm font-semibold text-slate-200">
                  Event Payload
                </h3>
                <pre className="overflow-x-auto rounded-xl border border-slate-800 bg-slate-950 p-3.5 font-mono text-xs text-emerald-200">
                  {JSON.stringify(detail.event.payload, null, 2)}
                </pre>
              </div>
            </>
          )}
        </div>
      </div>
    </div>
  );
}
