import type { Response } from 'express';
import type { RelayMetrics } from '@relay/shared';

export class SseHub {
  private readonly clients = new Set<Response>();
  private readonly getMetrics: () => Promise<RelayMetrics>;
  private pendingBroadcast = false;
  private heartbeatTimer: NodeJS.Timeout | null = null;

  constructor(getMetrics: () => Promise<RelayMetrics>) {
    this.getMetrics = getMetrics;
  }

  startHeartbeat(intervalMs = 15000): void {
    if (this.heartbeatTimer) return;
    this.heartbeatTimer = setInterval(() => {
      for (const res of this.clients) {
        res.write(': heartbeat\n\n');
      }
    }, intervalMs);
    this.heartbeatTimer.unref();
  }

  stop(): void {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    for (const res of this.clients) {
      res.end();
    }
    this.clients.clear();
  }

  async addClient(res: Response): Promise<void> {
    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache');
    res.setHeader('Connection', 'keep-alive');
    res.flushHeaders?.();

    this.clients.add(res);

    try {
      const snapshot = await this.getMetrics();
      res.write(`event: metrics\ndata: ${JSON.stringify(snapshot)}\n\n`);
    } catch {
      // Ignore transient error on initial snapshot
    }

    res.on('close', () => {
      this.clients.delete(res);
    });
  }

  scheduleBroadcast(reason = 'update'): void {
    if (this.clients.size === 0 || this.pendingBroadcast) return;
    this.pendingBroadcast = true;

    setTimeout(() => {
      this.pendingBroadcast = false;
      void this.broadcastNow(reason);
    }, 60);
  }

  async broadcastNow(reason = 'update'): Promise<void> {
    if (this.clients.size === 0) return;
    try {
      const metrics = await this.getMetrics();
      const payload = JSON.stringify({ reason, metrics });
      for (const res of this.clients) {
        res.write(`event: metrics\ndata: ${JSON.stringify(metrics)}\n\n`);
        res.write(`event: activity\ndata: ${payload}\n\n`);
      }
    } catch {
      // Ignore broadcast errors from disconnected clients
    }
  }
}
