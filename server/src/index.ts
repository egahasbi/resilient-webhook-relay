import 'dotenv/config';
import { createRelayApp } from './app.js';

async function main(): Promise<void> {
  const ctx = await createRelayApp();

  const server = ctx.app.listen(ctx.config.port, () => {
    console.log(
      `[relay-server] listening on http://localhost:${ctx.config.port} (db=${ctx.config.databaseUrl ? 'postgres' : `sqlite:${ctx.config.sqlitePath}`})`,
    );
    console.log(`[relay-server] targetUrl=${ctx.config.targetUrl}`);
  });

  const shutdown = async (signal: string) => {
    console.log(`[relay-server] received ${signal}, shutting down...`);
    server.close(async () => {
      await ctx.close();
      process.exit(0);
    });
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
}

main().catch((err) => {
  console.error('[relay-server] fatal startup error:', err);
  process.exit(1);
});
