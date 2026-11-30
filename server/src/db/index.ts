import type { RelayConfig } from '../config.js';
import { PostgresRelayStore } from './postgresStore.js';
import { SqliteRelayStore } from './sqliteStore.js';
import type { RelayStore } from './types.js';

export * from './types.js';
export { SqliteRelayStore } from './sqliteStore.js';
export { PostgresRelayStore } from './postgresStore.js';

export async function createStore(config: RelayConfig): Promise<RelayStore> {
  const store: RelayStore = config.databaseUrl
    ? new PostgresRelayStore(config.databaseUrl)
    : new SqliteRelayStore(config.sqlitePath);

  await store.init();
  return store;
}
