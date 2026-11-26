import type { RainmanAdapter, RainmanDatabaseConfig } from "./adapter.ts";
import { drizzleAdapter } from "./adapters/drizzle.ts";
import { openPostgres, postgresAdapter } from "./adapters/postgres.ts";
import { runWithAdapter } from "./context.ts";

export function resolveAdapter(config: RainmanDatabaseConfig): RainmanAdapter {
  if ("database" in config) return config;
  return postgresAdapter(config);
}

export async function runWithDatabase<T>(config: RainmanDatabaseConfig, run: () => Promise<T>): Promise<T> {
  if (!("url" in config)) return runWithAdapter(config, run);
  const opened = openPostgres(config.url);
  try {
    return await runWithAdapter(drizzleAdapter(opened.database, { provider: "pg" }), run);
  } finally {
    await opened.close();
  }
}
