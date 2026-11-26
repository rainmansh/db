import type { RainmanDatabase } from "../adapter.ts";
import { createAdapterFactory } from "./factory.ts";

export function drizzleAdapter(db: RainmanDatabase, config: { provider: "pg" }): ReturnType<typeof createAdapterFactory> {
  return createAdapterFactory({
    config: { adapterId: "drizzle", provider: config.provider },
    database: db,
  });
}
