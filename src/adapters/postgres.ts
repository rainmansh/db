import { drizzle } from "drizzle-orm/postgres-js";
import postgres from "postgres";
import * as schema from "../schema.ts";
import { createAdapterFactory } from "./factory.ts";

export function openPostgres(url: string, max = 1) {
  const sql = postgres(url, { max });
  return {
    database: drizzle(sql, { schema }),
    close: () => sql.end({ timeout: 5 }),
  };
}

export function postgresAdapter(config: { url: string }) {
  return createAdapterFactory({
    config: { adapterId: "postgres", provider: "pg" },
    database: openPostgres(config.url, 10).database,
  });
}
