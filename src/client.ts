import { drizzle } from "drizzle-orm/postgres-js";
import postgres from "postgres";
import * as schema from "./schema.ts";

export const databaseUrl =
  process.env.RAINMAN_DATABASE_URL ??
  process.env.DATABASE_URL ??
  "postgresql://rainman:rainman@127.0.0.1:5432/rainman";

const sql = postgres(databaseUrl, { max: 10 });

export const database = drizzle(sql, { schema });
export { schema };

export function closeDatabase() {
  return sql.end({ timeout: 5 });
}
