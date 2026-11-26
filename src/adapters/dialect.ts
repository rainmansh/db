import { sql } from "drizzle-orm";
import type { RainmanDatabase } from "../adapter.ts";

// Postgres takes the lock for the rest of the open transaction, and releases it on commit.
export async function lockTransaction(tx: Pick<RainmanDatabase, "execute">, key: string) {
  await tx.execute(sql`SELECT pg_advisory_xact_lock(hashtextextended(${key}, 0))`);
}
