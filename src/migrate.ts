import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { migrate } from "drizzle-orm/postgres-js/migrator";
import { openPostgres } from "./adapters/postgres.ts";
import { database } from "./client.ts";

const migrationsFolder = join(dirname(fileURLToPath(import.meta.url)), "../migrations");

export async function migrateDatabase(url?: string) {
  if (!url) {
    await migrate(database, { migrationsFolder });
    return;
  }
  const opened = openPostgres(url);
  try {
    await migrate(opened.database, { migrationsFolder });
  } finally {
    await opened.close();
  }
}
