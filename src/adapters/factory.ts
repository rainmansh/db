import type { RainmanAdapter, RainmanDatabase, RelationalProvider } from "../adapter.ts";
import { recordMethods } from "./records.ts";

export type AdapterFactoryConfig = {
  /** Stable id for this adapter, such as `postgres` or `drizzle`. */
  adapterId: string;
  /** Dialect this adapter queries. */
  provider: RelationalProvider;
};

// A database Rainman does not ship is another call to this factory.
// The returned adapter speaks create, find, update, delete, count, and transaction.
export function createAdapterFactory(input: {
  config: AdapterFactoryConfig;
  database: RainmanDatabase;
}): RainmanAdapter {
  const identity = { id: input.config.adapterId, provider: input.config.provider };
  return {
    ...identity,
    database: input.database,
    ...recordMethods(input.database, identity),
  };
}
