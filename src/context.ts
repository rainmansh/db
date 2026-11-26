import { AsyncLocalStorage } from "node:async_hooks";
import type { Project } from "@rain-man/schema";
import type { RainmanAdapter, RainmanDatabase } from "./adapter.ts";
import { database as rootDatabase } from "./client.ts";

type Scope = {
  database: RainmanDatabase;
  transaction: boolean;
};

const scopes = new AsyncLocalStorage<Scope>();

export function runWithAdapter<T>(adapter: RainmanAdapter, run: () => T): T {
  return scopes.run({ database: adapter.database, transaction: false }, run);
}

export function inTransaction() {
  return scopes.getStore()?.transaction === true;
}

export function activeDatabase(fallback: RainmanDatabase) {
  return scopes.getStore()?.database ?? fallback;
}

export function enterTransaction<T>(database: RainmanDatabase, run: () => T): T {
  return scopes.run({ database, transaction: true }, run);
}

export const database = new Proxy(rootDatabase, {
  get(target, prop) {
    const active = activeDatabase(target);
    const value = Reflect.get(active, prop, active);
    if (prop === "transaction" && typeof value === "function") {
      const transaction = (value as (run: (tx: RainmanDatabase) => Promise<unknown>) => Promise<unknown>).bind(active);
      return (run: (tx: RainmanDatabase) => Promise<unknown>) =>
        transaction((tx) => enterTransaction(tx, () => run(tx)));
    }
    return typeof value === "function" ? (value as (...args: unknown[]) => unknown).bind(active) : value;
  },
}) as RainmanDatabase;

export type CatalogSource = {
  publicKey: string;
  project: Project;
  projectIds: Set<string>;
};

const catalogs = new AsyncLocalStorage<CatalogSource>();

export function runWithCatalog<T>(source: CatalogSource, run: () => T): T {
  return catalogs.run(source, run);
}

export function noteCatalogProject(publicKey: string, projectId: string) {
  const source = catalogs.getStore();
  if (!source || publicKey !== source.publicKey) return;
  source.projectIds.add(projectId);
}

export function catalogProject(projectId: string): Project | undefined {
  const source = catalogs.getStore();
  if (!source?.projectIds.has(projectId)) return undefined;
  return source.project;
}
