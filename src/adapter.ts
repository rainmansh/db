import type { PostgresJsDatabase } from "drizzle-orm/postgres-js";
import type * as schema from "./schema.ts";

export type RainmanDatabase = PostgresJsDatabase<typeof schema>;

/** Dialect for an adapter that speaks SQL. This release implements `pg`. */
export type RelationalProvider = "pg";

export const whereOperators = ["eq", "ne", "lt", "lte", "gt", "gte", "in", "not_in", "contains", "starts_with", "ends_with"] as const;

export type WhereOperator = (typeof whereOperators)[number];

export type Where = {
  field: string;
  value?: unknown;
  operator?: WhereOperator;
};

export type SortBy = {
  field: string;
  direction: "asc" | "desc";
};

export type RainmanAdapter = {
  id: string;
  provider: RelationalProvider;
  /** Driver handle. Joins and reports that are not a single record use this. */
  database: RainmanDatabase;
  create: <T>(input: { model: string; data: Record<string, unknown> }) => Promise<T>;
  findOne: <T>(input: { model: string; where: Where[]; select?: string[] }) => Promise<T | null>;
  findMany: <T>(input: {
    model: string;
    where?: Where[];
    limit?: number;
    offset?: number;
    select?: string[];
    sortBy?: SortBy;
  }) => Promise<T[]>;
  update: <T>(input: { model: string; where: Where[]; update: Record<string, unknown> }) => Promise<T | null>;
  updateMany: (input: { model: string; where: Where[]; update: Record<string, unknown> }) => Promise<number>;
  delete: (input: { model: string; where: Where[] }) => Promise<void>;
  deleteMany: (input: { model: string; where: Where[] }) => Promise<number>;
  count: (input: { model: string; where?: Where[] }) => Promise<number>;
  transaction: <R>(run: (trx: RainmanAdapter) => Promise<R>) => Promise<R>;
};

export type RainmanDatabaseConfig = RainmanAdapter | { provider: "pg"; url: string };
