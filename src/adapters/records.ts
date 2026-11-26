import { and, asc, desc, eq, gt, gte, inArray, like, lt, lte, ne, notInArray, sql } from "drizzle-orm";
import type { RainmanAdapter, RainmanDatabase, RelationalProvider, SortBy, Where } from "../adapter.ts";
import { activeDatabase, enterTransaction } from "../context.ts";
import * as schema from "../schema.ts";

const models = {
  projects: schema.projects,
  applications: schema.applications,
  customers: schema.customers,
  customerMembers: schema.customerMembers,
  events: schema.events,
  assignments: schema.assignments,
  paywallVersions: schema.paywallVersions,
  storeConnections: schema.storeConnections,
  customerAliases: schema.customerAliases,
  customerPriceLinks: schema.customerPriceLinks,
  subscriptionStatusEvents: schema.subscriptionStatusEvents,
  customerHolds: schema.customerHolds,
  subscriptions: schema.subscriptions,
  entitlementGrants: schema.entitlementGrants,
  customerStoreAccounts: schema.customerStoreAccounts,
  accessWebhookEndpoints: schema.accessWebhookEndpoints,
  noticeOutbox: schema.noticeOutbox,
  accessWebhookDeliveries: schema.accessWebhookDeliveries,
  storeEvents: schema.storeEvents,
  storeCharges: schema.storeCharges,
  accessEvents: schema.accessEvents,
} as const;

type Model = keyof typeof models;

function tableFor(model: string) {
  const table = models[model as Model];
  if (!table) throw new Error(`Unknown model ${model}.`);
  return table;
}

function column(table: object, field: string) {
  const value = (table as Record<string, unknown>)[field];
  if (!value) throw new Error(`Unknown field ${field}.`);
  return value as never;
}

function predicate(table: object, where: Where[]) {
  const checks = where.map((item) => {
    const col = column(table, item.field);
    const operator = item.operator ?? "eq";
    if (operator === "eq") return eq(col, item.value as never);
    if (operator === "ne") return ne(col, item.value as never);
    if (operator === "lt") return lt(col, item.value as never);
    if (operator === "lte") return lte(col, item.value as never);
    if (operator === "gt") return gt(col, item.value as never);
    if (operator === "gte") return gte(col, item.value as never);
    if (operator === "in") return inArray(col, item.value as never[]);
    if (operator === "not_in") return notInArray(col, item.value as never[]);
    const text = String(item.value ?? "");
    if (operator === "contains") return like(col, `%${text}%`);
    if (operator === "starts_with") return like(col, `${text}%`);
    if (operator === "ends_with") return like(col, `%${text}`);
    throw new Error(`Unknown operator ${operator}.`);
  });
  if (checks.length === 0) return undefined;
  if (checks.length === 1) return checks[0];
  return and(...checks);
}

function picked(table: object, select?: string[]) {
  if (!select) return undefined;
  const cols: Record<string, unknown> = {};
  for (const field of select) cols[field] = column(table, field);
  return cols;
}

type Chain = {
  from: (table: unknown) => Chain;
  where: (filter: unknown) => Chain;
  limit: (count: number) => Chain;
  offset: (count: number) => Chain;
  orderBy: (order: unknown) => Chain;
  values: (data: unknown) => { returning: () => Promise<unknown[]> };
  set: (data: unknown) => { where: (filter: unknown) => { returning: () => Promise<unknown[]> } };
  then: Promise<unknown[]>["then"];
};

function active(fallback: RainmanDatabase) {
  return activeDatabase(fallback) as unknown as {
    select: (shape?: unknown) => Chain;
    insert: (table: unknown) => Chain;
    update: (table: unknown) => Chain;
    delete: (table: unknown) => Chain;
    transaction: <T>(run: (tx: RainmanDatabase) => Promise<T>) => Promise<T>;
  };
}

export function recordMethods(
  fallback: RainmanDatabase,
  identity: { id: string; provider: RelationalProvider },
): Omit<RainmanAdapter, "id" | "provider" | "database"> {
  return {
    async create({ model, data }) {
      const [row] = await active(fallback).insert(tableFor(model)).values(data).returning();
      return row as never;
    },
    async findOne({ model, where, select }) {
      const rows = await this.findMany({ model, where, select, limit: 1 });
      return (rows[0] as never) ?? null;
    },
    async findMany({ model, where, limit, offset, select, sortBy }) {
      const table = tableFor(model);
      const shape = picked(table, select);
      let query = (shape ? active(fallback).select(shape) : active(fallback).select()).from(table);
      const filter = predicate(table, where ?? []);
      if (filter) query = query.where(filter);
      if (sortBy) query = query.orderBy(order(table, sortBy));
      if (offset) query = query.offset(offset);
      if (limit !== undefined) query = query.limit(limit);
      return (await query) as never[];
    },
    async update({ model, where, update }) {
      if (where.length === 0) return null;
      const rows = await write(fallback, tableFor(model), update, predicate(tableFor(model), where));
      return (rows[0] as never) ?? null;
    },
    async updateMany({ model, where, update }) {
      if (where.length === 0) return 0;
      const rows = await write(fallback, tableFor(model), update, predicate(tableFor(model), where));
      return rows.length;
    },
    async delete({ model, where }) {
      await this.deleteMany({ model, where });
    },
    async deleteMany({ model, where }) {
      if (where.length === 0) return 0;
      const rows = await remove(fallback, tableFor(model), predicate(tableFor(model), where));
      return rows.length;
    },
    async count({ model, where }) {
      const table = tableFor(model);
      let query = active(fallback).select({ value: sql<number>`count(*)::int` }).from(table);
      const filter = predicate(table, where ?? []);
      if (filter) query = query.where(filter);
      const [row] = (await query) as Array<{ value: number | string }>;
      return Number(row?.value ?? 0);
    },
    transaction(run) {
      return active(fallback).transaction(async (tx) => {
        const trx: RainmanAdapter = {
          ...identity,
          database: tx,
          ...recordMethods(tx, identity),
        };
        return enterTransaction(tx, () => run(trx));
      });
    },
  };
}

function write(fallback: RainmanDatabase, table: object, data: Record<string, unknown>, filter: unknown) {
  return active(fallback).update(table).set(data).where(filter).returning();
}

function remove(fallback: RainmanDatabase, table: object, filter: unknown) {
  const query = active(fallback).delete(table).where(filter) as unknown as { returning: () => Promise<unknown[]> };
  return query.returning();
}

function order(table: object, sortBy: SortBy) {
  const col = column(table, sortBy.field);
  return sortBy.direction === "desc" ? desc(col) : asc(col);
}
