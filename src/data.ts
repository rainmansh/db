import { and, asc, desc, eq, inArray, isNotNull, isNull, lte, ne, notInArray, or, sql } from "drizzle-orm";
import { AsyncLocalStorage } from "node:async_hooks";
import { createHmac, randomBytes, randomUUID } from "node:crypto";
import { accessPassTtlSeconds, signAccessPass, type AccessPassEntitlement } from "./access-pass.ts";
import {
  billingAccessModes,
  billingRecoveryStates,
  reconcileBilling,
  statusAfterCurrentSignal,
  type BillingAccessMode,
  type BillingRecovery,
  type BillingRecoveryInput,
  type BillingRecoveryState,
} from "./billing.ts";
import { attributionWindowMs, withinAttributionWindow } from "./attribution.ts";
import { projectEnvironment, projectSlugForEnvironment, readProjectEnvironment } from "./environment.ts";
import { lockTransaction } from "./adapters/dialect.ts";
import { catalogProject, database, inTransaction, noteCatalogProject } from "./context.ts";
import {
  type AccessChangeListener,
  type SubscriptionChangeListener,
  type SubscriptionSnapshot,
} from "./listeners.ts";
import {
  accessEvents,
  accessWebhookDeliveries,
  noticeOutbox,
  accessWebhookEndpoints,
  customers,
  applications,
  assignments,
  customerAliases,
  customerHolds,
  customerMembers,
  customerPriceLinks,
  customerStoreAccounts,
  entitlementGrants,
  events,
  paywallVersions,
  projects,
  storeCharges,
  storeConnections,
  subscriptionStatusEvents,
  storeEvents,
  subscriptions,
} from "./schema.ts";
import {
  assertStoreMapping,
  campaignSchema,
  commercialCatalog,
  composePaywall,
  defaultTokens,
  definePaywall,
  defineProject,
  deviceStore,
  findPurchasable,
  grantsFor,
  settlementProvider,
  scaledGrant,
  storeAmount,
  placementSchema,
  projectSchema,
  purchasables,
  type BillingInterval,
  type Entitlement,
  type EntitlementAttachment,
  type Scalar,
  type StoreMapping,
  type Campaign,
  type Decision,
  type Filter,
  type MembershipRole,
  type Paywall,
  type Placement,
  type Project,
} from "@rain-man/schema";

const afterCommit = new AsyncLocalStorage<Array<() => Promise<unknown>>>();

// One commit covers the row that changed and the notice that it changed.
// Delivery runs after that commit, so a listener never observes a change that rolled back.
async function change<T>(work: () => Promise<T>): Promise<T> {
  if (inTransaction()) return work();
  const jobs: Array<() => Promise<unknown>> = [];
  const result = await database.transaction(async () => afterCommit.run(jobs, work));
  for (const job of jobs) {
    try {
      await job();
    } catch {
      // The row stays pending. `rainman deliver` retries it.
    }
  }
  return result;
}

function afterThisCommit(job: () => Promise<unknown>) {
  const jobs = afterCommit.getStore();
  if (jobs) {
    jobs.push(job);
    return Promise.resolve();
  }
  if (inTransaction()) return Promise.resolve();
  return job();
}

export const eventTypes = [
  "placement_registered",
  "paywall_presented",
  "paywall_dismissed",
  "checkout_started",
  "trial_started",
  "purchase_completed",
] as const;

export type EventType = (typeof eventTypes)[number];

export const clientEventTypes = [
  "paywall_presented",
  "paywall_dismissed",
  "checkout_started",
] as const;

export type ClientEventType = (typeof clientEventTypes)[number];

export type RainmanEvent = {
  id: number;
  createdAt: string;
  type: EventType;
  placementId: string | null;
  paywallId: string | null;
  campaignId: string | null;
  audienceId: string | null;
  priceId: string | null;
  customerId: string | null;
  platform: string | null;
  assignmentId: string | null;
  paywallVersionId: string | null;
  amountCents: number | null;
  currency: string | null;
  transactionId: string | null;
};

export type ApplicationRecord = {
  id: string;
  projectId: string;
  name: string;
  platform: "web" | "ios" | "android";
  identifier: string;
  publicKey: string;
  createdAt: string;
  registrations: number;
  credentialsReady: boolean;
};

export type ApplicationDetail = ApplicationRecord & {
  urlScheme: string;
  iapKeyId: string;
  iapIssuerId: string;
  iapKeyName: string | null;
  ascKeyId: string;
  ascIssuerId: string;
  ascVendorNumber: string;
  ascKeyName: string | null;
  serviceAccountName: string | null;
};

export type ProjectEnvironment = string;

export type ProjectRecord = {
  id: string;
  organizationId: string;
  slug: string;
  name: string;
  publicKey: string;
  createdAt: string;
  environment: ProjectEnvironment;
};

export type Assignment = {
  id: string;
  projectId: string;
  createdAt: string;
  customerId: string;
  placementId: string;
  platform: string;
  outcome: "present" | "holdout" | "skip";
  campaignId: string | null;
  audienceId: string | null;
  paywallId: string | null;
  paywallVersionId: string | null;
  variantIndex: number | null;
  priceIds: string[];
  applicationId: string | null;
  presentedAt: string | null;
  reason: string | null;
};

export type AttributionPaywallStats = {
  paywallId: string;
  usersShown: number;
  impressions: number;
  usersConverted: number;
  purchases: number;
  revenueCents: number;
  currency: string | null;
};

export type AttributionStats = {
  usersShown: number;
  impressions: number;
  usersConverted: number;
  purchases: number;
  revenueCents: number;
  currency: string | null;
  byPaywall: AttributionPaywallStats[];
};

type AssignmentRow = {
  id: string;
  projectId: string | null;
  createdAt: string;
  customerId: string;
  placementId: string;
  platform: string;
  outcome: string;
  campaignId: string | null;
  audienceId: string | null;
  paywallId: string | null;
  paywallVersionId: string | null;
  variantIndex: number | null;
  priceIds: string;
  applicationId: string | null;
  presentedAt: string | null;
  reason: string | null;
};

const projectRecordColumns = {
  id: projects.id,
  organizationId: projects.organizationId,
  slug: projects.slug,
  name: projects.name,
  publicKey: projects.publicKey,
  createdAt: projects.createdAt,
  environment: projects.environment,
};

export async function listProjects(organizationId: string): Promise<ProjectRecord[]> {
  const rows = await database
    .select(projectRecordColumns)
    .from(projects)
    .where(eq(projects.organizationId, organizationId))
    .orderBy(asc(projects.createdAt));
  return rows.map(mapProject);
}

export { listAllProjects } from "./all-projects.ts";

export async function getProjectRecord(projectId: string): Promise<ProjectRecord | null> {
  const [row] = await database
    .select(projectRecordColumns)
    .from(projects)
    .where(eq(projects.id, projectId))
    .limit(1);
  return row ? mapProject(row) : null;
}

export async function resolveSdkProject(key: string | null): Promise<{
  project: ProjectRecord;
  applicationId: string | null;
} | null> {
  if (!key) return null;
  const [application] = await database
    .select({ id: applications.id, projectId: applications.projectId })
    .from(applications)
    .where(eq(applications.publicKey, key))
    .limit(1);
  if (application) {
    const project = await getProjectRecord(application.projectId);
    if (project) noteCatalogProject(project.publicKey, project.id);
    return project ? { project, applicationId: application.id } : null;
  }
  const [row] = await database
    .select(projectRecordColumns)
    .from(projects)
    .where(eq(projects.publicKey, key))
    .limit(1);
  const parsed = projectRow(row);
  if (!parsed) return null;
  const project = mapProject(parsed);
  noteCatalogProject(project.publicKey, project.id);
  return { project, applicationId: null };
}

export async function getProjectByPublicKey(publicKey: string): Promise<Project | null> {
  const pulled = await pullProjectByPublicKey(publicKey);
  return pulled?.project ?? null;
}

export async function pullProjectByPublicKey(
  publicKey: string,
): Promise<{ project: Project; revision: number } | null> {
  const key = publicKey.trim();
  if (!key) return null;
  const [row] = await database
    .select({ body: projects.body, revision: projects.revision })
    .from(projects)
    .where(eq(projects.publicKey, key))
    .limit(1);
  if (!row) return null;
  return { project: projectSchema.parse(JSON.parse(row.body)), revision: row.revision };
}

export async function projectSecret(projectId: string) {
  const [row] = await database
    .select({ secretKey: projects.secretKey })
    .from(projects)
    .where(eq(projects.id, projectId))
    .limit(1);
  return row?.secretKey ?? null;
}

export async function resolveServerProject(secret: string | null): Promise<ProjectRecord | null> {
  const key = secret?.trim() ?? "";
  if (!key) return null;
  const [row] = await database
    .select(projectRecordColumns)
    .from(projects)
    .where(eq(projects.secretKey, key))
    .limit(1);
  const parsed = projectRow(row);
  if (!parsed) return null;
  const project = mapProject(parsed);
  noteCatalogProject(project.publicKey, project.id);
  return project;
}

export async function grantManualEntitlement(
  projectId: string,
  userId: string,
  input: {
    entitlementId: string;
    value?: number | string | null;
    startsAt?: string | null;
    expiresAt?: string | null;
    reason?: string | null;
    actor?: string | null;
    idempotencyKey?: string | null;
  },
) {
  const customerId = await resolveCustomerId(projectId, userId);
  if (!customerId) throw new Error("Choose a customer.");
  const feature = (await getProject(projectId)).entitlements.find((item) => item.id === input.entitlementId);
  if (!feature) throw new Error("Unknown entitlement.");
  let value: number | string | null = null;
  if (feature.type === "number") {
    if (typeof input.value !== "number" || !Number.isInteger(input.value) || input.value <= 0) {
      throw new Error("A number needs an amount.");
    }
    value = input.value;
  } else if (feature.type === "enum") {
    if (typeof input.value !== "string" || !feature.options?.includes(input.value)) {
      throw new Error("Choose one of the options.");
    }
    value = input.value;
  }
  let expiresAt: string | null = null;
  if (input.expiresAt) {
    const time = Date.parse(input.expiresAt);
    if (!Number.isFinite(time)) throw new Error("Expiry must be a date.");
    expiresAt = new Date(time).toISOString();
  }
  let startsAt: string | null = null;
  if (input.startsAt) {
    const time = Date.parse(input.startsAt);
    if (!Number.isFinite(time)) throw new Error("The start must be a date.");
    startsAt = new Date(time).toISOString();
  }
  await grantEntitlement(projectId, customerId, feature.id, {
    value,
    startsAt,
    expiresAt,
    reason: input.reason,
    actor: input.actor,
    idempotencyKey: input.idempotencyKey,
  });
  return await customerAccess(projectId, customerId);
}

export async function revokeCustomerGrant(
  projectId: string,
  userId: string,
  input: { entitlementId?: string; priceId?: string | null; grantId?: string | null; actor?: string | null },
) {
  const customerId = await resolveCustomerId(projectId, userId);
  if (!customerId) throw new Error("Choose a customer and an entitlement.");
  if (input.grantId?.trim()) return await revokeGrant(projectId, customerId, input.grantId, input.actor);
  if (!input.entitlementId?.trim()) throw new Error("Choose a customer and an entitlement.");
  if (input.priceId?.trim()) await endCustomerPrice(projectId, customerId, input.priceId.trim());
  else await revokeEntitlement(projectId, customerId, input.entitlementId.trim(), input.actor);
  return await customerAccess(projectId, customerId);
}

export async function customerAccess(projectId: string, userId: string) {
  const customerId = await resolveCustomerId(projectId, userId);
  const access = await getActiveEntitlements(projectId, customerId);
  return {
    customerId,
    entitlements: access.map((item) => item.id),
    access,
    grants: await getEntitlementGrants(projectId, customerId),
  };
}

export async function ensureProject(
  organizationId: string,
  seed: { project: Project; publicKey: string; secretKey: string },
) {
  const [existing] = await database.select({ id: projects.id }).from(projects).limit(1);
  if (existing) return existing.id;
  const project = projectSchema.parse(seed.project);
  const now = new Date().toISOString();
  const id = createProjectId();
  await database.insert(projects).values({
    id,
    organizationId,
    slug: project.id,
    name: project.name,
    publicKey: seed.publicKey,
    secretKey: seed.secretKey,
    body: JSON.stringify(project),
    createdAt: now,
  });
  await seedProjectApplications(id);
  return id;
}

export async function pushProject(input: {
  organizationId: string;
  project: Project;
  publicKey: string;
  secretKey: string;
  environment?: ProjectEnvironment;
  revision?: number;
}): Promise<{ id: string; created: boolean; environment: string; slug: string; revision: number }> {
  const organizationId = input.organizationId.trim();
  const publicKey = input.publicKey.trim();
  const secretKey = input.secretKey.trim();
  const environment = projectEnvironment(input.environment);
  if (!organizationId || !publicKey || !secretKey) {
    throw new Error("A Rainman config needs an organization id, a publishable key, and a secret key.");
  }
  const project = projectSchema.parse(input.project);
  const [existing] = await database
    .select({
      id: projects.id,
      environment: projects.environment,
      slug: projects.slug,
      revision: projects.revision,
      body: projects.body,
    })
    .from(projects)
    .where(eq(projects.publicKey, publicKey))
    .limit(1);
  if (existing) {
    const current = readProjectEnvironment(existing.environment);
    if (current !== environment) {
      throw new Error(`That publishable key belongs to the ${current} project.`);
    }
    if (input.revision == null) {
      throw new Error("Pull before pushing. Rainman needs the revision from the last pull or push.");
    }
    if (input.revision !== existing.revision) {
      throw new Error("The studio has a newer catalog. Pull before pushing.");
    }
    const previous = projectSchema.parse(JSON.parse(existing.body));
    const revision = existing.revision + 1;
    const updated = await database
      .update(projects)
      .set({
        body: JSON.stringify(project),
        name: project.name,
        secretKey,
        revision,
        ...(commercialChanged(previous, project)
          ? { catalogVersion: sql`${projects.catalogVersion} + 1` }
          : {}),
      })
      .where(and(eq(projects.id, existing.id), eq(projects.revision, input.revision)))
      .returning({ id: projects.id });
    if (updated.length === 0) throw new Error("The studio has a newer catalog. Pull before pushing.");
    return { id: existing.id, created: false, environment: current, slug: existing.slug, revision };
  }
  const now = new Date().toISOString();
  const id = createProjectId();
  const slug = projectSlugForEnvironment(project.id, environment);
  await database.insert(projects).values({
    id,
    organizationId,
    slug,
    name: project.name,
    publicKey,
    secretKey,
    body: JSON.stringify(project),
    environment,
    revision: 1,
    createdAt: now,
  });
  return { id, created: true, environment, slug, revision: 1 };
}

export async function createProjectRecord(
  organizationId: string,
  name: string,
  environment: string,
): Promise<ProjectRecord> {
  const resolved = projectEnvironment(environment);
  const catalogSlug = slug(name);
  const projectSlug = await unusedProjectSlug(organizationId, projectSlugForEnvironment(catalogSlug, resolved));
  const id = createProjectId();
  const project = defineProject({
    id: catalogSlug,
    name: name.trim(),
    entitlements: [{ id: "pro", name: "Pro" }],
  });
  const now = new Date().toISOString();
  const publicKey = `rm_${randomUUID().replaceAll("-", "")}`;
  const secretKey = `rm_secret_${randomUUID().replaceAll("-", "")}`;
  await database.insert(projects).values({
    id,
    organizationId,
    slug: projectSlug,
    name: project.name,
    publicKey,
    secretKey,
    body: JSON.stringify(project),
    environment: resolved,
    createdAt: now,
  });
  return {
    id,
    organizationId,
    slug: projectSlug,
    name: project.name,
    publicKey,
    createdAt: now,
    environment: resolved,
  };
}

export async function getProject(projectId: string): Promise<Project> {
  const overlay = catalogProject(projectId);
  if (overlay) return overlay;
  const [row] = await database
    .select({ body: projects.body })
    .from(projects)
    .where(eq(projects.id, projectId))
    .limit(1);
  if (!row) throw new Error(`Unknown project "${projectId}".`);
  return projectSchema.parse(JSON.parse(row.body));
}

export async function saveProject(projectId: string, project: Project) {
  const parsed = projectSchema.parse(project);
  const [row] = await database
    .select({ body: projects.body, revision: projects.revision })
    .from(projects)
    .where(eq(projects.id, projectId))
    .limit(1);
  if (!row) throw new Error(`Unknown project "${projectId}".`);
  const previous = projectSchema.parse(JSON.parse(row.body));
  const updated = await database
    .update(projects)
    .set({
      body: JSON.stringify(parsed),
      name: parsed.name,
      revision: row.revision + 1,
      ...(commercialChanged(previous, parsed)
        ? { catalogVersion: sql`${projects.catalogVersion} + 1` }
        : {}),
    })
    .where(and(eq(projects.id, projectId), eq(projects.revision, row.revision)))
    .returning({ id: projects.id });
  if (updated.length === 0) throw new Error("The catalog changed. Reload and try again.");
  return parsed;
}

function commercialChanged(previous: Project, next: Project) {
  return JSON.stringify(commercialCatalog(previous)) !== JSON.stringify(commercialCatalog(next));
}

export type GrantSource = string;

export type EntitlementGrant = {
  id: string;
  entitlementId: string;
  source: GrantSource;
  priceId: string | null;
  subscriptionId: string | null;
  value: number | string | null;
  startsAt: string | null;
  expiresAt: string | null;
  reason: string | null;
  actor: string | null;
  idempotencyKey: string | null;
  revokedAt: string | null;
  revokedBy: string | null;
};

export async function getEntitlementGrants(projectId: string, userId: string): Promise<EntitlementGrant[]> {
  userId = await resolveCustomerId(projectId, userId);
  const fresh = await freshAccess(projectId, userId);
  return (await customerGrantSet(projectId, userId, await readStoredGrants(projectId, userId), fresh == null)).grants;
}

export async function getEntitlements(projectId: string, userId: string): Promise<string[]> {
  return (await getActiveEntitlements(projectId, userId)).map((item) => item.id);
}

export async function grantEntitlement(
  projectId: string,
  userId: string,
  entitlementId: string,
  grant: {
    source?: GrantSource;
    priceId?: string | null;
    subscriptionId?: string | null;
    value?: number | string | null;
    startsAt?: string | null;
    expiresAt?: string | null;
    reason?: string | null;
    actor?: string | null;
    idempotencyKey?: string | null;
  } = {},
) {
  const customerId = await resolveCustomerId(projectId, userId);
  const before = await getActiveEntitlements(projectId, customerId);
  const idempotencyKey = grant.idempotencyKey?.trim() || null;
  if (idempotencyKey) {
    const existing = await findGrantByKey(projectId, idempotencyKey);
    if (existing && existing.customerId !== customerId) throw new Error("That idempotency key was already used.");
    if (existing) return (await getActiveEntitlements(projectId, customerId)).map((item) => item.id);
  }
  await change(async () => {
    await rememberCustomer(projectId, customerId);
    await insertGrantRow(projectId, customerId, {
      entitlementId,
      source: grant.source?.trim() || "manual",
      priceId: grant.priceId ?? null,
      subscriptionId: grant.subscriptionId ?? null,
      value: grant.value ?? null,
      startsAt: grant.startsAt ?? null,
      expiresAt: grant.expiresAt ?? null,
      reason: grant.reason?.trim() || null,
      actor: grant.actor?.trim() || null,
      idempotencyKey,
      revokedAt: null,
      revokedBy: null,
    });
    await noteAccessChange(projectId, customerId, before);
  });
  return (await getActiveEntitlements(projectId, customerId)).map((item) => item.id);
}

export async function resetCustomer(projectId: string, subjectId: string) {
  const customerId = await resolveCustomerId(projectId, subjectId);
  const before = await getActiveEntitlements(projectId, customerId);
  const retired = `retired:${customerId}`;
  const now = new Date().toISOString();
  await change(async () => {
  const retiring = await database
    .select({ id: subscriptions.id, status: subscriptions.status })
    .from(subscriptions)
    .where(and(eq(subscriptions.projectId, projectId), eq(subscriptions.customerId, customerId)));
  await database
    .delete(entitlementGrants)
    .where(and(eq(entitlementGrants.projectId, projectId), eq(entitlementGrants.customerId, customerId)));
  await database
    .update(customerPriceLinks)
    .set({ customerId: retired, status: "expired", endsAt: now })
    .where(and(eq(customerPriceLinks.projectId, projectId), eq(customerPriceLinks.customerId, customerId)));
  await database
    .update(subscriptions)
    .set({ customerId: retired, status: "expired", endsAt: now })
    .where(and(eq(subscriptions.projectId, projectId), eq(subscriptions.customerId, customerId)));
  for (const subscription of retiring) {
    await noteSubscriptionStatus(projectId, subscription.id, subscription.status, "expired", now);
  }
  await database
    .delete(customerHolds)
    .where(and(eq(customerHolds.projectId, projectId), eq(customerHolds.customerId, customerId)));
  await database
    .delete(customerStoreAccounts)
    .where(and(eq(customerStoreAccounts.projectId, projectId), eq(customerStoreAccounts.customerId, customerId)));
  await database
    .delete(customerAliases)
    .where(
      and(
        eq(customerAliases.projectId, projectId),
        or(eq(customerAliases.customerId, customerId), eq(customerAliases.aliasId, subjectId.trim())),
      ),
    );
  await database
    .delete(customerMembers)
    .where(
      and(
        eq(customerMembers.projectId, projectId),
        or(eq(customerMembers.userId, customerId), eq(customerMembers.organizationId, customerId)),
      ),
    );
  await database.delete(customers).where(and(eq(customers.projectId, projectId), eq(customers.id, customerId)));
  if (before.length > 0) await writeAccessChange(projectId, customerId, before, []);
  });
}

export async function revokeEntitlement(projectId: string, userId: string, entitlementId: string, actor?: string | null) {
  const customerId = await resolveCustomerId(projectId, userId);
  const before = await getActiveEntitlements(projectId, customerId);
  await change(async () => {
    await database
      .update(entitlementGrants)
      .set({ revokedAt: new Date().toISOString(), revokedBy: actor?.trim() || null })
      .where(
        and(
          eq(entitlementGrants.projectId, projectId),
          eq(entitlementGrants.customerId, customerId),
          eq(entitlementGrants.entitlementId, entitlementId),
          isNull(entitlementGrants.revokedAt),
          isNull(entitlementGrants.priceId),
        ),
      );
    await noteAccessChange(projectId, customerId, before);
  });
  return (await getActiveEntitlements(projectId, customerId)).map((item) => item.id);
}

export async function revokeGrant(projectId: string, userId: string, grantId: string, actor?: string | null) {
  const customerId = await resolveCustomerId(projectId, userId);
  const id = grantId.trim();
  if (!customerId || !id) throw new Error("Choose a customer and a grant.");
  const [row] = await database
    .select({ id: entitlementGrants.id })
    .from(entitlementGrants)
    .where(
      and(
        eq(entitlementGrants.projectId, projectId),
        eq(entitlementGrants.customerId, customerId),
        eq(entitlementGrants.id, id),
        isNull(entitlementGrants.revokedAt),
      ),
    )
    .limit(1);
  if (!row) throw new Error("Unknown grant.");
  const before = await getActiveEntitlements(projectId, customerId);
  await change(async () => {
    await database
      .update(entitlementGrants)
      .set({ revokedAt: new Date().toISOString(), revokedBy: actor?.trim() || null })
      .where(eq(entitlementGrants.id, id));
    await noteAccessChange(projectId, customerId, before);
  });
  return await customerAccess(projectId, customerId);
}

export async function endCustomerPrice(projectId: string, userId: string, priceId: string) {
  const now = new Date().toISOString();
  const customerId = await resolveCustomerId(projectId, userId);
  const before = await getActiveEntitlements(projectId, customerId);
  await change(async () => {
  const links = await database
    .select({ subscriptionId: customerPriceLinks.subscriptionId })
    .from(customerPriceLinks)
    .where(
      and(
        eq(customerPriceLinks.projectId, projectId),
        eq(customerPriceLinks.customerId, customerId),
        eq(customerPriceLinks.priceId, priceId),
        ne(customerPriceLinks.status, "expired"),
      ),
    );
  await database
    .update(customerPriceLinks)
    .set({ endsAt: now, status: "expired" })
    .where(
      and(
        eq(customerPriceLinks.projectId, projectId),
        eq(customerPriceLinks.customerId, customerId),
        eq(customerPriceLinks.priceId, priceId),
        ne(customerPriceLinks.status, "expired"),
      ),
    );
  const subscriptionIds = [...new Set(links.flatMap((link) => (link.subscriptionId ? [link.subscriptionId] : [])))];
  for (const subscriptionId of subscriptionIds) {
    const [remaining] = await database
      .select({ id: customerPriceLinks.id })
      .from(customerPriceLinks)
      .where(
        and(
          eq(customerPriceLinks.subscriptionId, subscriptionId),
          ne(customerPriceLinks.status, "expired"),
        ),
      )
      .limit(1);
    if (remaining) continue;
    const [subscription] = await database
      .select({ status: subscriptions.status })
      .from(subscriptions)
      .where(eq(subscriptions.id, subscriptionId))
      .limit(1);
    await database
      .update(subscriptions)
      .set({ endsAt: now, status: "expired" })
      .where(eq(subscriptions.id, subscriptionId));
    await noteSubscriptionStatus(projectId, subscriptionId, subscription?.status ?? null, "expired", now);
  }
  await noteAccessChange(projectId, customerId, before);
  });
}

export type CustomerStore = string;

export const storeEventStaleMessage = "A newer store event is already stored.";
export const storeCustomerTakenMessage = "That store customer already belongs to another account.";
export const storeChargeUnlinkedMessage = "That charge is not linked to a subscription yet.";
export const storeSubscriptionMissingMessage = "That subscription is not stored yet.";
export const oneTimeBillingMessage = "A one-time price has no renewal.";

export {
  billingAccessModes,
  billingRecoveryStates,
  reconcileBilling,
  type BillingAccessMode,
  type BillingRecovery,
  type BillingRecoveryInput,
  type BillingRecoveryState,
};

export const subscriptionStatuses = ["unverified", "trialing", "active", "past_due", "canceled", "paused", "refunded", "expired"] as const;
export type SubscriptionStatus = (typeof subscriptionStatuses)[number];

export type CustomerPriceLink = {
  id: string;
  productId: string;
  priceId: string;
  store: CustomerStore | null;
  externalId: string | null;
  startedAt: string;
  endsAt: string | null;
  status: SubscriptionStatus;
  currentPeriodEnd: string | null;
  subscriptionId: string | null;
  quantity: number;
  entitlements: EntitlementAttachment[] | null;
  recovery?: BillingRecovery | null;
};

export type PendingSubscriptionItem = {
  priceId: string;
  quantity: number;
};

export type SubscriptionStatusChange = {
  status: SubscriptionStatus;
  at: string;
};

export type CustomerSubscription = {
  id: string;
  store: string;
  externalId: string;
  status: SubscriptionStatus;
  cancelAtPeriodEnd: boolean;
  pendingItems: PendingSubscriptionItem[];
  recovery: BillingRecovery | null;
  startedAt: string;
  endsAt: string | null;
  currentPeriodEnd: string | null;
  statusHistory: SubscriptionStatusChange[];
};

export type CustomerHold = {
  reason: string | null;
  heldAt: string;
  releasedAt: string | null;
};

export type CustomerStoreAccount = {
  store: string;
  externalId: string;
};

export type CustomerKind = "user" | "organization";

const defaultMembershipRoles: MembershipRole[] = [
  { id: "owner", seat: true, billing: true },
  { id: "admin", seat: true, billing: false },
  { id: "member", seat: true, billing: false },
];

export const customerRoles = defaultMembershipRoles.map((role) => role.id);
export type CustomerRole = (typeof defaultMembershipRoles)[number]["id"];

export type CustomerProfile = {
  customerId: string;
  kind: CustomerKind;
  name: string | null;
  email: string | null;
  phone: string | null;
  firstSeen: string | null;
  lastSeen: string | null;
  attributes: Record<string, Scalar>;
  priceLinks: CustomerPriceLink[];
  subscriptions: CustomerSubscription[];
  storeAccounts: CustomerStoreAccount[];
  heldAt: string | null;
  holdReason: string | null;
  holds: CustomerHold[];
};

export class CustomerAccessError extends Error {
  status: number;

  constructor(message: string, status: number) {
    super(message);
    this.status = status;
  }
}

export async function rememberCustomer(
  projectId: string,
  userId: string,
  attributes: Record<string, Scalar> = {},
) {
  const seen = new Date().toISOString();
  userId = await resolveCustomerId(projectId, userId);
  const current = await customerAttributeRow(projectId, userId);
  const next = { ...current.attributes, ...attributes };
  const identity = identityFrom(attributes);
  await database
    .insert(customers)
    .values({
      projectId,
      id: userId,
      firstSeen: seen,
      lastSeen: seen,
      attributes: JSON.stringify(next),
      email: identity.email,
      name: identity.name,
      phone: identity.phone,
    })
    .onConflictDoUpdate({
      target: [customers.projectId, customers.id],
      set: {
        lastSeen: sql`excluded.last_seen`,
        firstSeen: sql`COALESCE(${customers.firstSeen}, excluded.first_seen)`,
        attributes: sql`excluded.attributes`,
        email: sql`COALESCE(excluded.email, ${customers.email})`,
        name: sql`COALESCE(excluded.name, ${customers.name})`,
        phone: sql`COALESCE(excluded.phone, ${customers.phone})`,
      },
    });
}

export async function getCustomer(
  projectId: string,
  userId: string,
  options?: { history?: boolean },
): Promise<CustomerProfile | null> {
  const customerId = await resolveCustomerId(projectId, userId);
  userId = customerId;
  await reconcilePriceLinks(projectId, userId);
  await applyDueSchedules(projectId, userId);
  const [row] = await database
    .select({
      kind: customers.kind,
      heldAt: customers.heldAt,
      holdReason: customers.holdReason,
      firstSeen: customers.firstSeen,
      lastSeen: customers.lastSeen,
      attributes: customers.attributes,
      email: customers.email,
      name: customers.name,
      phone: customers.phone,
    })
    .from(customers)
    .where(and(eq(customers.projectId, projectId), eq(customers.id, userId)))
    .limit(1);
  const priceLinks = await listCustomerPriceLinks(projectId, userId);
  const subscriptionRows = await listCustomerSubscriptions(projectId, userId, options?.history === true);
  const storeAccounts = await listStoreAccounts(projectId, userId);
  const holds = options?.history === true ? await listCustomerHolds(projectId, userId) : [];
  if (!row && priceLinks.length === 0 && subscriptionRows.length === 0) return null;
  const attributes = readAttributes(row?.attributes);
  return {
    customerId: userId,
    kind: row?.kind === "organization" ? "organization" : "user",
    name: row?.name ?? textAttribute(attributes, "name"),
    email: row?.email ?? textAttribute(attributes, "email"),
    phone: row?.phone ?? textAttribute(attributes, "phone"),
    firstSeen: row?.firstSeen ?? null,
    lastSeen: row?.lastSeen ?? null,
    attributes,
    priceLinks,
    subscriptions: subscriptionRows,
    storeAccounts,
    heldAt: row?.heldAt ?? null,
    holdReason: row?.holdReason ?? null,
    holds,
  };
}

export function priceLinkHasAccess(link: CustomerPriceLink, now = Date.now(), graceDays?: number | null) {
  if (link.status === "past_due") {
    const access = link.recovery?.access ?? (link.recovery?.state === "exhausted" ? "stop" : "grace");
    if (link.recovery?.state === "exhausted" || access === "stop") return false;
    if (access === "retain") return true;
    if (access === "until") {
      const end = Date.parse(link.recovery?.accessUntil ?? "");
      return Number.isFinite(end) && end > now;
    }
    if (graceDays == null) return true;
    const anchor = Date.parse(link.currentPeriodEnd ?? "");
    if (!Number.isFinite(anchor)) return true;
    return anchor + graceDays * 86_400_000 > now;
  }
  if (link.status !== "trialing" && link.status !== "active" && link.status !== "canceled") return false;
  if (link.status === "canceled" && !link.currentPeriodEnd) return false;
  if (!link.currentPeriodEnd) return true;
  const time = Date.parse(link.currentPeriodEnd);
  return Number.isFinite(time) && time > now;
}

function mapPriceLink(row: {
  id: string;
  productId: string;
  priceId: string;
  store: string | null;
  externalId: string | null;
  startedAt: string;
  endsAt: string | null;
  status: string;
  currentPeriodEnd: string | null;
  subscriptionId?: string | null;
  quantity?: number | null;
  entitlements?: string | null;
  recovery?: string | null;
  subscriptionStatus?: string | null;
  subscriptionPeriodEnd?: string | null;
  subscriptionEndsAt?: string | null;
}): CustomerPriceLink {
  const lineStatus = subscriptionStatuses.find((item) => item === row.status) ?? "expired";
  const contractStatus = subscriptionStatuses.find((item) => item === row.subscriptionStatus);
  const lineEnded = lineStatus === "expired";
  const useContract = Boolean(row.subscriptionId && contractStatus && !lineEnded);
  return {
    id: row.id,
    productId: row.productId,
    priceId: row.priceId,
    store: row.store,
    externalId: row.externalId,
    startedAt: row.startedAt,
    endsAt: useContract ? (row.subscriptionEndsAt ?? null) : row.endsAt,
    status: useContract && contractStatus ? contractStatus : lineStatus,
    currentPeriodEnd: useContract ? (row.subscriptionPeriodEnd ?? null) : row.currentPeriodEnd,
    subscriptionId: row.subscriptionId ?? null,
    quantity: row.quantity ?? 1,
    entitlements: parseFrozenEntitlements(row.entitlements),
    recovery: parseRecovery(row.recovery),
  };
}

async function listCustomerPriceLinks(projectId: string, userId: string): Promise<CustomerPriceLink[]> {
  const rows = await database
    .select({
      id: customerPriceLinks.id,
      productId: customerPriceLinks.productId,
      priceId: customerPriceLinks.priceId,
      store: customerPriceLinks.store,
      externalId: customerPriceLinks.externalId,
      startedAt: customerPriceLinks.startedAt,
      endsAt: customerPriceLinks.endsAt,
      status: customerPriceLinks.status,
      currentPeriodEnd: customerPriceLinks.currentPeriodEnd,
      subscriptionId: customerPriceLinks.subscriptionId,
      quantity: customerPriceLinks.quantity,
      entitlements: customerPriceLinks.entitlements,
      recovery: subscriptions.recovery,
      subscriptionStatus: subscriptions.status,
      subscriptionPeriodEnd: subscriptions.currentPeriodEnd,
      subscriptionEndsAt: subscriptions.endsAt,
    })
    .from(customerPriceLinks)
    .leftJoin(subscriptions, eq(customerPriceLinks.subscriptionId, subscriptions.id))
    .where(and(eq(customerPriceLinks.projectId, projectId), eq(customerPriceLinks.customerId, userId)))
    .orderBy(desc(customerPriceLinks.startedAt));
  return rows.map(mapPriceLink);
}

function identityFrom(attributes: Record<string, Scalar>) {
  return {
    email: textAttribute(attributes, "email"),
    name: textAttribute(attributes, "name"),
    phone: textAttribute(attributes, "phone"),
  };
}

function textAttribute(attributes: Record<string, Scalar>, ...keys: string[]) {
  for (const key of keys) {
    const value = attributes[key];
    if (typeof value === "string" && value.trim()) return value.trim();
  }
  return null;
}

async function customerAttributeRow(projectId: string, userId: string) {
  const [row] = await database
    .select({ attributes: customers.attributes })
    .from(customers)
    .where(and(eq(customers.projectId, projectId), eq(customers.id, userId)))
    .limit(1);
  return { attributes: readAttributes(row?.attributes) };
}

function readAttributes(value: string | null | undefined): Record<string, Scalar> {
  if (!value) return {};
  try {
    const parsed = JSON.parse(value) as unknown;
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return {};
    const attributes: Record<string, Scalar> = {};
    for (const [key, item] of Object.entries(parsed)) {
      if (typeof item === "string" || typeof item === "number" || typeof item === "boolean") {
        attributes[key] = item;
      }
    }
    return attributes;
  } catch {
    return {};
  }
}

async function reconcilePriceLinks(projectId: string, userId: string) {
  const purchaseEvents = await database
    .select({
      priceId: events.priceId,
      platform: events.platform,
      createdAt: events.createdAt,
      transactionId: events.transactionId,
    })
    .from(events)
    .where(
      and(
        eq(events.projectId, projectId),
        eq(events.customerId, userId),
        inArray(events.type, ["purchase_completed", "trial_started"]),
        isNotNull(events.transactionId),
        isNotNull(events.priceId),
      ),
    );
  const project = purchaseEvents.length > 0 ? await getProject(projectId) : null;
  for (const event of purchaseEvents) {
    if (!event.priceId || !event.transactionId) continue;
    const price = project ? findPurchasable(project.products, event.priceId) : null;
    if (!price) continue;
    const store = storeRecordedForPlatform(event.platform);
    if (!store) continue;
    const periodEnd = accessEnd(event.createdAt, price);
    await insertPriceLink({
      projectId,
      customerId: userId,
      productId: price.productId,
      priceId: price.id,
      store,
      externalId: event.transactionId,
      startedAt: event.createdAt,
      endsAt: null,
      status: price.trial ? "trialing" : "active",
      currentPeriodEnd: periodEnd,
    });
  }
}

async function insertPriceLink(input: {
  projectId: string;
  customerId: string;
  productId: string;
  priceId: string;
  store: CustomerStore;
  externalId: string;
  startedAt: string;
  endsAt: string | null;
  status: SubscriptionStatus;
  currentPeriodEnd: string | null;
  quantity?: number | null;
  entitlements?: string | null;
  subscriptionExternalId?: string;
}) {
  const store = input.store;
  const subscriptionId = await ensureSubscription({
    projectId: input.projectId,
    customerId: input.customerId,
    store,
    externalId: input.subscriptionExternalId ?? input.externalId,
    status: input.status,
    currentPeriodEnd: input.currentPeriodEnd,
    startedAt: input.startedAt,
    endsAt: input.endsAt,
  });
  const quantity = input.quantity && input.quantity > 0 ? Math.floor(input.quantity) : 1;
  await database
    .insert(customerPriceLinks)
    .values({
      id: randomUUID(),
      projectId: input.projectId,
      customerId: input.customerId,
      productId: input.productId,
      priceId: input.priceId,
      store,
      externalId: input.externalId,
      startedAt: input.startedAt,
      endsAt: input.endsAt,
      status: input.status,
      currentPeriodEnd: input.currentPeriodEnd,
      subscriptionId,
      quantity,
      entitlements: input.entitlements ?? null,
    })
    .onConflictDoNothing({
      target: [customerPriceLinks.projectId, customerPriceLinks.externalId],
    });
}

function storeRecordedForPlatform(platform: string | null): CustomerStore | null {
  if (platform === "ios") return "app_store";
  if (platform === "android") return "play";
  return null;
}

function chargedAmount(project: Project, priceId: string, store: string, currency?: string | null) {
  for (const item of project.products) {
    const price = item.prices.find((candidate) => candidate.id === priceId);
    if (price) return storeAmount(price, store, currency);
  }
  return { amount: 0, currency: "USD" };
}

function accessEnd(
  startedAt: string,
  product: { price: { type: "one_time" } | { type: "recurring"; interval: BillingInterval }; trial?: { days: number } },
) {
  const start = new Date(startedAt);
  if (Number.isNaN(start.getTime())) return null;
  if (product.trial) {
    start.setUTCDate(start.getUTCDate() + product.trial.days);
    return start.toISOString();
  }
  if (product.price.type === "one_time") return null;
  if (product.price.interval === "year") start.setUTCFullYear(start.getUTCFullYear() + 1);
  else if (product.price.interval === "quarter") start.setUTCMonth(start.getUTCMonth() + 3);
  else start.setUTCMonth(start.getUTCMonth() + 1);
  return start.toISOString();
}

function grantAmount(
  feature: { type: string; scales?: boolean } | undefined,
  attachment: EntitlementAttachment,
  pack?: number | null,
  copies?: number | null,
) {
  return scaledGrant(feature, attachment.value, pack, copies);
}

export function grantAttachments(project: Project, ids: string[], values: string[]): EntitlementAttachment[] {
  const seen = new Set<string>();
  const grants = ids.flatMap((rawId, index) => {
    const entitlementId = rawId.trim();
    if (!entitlementId) return [];
    if (seen.has(entitlementId)) throw new Error("Each entitlement can be granted once.");
    seen.add(entitlementId);
    const feature = project.entitlements.find((item) => item.id === entitlementId);
    if (!feature) throw new Error("Choose an entitlement this product grants.");
    const raw = (values[index] ?? "").trim();
    if (feature.type === "boolean") return [{ entitlementId }];
    if (feature.type === "number") {
      const value = Number(raw);
      if (!raw || !Number.isInteger(value) || value < 1) throw new Error(`${feature.name} needs a positive number.`);
      return [{ entitlementId, value }];
    }
    if (!raw || !feature.options?.includes(raw)) throw new Error(`${feature.name} needs one of its choices.`);
    return [{ entitlementId, value: raw }];
  });
  if (grants.length === 0) throw new Error("Choose at least one entitlement.");
  return grants;
}

async function customerGrantSet(projectId: string, userId: string, stored: EntitlementGrant[], repair: boolean) {
  if (repair) {
    await reconcilePriceLinks(projectId, userId);
    await applyDueSchedules(projectId, userId);
  }
  const links = await listCustomerPriceLinks(projectId, userId);
  const covered = new Set(links.map((link) => link.priceId));
  const kept = stored.filter((grant) => !(grant.priceId && covered.has(grant.priceId)));
  if (links.length === 0) return { grants: kept, links };
  return { grants: combineGrants(await getProject(projectId), kept, links), links };
}

function grantExpiry(link: CustomerPriceLink, now = Date.now(), graceDays?: number | null) {
  if (link.status === "past_due") {
    const access = link.recovery?.access ?? (link.recovery?.state === "exhausted" ? "stop" : "grace");
    if (link.recovery?.state === "exhausted" || access === "stop") return new Date(0).toISOString();
    if (access === "retain") return null;
    if (access === "until") {
      const end = Date.parse(link.recovery?.accessUntil ?? "");
      return Number.isFinite(end) ? new Date(end).toISOString() : new Date(0).toISOString();
    }
    if (graceDays == null) return null;
    const anchor = Date.parse(link.currentPeriodEnd ?? "");
    if (!Number.isFinite(anchor)) return null;
    return new Date(anchor + graceDays * 86_400_000).toISOString();
  }
  if (priceLinkHasAccess(link, now, graceDays)) return link.currentPeriodEnd;
  const closed = link.endsAt ?? link.currentPeriodEnd;
  if (closed) {
    const time = Date.parse(closed);
    if (Number.isFinite(time) && time <= now) return new Date(time).toISOString();
  }
  return new Date(0).toISOString();
}

function combineGrants(project: Project, stored: EntitlementGrant[], links: CustomerPriceLink[]) {
  if (links.length === 0) return stored;
  const graceDays = project.billingGraceDays ?? null;
  const fromLinks = links.flatMap((link) => {
    const product = project.products.find((item) => item.id === link.productId);
    if (!product) return [];
    const price = product.prices.find((item) => item.id === link.priceId);
    const attachments = link.entitlements ?? grantsFor(product, price);
    return attachments.map((attachment) => {
      const feature = project.entitlements.find((item) => item.id === attachment.entitlementId);
      const grant: EntitlementGrant = {
        id: `link:${link.id}:${attachment.entitlementId}`,
        entitlementId: attachment.entitlementId,
        source: link.store ?? "purchase",
        priceId: link.priceId,
        subscriptionId: link.subscriptionId,
        value: grantAmount(feature, attachment, price?.quantity, link.quantity),
        startsAt: null,
        expiresAt: grantExpiry(link, Date.now(), graceDays),
        reason: null,
        actor: null,
        idempotencyKey: null,
        revokedAt: null,
        revokedBy: null,
      };
      return grant;
    });
  });
  const priced = new Set(fromLinks.map((grant) => grant.priceId));
  const kept = stored.filter((grant) => !(grant.priceId && priced.has(grant.priceId)));
  return [...kept, ...fromLinks];
}

export function grantIsActive(grant: EntitlementGrant, now = Date.now()) {
  if (grant.revokedAt) return false;
  if (grant.startsAt) {
    const starts = Date.parse(grant.startsAt);
    if (Number.isFinite(starts) && starts > now) return false;
  }
  if (typeof grant.value === "number" && grant.value <= 0) return false;
  if (!grant.expiresAt) return true;
  const time = Date.parse(grant.expiresAt);
  return Number.isFinite(time) && time > now;
}

export type ActiveEntitlement = {
  id: string;
  type: "boolean" | "number" | "enum";
  value: number | string | null;
  expiresAt: string | null;
};

export async function getActiveEntitlements(projectId: string, userId: string): Promise<ActiveEntitlement[]> {
  const customerId = await resolveCustomerId(projectId, userId);
  const fresh = await freshAccess(projectId, customerId);
  if (fresh?.held) return [];
  if (fresh) return fresh.access;
  return refreshAccess(projectId, customerId, true);
}

async function catalogVersion(projectId: string) {
  const [row] = await database
    .select({ catalogVersion: projects.catalogVersion })
    .from(projects)
    .where(eq(projects.id, projectId))
    .limit(1);
  return row?.catalogVersion ?? 1;
}

async function freshAccess(
  projectId: string,
  customerId: string,
): Promise<{ held: true } | { held: false; access: ActiveEntitlement[] } | null> {
  if (!customerId) return { held: false, access: [] };
  const [user] = await database
    .select({
      heldAt: customers.heldAt,
      accessSnapshot: customers.accessSnapshot,
      accessSnapshotUntil: customers.accessSnapshotUntil,
      accessCatalogVersion: customers.accessCatalogVersion,
    })
    .from(customers)
    .where(and(eq(customers.projectId, projectId), eq(customers.id, customerId)))
    .limit(1);
  if (!user) return null;
  if (user.heldAt) return { held: true };
  if (!user.accessSnapshot || user.accessCatalogVersion !== (await catalogVersion(projectId))) return null;
  if (user.accessSnapshotUntil) {
    const until = Date.parse(user.accessSnapshotUntil);
    if (!Number.isFinite(until) || until <= Date.now()) return null;
  }
  const access = parseAccessSnapshot(user.accessSnapshot);
  return access ? { held: false, access } : null;
}

async function refreshAccess(projectId: string, customerId: string, repair: boolean) {
  if (!customerId) return [];
  const lockKey = `customer:${projectId}:${customerId}`;
  let access: ActiveEntitlement[] = [];
  await database.transaction(async (tx) => {
    await lockTransaction(tx, lockKey);
    if (await customerIsHeld(projectId, customerId)) return;
    const stored = await readStoredGrants(projectId, customerId);
    const granted = await customerGrantSet(projectId, customerId, stored, repair);
    const project = await getProject(projectId);
    access = expandIncludes(project, resolveActiveEntitlements(project, granted.grants));
    await database
      .update(customers)
      .set({
        accessSnapshot: JSON.stringify(access),
        accessSnapshotUntil: accessDeadline(access, stored, granted.links),
        accessCatalogVersion: await catalogVersion(projectId),
      })
      .where(and(eq(customers.projectId, projectId), eq(customers.id, customerId)));
  });
  return access;
}

function snapshotKind(value: unknown): ActiveEntitlement["type"] | null {
  if (value === "boolean" || value === "number" || value === "enum") return value;
  return null;
}

function parseAccessSnapshot(value: string): ActiveEntitlement[] | null {
  try {
    const parsed = JSON.parse(value) as unknown;
    if (!Array.isArray(parsed)) return null;
    const access = parsed.flatMap((item) => {
      if (!item || typeof item !== "object") return [];
      const record = item as { id?: unknown; type?: unknown; value?: unknown; expiresAt?: unknown };
      const kind = snapshotKind(record.type);
      if (typeof record.id !== "string" || !kind) return [];
      const amount = typeof record.value === "number" || typeof record.value === "string" ? record.value : null;
      const expiresAt = typeof record.expiresAt === "string" ? record.expiresAt : null;
      return [{ id: record.id, type: kind, value: amount, expiresAt }];
    });
    return access.length === parsed.length ? access : null;
  } catch {
    return null;
  }
}

function accessDeadline(access: ActiveEntitlement[], stored: EntitlementGrant[], links: CustomerPriceLink[], now = Date.now()) {
  let until = Number.POSITIVE_INFINITY;
  const sooner = (value: string | null | undefined) => {
    if (!value) return;
    const time = Date.parse(value);
    if (Number.isFinite(time) && time > now && time < until) until = time;
  };
  for (const item of access) sooner(item.expiresAt);
  for (const grant of stored) sooner(grant.startsAt);
  for (const link of links) sooner(link.currentPeriodEnd);
  return Number.isFinite(until) ? new Date(until).toISOString() : null;
}

function frozenEntitlementPayload(
  item: { freezeEntitlements?: boolean },
  purchasable: { entitlements: EntitlementAttachment[] },
) {
  if (item.freezeEntitlements === true) return JSON.stringify(purchasable.entitlements);
  if (item.freezeEntitlements === false) return null;
  return undefined;
}

function parseFrozenEntitlements(value: string | null | undefined): EntitlementAttachment[] | null {
  if (!value) return null;
  try {
    const parsed = JSON.parse(value) as unknown;
    if (!Array.isArray(parsed)) return null;
    return parsed.flatMap((item) => {
      if (!item || typeof item !== "object") return [];
      const record = item as { entitlementId?: unknown; value?: unknown };
      if (typeof record.entitlementId !== "string" || !record.entitlementId) return [];
      const amount = typeof record.value === "number" || typeof record.value === "string" ? record.value : undefined;
      return [{ entitlementId: record.entitlementId, ...(amount === undefined ? {} : { value: amount }) }];
    });
  } catch {
    return null;
  }
}

export async function memberAccess(projectId: string, userId: string, organizationId?: string | null) {
  const person = userId.trim();
  const organization = organizationId?.trim() ?? "";
  const personal = await customerAccess(projectId, person);
  if (!organization) {
    return { ...personal, organizationId: null as string | null, role: null as string | null, seated: null as boolean | null };
  }
  const membership = await findCustomerMembership(projectId, organization, person);
  if (!membership) {
    throw new CustomerAccessError("That user is not a member of this organization.", 403);
  }
  const project = await getProject(projectId);
  const personalGrants = personal.grants;
  const personalAccess = personal.access;
  const organizationGrants = await getEntitlementGrants(projectId, organization);
  const organizationAccess = await getActiveEntitlements(projectId, organization);
  const members = await memberRows(projectId, organization);
  const seated = memberIsSeated(project, members, membership.role, person, organizationAccess);
  const grants = seated ? [...personalGrants, ...organizationGrants] : personalGrants;
  const access = seated ? mergeResolved(project, personalAccess, organizationAccess) : personalAccess;
  return {
    customerId: organization,
    userId: person,
    organizationId: organization,
    role: membership.role,
    seated,
    entitlements: access.map((item) => item.id),
    access,
    grants,
  };
}

export async function createCustomerOrganization(
  projectId: string,
  input: { id: string; name: string; ownerId: string },
) {
  const id = input.id.trim();
  const name = input.name.trim();
  const ownerId = input.ownerId.trim();
  if (!id || !name || !ownerId) throw new Error("An organization needs an id, a name, and an owner.");
  if (id === ownerId) throw new Error("An organization uses its own id, separate from its owner.");
  const existing = await customerKind(projectId, id);
  if (existing === "user") throw new Error("That id already belongs to a user.");
  if (existing === "organization") {
    await database
      .update(customers)
      .set({ kind: "organization", name })
      .where(and(eq(customers.projectId, projectId), eq(customers.id, id)));
    return { id, name, ownerId };
  }
  await rememberCustomer(projectId, ownerId);
  await rememberCustomer(projectId, id, { name });
  await database
    .update(customers)
    .set({ kind: "organization", name })
    .where(and(eq(customers.projectId, projectId), eq(customers.id, id)));
  await database
    .insert(customerMembers)
    .values({
      projectId,
      organizationId: id,
      userId: ownerId,
      role: "owner",
      createdAt: new Date().toISOString(),
    })
    .onConflictDoNothing();
  return { id, name, ownerId };
}

export async function addCustomerMember(
  projectId: string,
  organizationId: string,
  userId: string,
  roleInput: string,
) {
  const organization = organizationId.trim();
  const person = userId.trim();
  const project = await getProject(projectId);
  const roles = membershipRoles(project);
  const role = roles.find((item) => item.id === roleInput.trim());
  if (!organization || !person || !role) throw new Error("Choose an organization, a user, and a role.");
  if (person === organization) throw new Error("An organization cannot be a member of itself.");
  if ((await customerKind(projectId, organization)) !== "organization") {
    throw new Error("Choose an organization.");
  }
  await rememberCustomer(projectId, person);
  if (!role.seat && role.entitlementId) {
    const included = await getActiveEntitlements(projectId, organization);
    if (!included.some((item) => item.id === role.entitlementId)) {
      const feature = project.entitlements.find((item) => item.id === role.entitlementId);
      throw new Error(`This plan does not include ${feature?.name ?? role.entitlementId}.`);
    }
  }
  if (role.seat) await assertSeatAvailable(projectId, organization, person, role.id);
  await assertOwnerRemains(projectId, organization, person, role.id);
  await database
    .insert(customerMembers)
    .values({
      projectId,
      organizationId: organization,
      userId: person,
      role: role.id,
      createdAt: new Date().toISOString(),
    })
    .onConflictDoUpdate({
      target: [customerMembers.projectId, customerMembers.organizationId, customerMembers.userId],
      set: { role: role.id },
    });
  return { organizationId: organization, userId: person, role: role.id };
}

export async function assertBillingMember(projectId: string, organizationId: string, memberId: string) {
  const organization = organizationId.trim();
  const person = memberId.trim();
  if (!organization || !person) throw new Error("Name the organization and the member who can change the plan.");
  const project = await getProject(projectId);
  const [member] = await database
    .select({ role: customerMembers.role })
    .from(customerMembers)
    .where(
      and(
        eq(customerMembers.projectId, projectId),
        eq(customerMembers.organizationId, organization),
        eq(customerMembers.userId, person),
      ),
    )
    .limit(1);
  const role = member ? membershipRoles(project).find((item) => item.id === member.role) : null;
  if (!role?.billing) throw new Error("That role cannot change this plan.");
}

export async function createAccessPass(
  projectId: string,
  customerId: string,
  access: AccessPassEntitlement[],
  organizationId: string | null,
) {
  const secret = await projectSecret(projectId);
  if (!secret) throw new Error("This project has no secret key.");
  const subjectIds = [customerId, organizationId].filter((id): id is string => Boolean(id));
  const rows = subjectIds.length
    ? await database
        .select({ until: customers.accessSnapshotUntil })
        .from(customers)
        .where(and(eq(customers.projectId, projectId), inArray(customers.id, subjectIds)))
    : [];
  const cap = Math.floor(Date.now() / 1000) + accessPassTtlSeconds;
  let exp = cap;
  for (const row of rows) {
    const until = Date.parse(row.until ?? "");
    if (!Number.isFinite(until) || until <= Date.now()) continue;
    exp = Math.min(exp, Math.floor(until / 1000));
  }
  return signAccessPass(secret, { projectId, customerId, organizationId, access, exp });
}

export async function removeCustomerMember(projectId: string, organizationId: string, userId: string) {
  const organization = organizationId.trim();
  const person = userId.trim();
  await assertOwnerRemains(projectId, organization, person, null);
  await database
    .delete(customerMembers)
    .where(
      and(
        eq(customerMembers.projectId, projectId),
        eq(customerMembers.organizationId, organization),
        eq(customerMembers.userId, person),
      ),
    );
}

export type CustomerMember = {
  userId: string;
  role: string;
  name: string | null;
  email: string | null;
  seated: boolean;
};

export async function listCustomerMembers(projectId: string, organizationId: string): Promise<CustomerMember[]> {
  const members = await memberRows(projectId, organizationId);
  if (members.length === 0) return [];
  const people = await database
    .select({ id: customers.id, name: customers.name, email: customers.email })
    .from(customers)
    .where(
      and(
        eq(customers.projectId, projectId),
        inArray(
          customers.id,
          members.map((member) => member.userId),
        ),
      ),
    );
  const project = await getProject(projectId);
  const access = await getActiveEntitlements(projectId, organizationId);
  return members.map((member) => {
    const person = people.find((item) => item.id === member.userId);
    return {
      userId: member.userId,
      role: member.role,
      name: person?.name ?? null,
      email: person?.email ?? null,
      seated: memberIsSeated(project, members, member.role, member.userId, access),
    };
  });
}

export async function listCustomerOrganizations(projectId: string, userId: string) {
  const rows = await database
    .select({
      id: customerMembers.organizationId,
      role: customerMembers.role,
      name: customers.name,
    })
    .from(customerMembers)
    .leftJoin(
      customers,
      and(eq(customers.projectId, customerMembers.projectId), eq(customers.id, customerMembers.organizationId)),
    )
    .where(and(eq(customerMembers.projectId, projectId), eq(customerMembers.userId, userId)));
  return rows.flatMap((row) => {
    const role = row.role.trim();
    if (!role) return [];
    return [{ id: row.id, name: row.name, role }];
  });
}

export async function adoptCustomerPlan(projectId: string, organizationId: string, userId: string) {
  const organization = organizationId.trim();
  const person = userId.trim();
  if ((await customerKind(projectId, organization)) !== "organization") throw new Error("Choose an organization.");
  if (!(await findCustomerMembership(projectId, organization, person))) {
    throw new Error("That user is not a member of this organization.");
  }
  const beforePerson = await getActiveEntitlements(projectId, person);
  const beforeOrganization = await getActiveEntitlements(projectId, organization);
  const transferring = await listCustomerPriceLinks(projectId, person);
  const priceIds = [...new Set(transferring.map((link) => link.priceId))];
  await change(async () => {
    await database
      .update(customerPriceLinks)
      .set({ customerId: organization })
      .where(and(eq(customerPriceLinks.projectId, projectId), eq(customerPriceLinks.customerId, person)));
    await database
      .update(subscriptions)
      .set({ customerId: organization })
      .where(and(eq(subscriptions.projectId, projectId), eq(subscriptions.customerId, person)));
    if (priceIds.length > 0) {
      await database
        .update(events)
        .set({ customerId: organization })
        .where(
          and(
            eq(events.projectId, projectId),
            eq(events.customerId, person),
            inArray(events.priceId, priceIds),
            inArray(events.type, ["purchase_completed", "trial_started"]),
          ),
        );
    }
    await noteAccessChange(projectId, person, beforePerson);
    await noteAccessChange(projectId, organization, beforeOrganization);
  });
}

export async function clearCustomerMembers(projectId: string, organizationId: string) {
  const organization = organizationId.trim();
  if (!organization) throw new Error("Choose an organization.");
  await database
    .delete(customerMembers)
    .where(and(eq(customerMembers.projectId, projectId), eq(customerMembers.organizationId, organization)));
}

export async function renameCustomerOrganization(projectId: string, id: string, name: string) {
  const organizationId = id.trim();
  const nextName = name.trim();
  if (!organizationId || !nextName) throw new Error("An organization needs an id and a name.");
  if ((await customerKind(projectId, organizationId)) !== "organization") throw new Error("Choose an organization.");
  await database
    .update(customers)
    .set({ name: nextName })
    .where(and(eq(customers.projectId, projectId), eq(customers.id, organizationId)));
  return { id: organizationId, name: nextName };
}

export async function reconcileCustomerMembers(
  projectId: string,
  organizationId: string,
  input: { userId: string; role: string }[],
) {
  const organization = organizationId.trim();
  if (!organization) throw new Error("Choose an organization.");
  if ((await customerKind(projectId, organization)) !== "organization") throw new Error("Choose an organization.");
  const project = await getProject(projectId);
  const roles = membershipRoles(project);
  const members = reconcileRoster(organization, roles, input);
  assertRosterAuthority(roles, members);
  const access = await getActiveEntitlements(projectId, organization);
  assertRosterEntitlements(project, roles, members, access);
  const current = await memberRows(projectId, organization);
  const cap = seatCap(project, access);
  if (seatDemand(roles, members) > cap && seatDemand(roles, members) > seatDemand(roles, current)) {
    throw new Error("This organization has no seats left.");
  }
  for (const member of members) await rememberCustomer(projectId, member.userId);
  const lockKey = `members:${projectId}:${organization}`;
  await database.transaction(async (tx) => {
    await lockTransaction(tx, lockKey);
    const stored = await tx
      .select({ userId: customerMembers.userId, role: customerMembers.role })
      .from(customerMembers)
      .where(and(eq(customerMembers.projectId, projectId), eq(customerMembers.organizationId, organization)));
    if (seatDemand(roles, members) > cap && seatDemand(roles, members) > seatDemand(roles, stored)) {
      throw new Error("This organization has no seats left.");
    }
    const now = new Date().toISOString();
    for (const member of members) {
      await tx
        .insert(customerMembers)
        .values({
          projectId,
          organizationId: organization,
          userId: member.userId,
          role: member.role,
          createdAt: now,
        })
        .onConflictDoUpdate({
          target: [customerMembers.projectId, customerMembers.organizationId, customerMembers.userId],
          set: { role: member.role },
        });
    }
    await tx
      .delete(customerMembers)
      .where(
        and(
          eq(customerMembers.projectId, projectId),
          eq(customerMembers.organizationId, organization),
          notInArray(
            customerMembers.userId,
            members.map((member) => member.userId),
          ),
        ),
      );
  });
  return listCustomerMembers(projectId, organization);
}

function resolveActiveEntitlements(project: Project, grants: EntitlementGrant[]) {
  const groups = new Map<string, EntitlementGrant[]>();
  const order: string[] = [];
  for (const grant of grants) {
    if (!grantIsActive(grant)) continue;
    const group = groups.get(grant.entitlementId);
    if (group) group.push(grant);
    else {
      groups.set(grant.entitlementId, [grant]);
      order.push(grant.entitlementId);
    }
  }
  return order.flatMap((id) => {
    const group = groups.get(id);
    const first = group?.[0];
    if (!group || !first) return [];
    const feature = project.entitlements.find((item) => item.id === id);
    if (!feature) return [];
    const type = feature.type;
    if (type === "enum") return [highestEnum(id, feature, group)];
    if (type === "number" && feature?.aggregation === "sum") {
      return [{ id, type, value: sumGrantBuckets(project, group), expiresAt: combinedExpiry(group) }];
    }
    let current: ActiveEntitlement = { id, type, value: first.value, expiresAt: first.expiresAt };
    for (const grant of group.slice(1)) {
      current = {
        id,
        type,
        value: mergeValue(current, grant),
        expiresAt: mergeExpiry(current.expiresAt, grant.expiresAt),
      };
    }
    return [current];
  });
}

function expandIncludes(project: Project, access: ActiveEntitlement[]) {
  const byId = new Map(access.map((item) => [item.id, { ...item }]));
  const order = access.map((item) => item.id);
  const visiting = new Set<string>();
  const walk = (id: string) => {
    const feature = project.entitlements.find((item) => item.id === id);
    const parent = byId.get(id);
    if (!feature || !parent) return;
    for (const included of feature.includes) {
      if (visiting.has(included)) continue;
      const child = project.entitlements.find((item) => item.id === included);
      if (!child || child.type !== "boolean") continue;
      visiting.add(included);
      const existing = byId.get(included);
      if (existing) existing.expiresAt = mergeExpiry(existing.expiresAt, parent.expiresAt);
      else {
        byId.set(included, { id: included, type: "boolean", value: null, expiresAt: parent.expiresAt });
        order.push(included);
      }
      walk(included);
      visiting.delete(included);
    }
  };
  for (const id of [...order]) walk(id);
  return order.flatMap((id) => {
    const item = byId.get(id);
    return item ? [item] : [];
  });
}

async function assertOwnerRemains(
  projectId: string,
  organizationId: string,
  userId: string,
  nextRole: string | null,
) {
  const members = await memberRows(projectId, organizationId);
  const target = members.find((member) => member.userId === userId);
  if (!target) {
    if (nextRole === null) throw new Error("That user is not a member of this organization.");
    return;
  }
  if (target.role !== "owner" || nextRole === "owner") return;
  const owners = members.filter((member) => member.role === "owner");
  if (owners.length === 1) throw new Error("An organization keeps one owner.");
}

function reconcileRoster(organizationId: string, roles: MembershipRole[], input: { userId: string; role: string }[]) {
  if (!Array.isArray(input) || input.length === 0) throw new Error("Name the members on this organization.");
  const seen = new Set<string>();
  const members: { userId: string; role: string }[] = [];
  for (const entry of input) {
    const userId = String(entry?.userId ?? "").trim();
    const role = String(entry?.role ?? "").trim();
    if (!userId || userId === organizationId || !roles.some((item) => item.id === role)) {
      throw new Error("Choose an organization, a user, and a role.");
    }
    if (seen.has(userId)) throw new Error("A member is listed more than once.");
    seen.add(userId);
    members.push({ userId, role });
  }
  return members;
}

function assertRosterAuthority(roles: MembershipRole[], members: { role: string }[]) {
  if (roles.some((role) => role.id === "owner") && !members.some((member) => member.role === "owner")) {
    throw new Error("An organization keeps one owner.");
  }
  const billing = new Set(roles.filter((role) => role.billing).map((role) => role.id));
  if (billing.size > 0 && !members.some((member) => billing.has(member.role))) {
    throw new Error("An organization keeps a member who can change the plan.");
  }
}

function assertRosterEntitlements(
  project: Project,
  roles: MembershipRole[],
  members: { role: string }[],
  organizationAccess: ActiveEntitlement[],
) {
  for (const member of members) {
    const role = roles.find((item) => item.id === member.role);
    if (!role || role.seat || !role.entitlementId) continue;
    if (organizationAccess.some((item) => item.id === role.entitlementId)) continue;
    const feature = project.entitlements.find((item) => item.id === role.entitlementId);
    throw new Error(`This plan does not include ${feature?.name ?? role.entitlementId}.`);
  }
}

function seatDemand(roles: MembershipRole[], members: { role: string }[]) {
  const consuming = new Set(roles.filter((role) => role.seat).map((role) => role.id));
  return members.filter((member) => consuming.has(member.role)).length;
}

function membershipRoles(project: Project) {
  return project.roles.length > 0 ? project.roles : defaultMembershipRoles;
}

function memberIsSeated(
  project: Project,
  members: { userId: string; role: string; createdAt: string }[],
  role: string,
  userId: string,
  organizationAccess: ActiveEntitlement[],
) {
  const config = membershipRoles(project).find((item) => item.id === role);
  if (!config) return false;
  if (!config.seat) {
    if (!config.entitlementId) return true;
    return organizationAccess.some((item) => item.id === config.entitlementId);
  }
  return seatHolders(project, members, organizationAccess).has(userId);
}

function seatHolders(
  project: Project,
  members: { userId: string; role: string; createdAt: string }[],
  organizationAccess: ActiveEntitlement[],
) {
  const consuming = new Set(membershipRoles(project).filter((role) => role.seat).map((role) => role.id));
  const ordered = members
    .filter((member) => consuming.has(member.role))
    .sort((left, right) => {
      const leftOwner = left.role === "owner" ? 0 : 1;
      const rightOwner = right.role === "owner" ? 0 : 1;
      if (leftOwner !== rightOwner) return leftOwner - rightOwner;
      return left.createdAt.localeCompare(right.createdAt);
    });
  return new Set(ordered.slice(0, seatCap(project, organizationAccess)).map((member) => member.userId));
}

function seatCap(project: Project, organizationAccess: ActiveEntitlement[]) {
  const id = project.seatEntitlementId;
  if (!id) return Number.POSITIVE_INFINITY;
  const allowance = organizationAccess.find((item) => item.id === id);
  if (typeof allowance?.value !== "number" || allowance.value <= 0) return 1;
  return Math.floor(allowance.value);
}

function sumGrantBuckets(project: Project, grants: EntitlementGrant[]) {
  const buckets = new Map<string, number>();
  for (const grant of grants) {
    const amount = typeof grant.value === "number" ? grant.value : 0;
    const key = grantBucket(project, grant);
    buckets.set(key, Math.max(buckets.get(key) ?? 0, amount));
  }
  let total = 0;
  for (const amount of buckets.values()) total += amount;
  return total;
}

function grantBucket(project: Project, grant: EntitlementGrant) {
  if (!grant.priceId) return grant.id || `manual:${grant.source}`;
  const product = project.products.find(
    (item) => item.id === grant.priceId || item.prices.some((price) => price.id === grant.priceId),
  );
  if (product?.plan) return `plan:${grant.entitlementId}`;
  return product?.id ?? grant.priceId;
}

function combinedExpiry(grants: EntitlementGrant[]) {
  const first = grants[0];
  if (!first) return null;
  return grants.slice(1).reduce((expiry, grant) => mergeExpiry(expiry, grant.expiresAt), first.expiresAt);
}

async function customerKind(projectId: string, userId: string): Promise<CustomerKind | null> {
  const [row] = await database
    .select({ kind: customers.kind })
    .from(customers)
    .where(and(eq(customers.projectId, projectId), eq(customers.id, userId)))
    .limit(1);
  if (!row) return null;
  return row.kind === "organization" ? "organization" : "user";
}

async function findCustomerMembership(projectId: string, organizationId: string, userId: string) {
  const [row] = await database
    .select({ role: customerMembers.role })
    .from(customerMembers)
    .where(
      and(
        eq(customerMembers.projectId, projectId),
        eq(customerMembers.organizationId, organizationId),
        eq(customerMembers.userId, userId),
      ),
    )
    .limit(1);
  const role = row?.role.trim() ?? "";
  return role ? { role } : null;
}

async function memberRows(projectId: string, organizationId: string) {
  const rows = await database
    .select({ userId: customerMembers.userId, role: customerMembers.role, createdAt: customerMembers.createdAt })
    .from(customerMembers)
    .where(and(eq(customerMembers.projectId, projectId), eq(customerMembers.organizationId, organizationId)))
    .orderBy(asc(customerMembers.createdAt));
  return rows.flatMap((row) => {
    const role = row.role.trim();
    return role ? [{ userId: row.userId, role, createdAt: row.createdAt }] : [];
  });
}

async function assertSeatAvailable(projectId: string, organizationId: string, userId: string, role: string) {
  const project = await getProject(projectId);
  const included = await getActiveEntitlements(projectId, organizationId);
  const members = await memberRows(projectId, organizationId);
  const current = members.find((member) => member.userId === userId);
  const next = members.filter((member) => member.userId !== userId);
  next.push({ userId, role, createdAt: current?.createdAt ?? new Date().toISOString() });
  if (!seatHolders(project, next, included).has(userId)) {
    throw new Error("This organization has no seats left.");
  }
}

function mergeValue(current: ActiveEntitlement, next: EntitlementGrant) {
  if (typeof current.value === "number" || typeof next.value === "number") {
    const left = typeof current.value === "number" ? current.value : null;
    const right = typeof next.value === "number" ? next.value : null;
    if (left === null) return right;
    if (right === null) return left;
    return Math.max(left, right);
  }
  if (!current.expiresAt) return current.value;
  if (!next.expiresAt) return next.value;
  return Date.parse(next.expiresAt) >= Date.parse(current.expiresAt) ? next.value : current.value;
}

function mergeExpiry(current: string | null, next: string | null) {
  if (!current || !next) return null;
  return Date.parse(current) >= Date.parse(next) ? current : next;
}

export type CustomerSummary = {
  customerId: string;
  kind: CustomerKind;
  name: string | null;
  email: string | null;
  entitlements: string[];
  memberCount: number;
  organizations: { id: string; name: string | null; role: string }[];
  purchases: number;
  revenueCents: number;
  currency: string | null;
  firstSeen: string | null;
  lastSeen: string | null;
};

/** An organization is the customer for its plan. A user is a customer only when a plan sits on them. */
export function isCustomerAccount(customer: Pick<CustomerSummary, "kind" | "entitlements" | "purchases" | "revenueCents">) {
  if (customer.kind === "organization") return true;
  return customer.entitlements.length > 0 || customer.purchases > 0 || customer.revenueCents > 0;
}

export async function listCustomers(projectId: string): Promise<CustomerSummary[]> {
  const rows = await database.execute<{
    customer_id: string;
    kind: string | null;
    name: string | null;
    email: string | null;
    first_seen: string | null;
    held_at: string | null;
    purchases: number | string;
    revenue_cents: number | string;
    currency_min: string | null;
    currency_max: string | null;
    last_seen: string | null;
  }>(sql`
    WITH ids AS (
      SELECT id AS customer_id FROM customers WHERE project_id = ${projectId}
      UNION
      SELECT customer_id FROM events WHERE project_id = ${projectId} AND customer_id IS NOT NULL
    )
    SELECT
      ids.customer_id,
      customers.kind,
      customers.name,
      customers.email,
      customers.first_seen,
      customers.held_at,
      COUNT(CASE WHEN e.type = 'purchase_completed' THEN 1 END) AS purchases,
      COALESCE(SUM(CASE WHEN e.type = 'purchase_completed' THEN e.amount_cents ELSE 0 END), 0) AS revenue_cents,
      MIN(CASE WHEN e.type = 'purchase_completed' THEN e.currency END) AS currency_min,
      MAX(CASE WHEN e.type = 'purchase_completed' THEN e.currency END) AS currency_max,
      COALESCE(customers.last_seen, MAX(e.created_at)) AS last_seen
    FROM ids
    LEFT JOIN customers ON customers.project_id = ${projectId} AND customers.id = ids.customer_id
    LEFT JOIN events e ON e.project_id = ${projectId} AND e.customer_id = ids.customer_id
    GROUP BY ids.customer_id, customers.kind, customers.name, customers.email, customers.first_seen, customers.last_seen, customers.held_at
    ORDER BY COALESCE(customers.last_seen, MAX(e.created_at)) DESC
  `);
  const project = await getProject(projectId);
  const links = await database
    .select({
      id: customerPriceLinks.id,
      customerId: customerPriceLinks.customerId,
      productId: customerPriceLinks.productId,
      priceId: customerPriceLinks.priceId,
      store: customerPriceLinks.store,
      externalId: customerPriceLinks.externalId,
      startedAt: customerPriceLinks.startedAt,
      endsAt: customerPriceLinks.endsAt,
      status: customerPriceLinks.status,
      currentPeriodEnd: customerPriceLinks.currentPeriodEnd,
      subscriptionId: customerPriceLinks.subscriptionId,
      quantity: customerPriceLinks.quantity,
      entitlements: customerPriceLinks.entitlements,
      recovery: subscriptions.recovery,
      subscriptionStatus: subscriptions.status,
      subscriptionPeriodEnd: subscriptions.currentPeriodEnd,
      subscriptionEndsAt: subscriptions.endsAt,
    })
    .from(customerPriceLinks)
    .leftJoin(subscriptions, eq(customerPriceLinks.subscriptionId, subscriptions.id))
    .where(eq(customerPriceLinks.projectId, projectId));
  const linksByCustomer = new Map<string, CustomerPriceLink[]>();
  for (const link of links) {
    const current = linksByCustomer.get(link.customerId) ?? [];
    current.push(mapPriceLink(link));
    linksByCustomer.set(link.customerId, current);
  }
  const memberships = await database
    .select({
      organizationId: customerMembers.organizationId,
      userId: customerMembers.userId,
      role: customerMembers.role,
      organizationName: customers.name,
    })
    .from(customerMembers)
    .leftJoin(
      customers,
      and(eq(customers.projectId, customerMembers.projectId), eq(customers.id, customerMembers.organizationId)),
    )
    .where(eq(customerMembers.projectId, projectId));
  const memberCount = new Map<string, number>();
  const organizationsByPerson = new Map<string, CustomerSummary["organizations"]>();
  for (const membership of memberships) {
    memberCount.set(membership.organizationId, (memberCount.get(membership.organizationId) ?? 0) + 1);
    const role = membership.role.trim();
    if (!role) continue;
    const current = organizationsByPerson.get(membership.userId) ?? [];
    current.push({ id: membership.organizationId, name: membership.organizationName, role });
    organizationsByPerson.set(membership.userId, current);
  }

  const storedByCustomer = await storedGrantsByCustomer(projectId);
  return [...rows].map((row) => {
    const grants = combineGrants(project, storedByCustomer.get(row.customer_id) ?? [], linksByCustomer.get(row.customer_id) ?? []);
    const access = row.held_at ? [] : expandIncludes(project, resolveActiveEntitlements(project, grants));
    return {
      customerId: row.customer_id,
      kind: row.kind === "organization" ? "organization" : "user",
      name: row.name,
      email: row.email,
      entitlements: access.map((item) => item.id),
      memberCount: memberCount.get(row.customer_id) ?? 0,
      organizations: organizationsByPerson.get(row.customer_id) ?? [],
      purchases: count(row.purchases),
      revenueCents: count(row.revenue_cents),
      currency: currencyOf(row.currency_min, row.currency_max),
      firstSeen: row.first_seen,
      lastSeen: row.last_seen,
    };
  });
}

export async function listCustomerEvents(projectId: string, userId: string, limit = 40): Promise<RainmanEvent[]> {
  const rows = await database
    .select(eventColumns)
    .from(events)
    .where(and(eq(events.projectId, projectId), eq(events.customerId, userId)))
    .orderBy(desc(events.createdAt), desc(events.id))
    .limit(limit);
  return rows.map(mapEvent);
}

export async function addProjectEntitlement(
  projectId: string,
  input: {
    id: string;
    name: string;
    description: string;
    type: "boolean" | "number" | "enum";
    unit: string;
    options: string;
    aggregation: "max" | "sum";
    includes?: string[];
    scales?: boolean;
    seatAllowance: boolean;
  },
) {
  const project = await getProject(projectId);
  const entitlement = entitlementRecord(input, input.type === "number" ? input.aggregation : "max");
  if (project.entitlements.some((item) => item.id === entitlement.id)) {
    throw new Error("That entitlement already exists.");
  }
  await saveProject(projectId, {
    ...project,
    entitlements: [...project.entitlements, entitlement],
    ...seatEntitlementUpdate(project.seatEntitlementId, entitlement, input.seatAllowance),
  });
  return entitlement.id;
}

export async function updateProjectEntitlement(
  projectId: string,
  entitlementId: string,
  input: {
    name: string;
    description: string;
    type: "boolean" | "number" | "enum";
    unit: string;
    options: string;
    aggregation: "max" | "sum";
    includes?: string[];
    scales?: boolean;
    seatAllowance: boolean;
  },
) {
  const project = await getProject(projectId);
  if (!project.entitlements.some((item) => item.id === entitlementId)) {
    throw new Error("Unknown entitlement.");
  }
  const entitlement = entitlementRecord(
    { ...input, id: entitlementId },
    input.type === "number" ? input.aggregation : "max",
  );
  await saveProject(projectId, {
    ...project,
    entitlements: project.entitlements.map((item) => (item.id === entitlementId ? entitlement : item)),
    ...seatEntitlementUpdate(project.seatEntitlementId, entitlement, input.seatAllowance),
  });
}

function seatEntitlementUpdate(
  current: string | undefined,
  entitlement: { id: string; type: string },
  seatAllowance: boolean,
) {
  if (entitlement.type === "number" && seatAllowance) return { seatEntitlementId: entitlement.id };
  if (current === entitlement.id) return { seatEntitlementId: undefined };
  return {};
}

function entitlementRecord(
  input: {
    id: string;
    name: string;
    description: string;
    type: "boolean" | "number" | "enum";
    unit: string;
    options: string;
    includes?: string[];
    scales?: boolean;
  },
  aggregation: "max" | "sum" = "max",
): Entitlement {
  const id = slug(input.id);
  const name = input.name.trim();
  const description = input.description.trim();
  const unit = input.unit.trim();
  const options = input.options
    .split(",")
    .map((item) => item.trim())
    .filter(Boolean);
  if (!id || !name) throw new Error("An entitlement needs an id and a name.");
  if (input.type === "number" && !unit) throw new Error("A number needs a unit, such as seats.");
  if (input.type === "enum" && options.length === 0) {
    throw new Error("A choice needs at least one option.");
  }
  const includes = [...new Set((input.includes ?? []).map((item) => item.trim()).filter(Boolean))];
  return {
    id,
    name,
    ...(description ? { description } : {}),
    type: input.type,
    ...(input.type === "number" ? { unit } : {}),
    ...(input.type === "enum" ? { options } : {}),
    aggregation,
    includes,
    scales: input.type === "number" && Boolean(input.scales),
  };
}

export async function listEntitlementHolders(projectId: string, entitlementId: string) {
  const rows = await database
    .select({ id: customers.id, name: customers.name, email: customers.email })
    .from(customers)
    .where(eq(customers.projectId, projectId));
  const holders = [];
  for (const row of rows) {
    const grants = (await getEntitlementGrants(projectId, row.id)).filter(
      (grant) => grant.entitlementId === entitlementId,
    );
    if (grants.length === 0) continue;
    holders.push({ customerId: row.id, name: row.name, email: row.email, grants });
  }
  return holders;
}

export async function addProjectProduct(
  projectId: string,
  input: {
    name: string;
    description: string;
    entitlements: EntitlementAttachment[];
    plan?: boolean;
  },
) {
  const project = await getProject(projectId);
  const entitlements = knownGrants(project, input.entitlements);
  const name = input.name.trim();
  if (!name) throw new Error("A product needs a name.");
  const id = uniqueCatalogId(project, slug(name) === "paywall" ? "product" : slug(name));
  const description = input.description.trim();
  await saveProject(projectId, {
    ...project,
    products: [
      ...project.products,
      {
        id,
        name,
        ...(description ? { description } : {}),
        active: true,
        plan: Boolean(input.plan),
        entitlements,
        mappings: [],
        prices: [],
      },
    ],
  });
  return id;
}

export async function updateProjectProduct(
  projectId: string,
  productId: string,
  input: {
    name: string;
    description: string;
    entitlements: EntitlementAttachment[];
    active: boolean;
    plan?: boolean;
  },
) {
  const project = await getProject(projectId);
  const product = project.products.find((item) => item.id === productId);
  if (!product) throw new Error("Unknown product.");
  const name = input.name.trim();
  if (!name) throw new Error("A product needs a name.");
  const entitlements = knownGrants(project, input.entitlements);
  const description = input.description.trim();
  await saveProject(projectId, {
    ...project,
    products: project.products.map((item) =>
      item.id === productId
        ? {
            id: item.id,
            name,
            ...(description ? { description } : {}),
            active: input.active,
            plan: Boolean(input.plan),
            entitlements,
            mappings: item.mappings,
            prices: item.prices,
          }
        : item,
    ),
  });
}

function knownGrants(project: Project, grants: EntitlementAttachment[]) {
  if (grants.length === 0) throw new Error("Choose at least one entitlement.");
  for (const grant of grants) {
    if (!project.entitlements.some((item) => item.id === grant.entitlementId)) {
      throw new Error("Choose an entitlement this product grants.");
    }
  }
  return grants;
}

export async function addProductPrice(
  projectId: string,
  productId: string,
  input: PriceDraft,
) {
  const project = await getProject(projectId);
  const product = project.products.find((item) => item.id === productId);
  if (!product) throw new Error("Unknown product.");
  const base = slug(input.nickname || `${product.name} ${input.type === "recurring" ? input.interval : "one-time"}`);
  const id = uniqueCatalogId(project, base === "paywall" ? "price" : base);
  const price = priceRecord(id, input, []);
  await saveProject(projectId, {
    ...project,
    products: project.products.map((item) =>
      item.id === productId ? { ...item, prices: [...item.prices, price] } : item,
    ),
  });
  return id;
}

export async function updateProductPrice(
  projectId: string,
  productId: string,
  priceId: string,
  input: PriceDraft,
) {
  const project = await getProject(projectId);
  const product = project.products.find((item) => item.id === productId);
  if (!product?.prices.some((price) => price.id === priceId)) throw new Error("Unknown price.");
  const current = product.prices.find((price) => price.id === priceId);
  const price = priceRecord(priceId, input, current?.mappings ?? []);
  await saveProject(projectId, {
    ...project,
    products: project.products.map((item) =>
      item.id === productId
        ? { ...item, prices: item.prices.map((current) => (current.id === priceId ? price : current)) }
        : item,
    ),
  });
}

type PriceDraft = {
  nickname: string;
  active: boolean;
  amountCents: number;
  currency: string;
  type: "one_time" | "recurring";
  interval?: BillingInterval;
  trialDays?: number;
  quantity?: number;
  lookupKey: string;
  entitlements: EntitlementAttachment[] | null;
};

function priceRecord(id: string, input: PriceDraft, mappings: StoreMapping[]) {
  const nickname = input.nickname.trim();
  const lookupKey = input.lookupKey.trim();
  return {
    id,
    ...(nickname ? { nickname } : {}),
    active: input.active,
    amount: input.amountCents,
    currency: input.currency,
    ...(input.type === "recurring" && input.interval
      ? { type: "recurring" as const, interval: input.interval }
      : { type: "one_time" as const }),
    ...(input.trialDays ? { trial: { days: input.trialDays } } : {}),
    ...(input.quantity ? { quantity: input.quantity } : {}),
    ...(lookupKey ? { lookupKey } : {}),
    ...(input.entitlements ? { entitlements: input.entitlements, entitlementOverride: true } : { entitlementOverride: false }),
    mappings,
  };
}

export async function setStoreMapping(
  projectId: string,
  input: {
    productId: string;
    priceId: string;
    provider: string;
    kind: string;
    externalId: string;
    amount?: number | null;
    currency?: string | null;
  },
) {
  const project = await getProject(projectId);
  const product = project.products.find((item) => item.id === input.productId);
  if (!product) throw new Error("Unknown product.");
  const base = assertStoreMapping(input.provider, input.kind, input.priceId ? "price" : "product", input.externalId);
  if (input.priceId) {
    const current = product.prices.find((price) => price.id === input.priceId);
    if (!current) throw new Error("Unknown price.");
    const link = withTillAmount(base, input.amount, input.currency);
    await saveProject(projectId, {
      ...project,
      products: project.products.map((item) =>
        item.id === product.id
          ? {
              ...item,
              prices: item.prices.map((price) =>
                price.id === input.priceId ? { ...price, mappings: upsertMapping(price.mappings, link) } : price,
              ),
            }
          : item,
      ),
    });
    return;
  }
  await saveProject(projectId, {
    ...project,
    products: project.products.map((item) =>
      item.id === product.id ? { ...item, mappings: upsertMapping(item.mappings, base) } : item,
    ),
  });
}

export async function removeStoreMapping(
  projectId: string,
  input: { productId: string; priceId: string; provider: string; kind: string; externalId?: string },
) {
  const project = await getProject(projectId);
  const product = project.products.find((item) => item.id === input.productId);
  if (!product) throw new Error("Unknown product.");
  const externalId = input.externalId?.trim() ?? "";
  const drop = (mappings: StoreMapping[]) =>
    mappings.filter((link) => {
      if (link.provider !== input.provider || link.kind !== input.kind) return true;
      if (externalId && link.externalId !== externalId) return true;
      return false;
    });
  if (input.priceId) {
    await saveProject(projectId, {
      ...project,
      products: project.products.map((item) =>
        item.id === product.id
          ? {
              ...item,
              prices: item.prices.map((price) =>
                price.id === input.priceId ? { ...price, mappings: drop(price.mappings) } : price,
              ),
            }
          : item,
      ),
    });
    return;
  }
  await saveProject(projectId, {
    ...project,
    products: project.products.map((item) =>
      item.id === product.id ? { ...item, mappings: drop(item.mappings) } : item,
    ),
  });
}

export type StoreConnection = {
  provider: string;
  accountId: string;
  accountName: string;
  livemode: boolean;
  createdAt: string;
};

export async function listStoreConnections(projectId: string): Promise<StoreConnection[]> {
  const rows = await database
    .select({
      provider: storeConnections.provider,
      accountId: storeConnections.accountId,
      accountName: storeConnections.accountName,
      livemode: storeConnections.livemode,
      createdAt: storeConnections.createdAt,
    })
    .from(storeConnections)
    .where(eq(storeConnections.projectId, projectId))
    .orderBy(asc(storeConnections.provider));
  return rows.map((row) => ({
    provider: row.provider,
    accountId: row.accountId,
    accountName: row.accountName,
    livemode: row.livemode,
    createdAt: row.createdAt,
  }));
}

export async function getStoreConnection(projectId: string, provider: string): Promise<StoreConnection | null> {
  const [row] = await database
    .select({
      provider: storeConnections.provider,
      accountId: storeConnections.accountId,
      accountName: storeConnections.accountName,
      livemode: storeConnections.livemode,
      createdAt: storeConnections.createdAt,
    })
    .from(storeConnections)
    .where(and(eq(storeConnections.projectId, projectId), eq(storeConnections.provider, provider)))
    .limit(1);
  if (!row) return null;
  return {
    provider: row.provider,
    accountId: row.accountId,
    accountName: row.accountName,
    livemode: row.livemode,
    createdAt: row.createdAt,
  };
}

export async function storeSecret(projectId: string, provider: string) {
  const [row] = await database
    .select({ secret: storeConnections.secret })
    .from(storeConnections)
    .where(and(eq(storeConnections.projectId, projectId), eq(storeConnections.provider, provider)))
    .limit(1);
  return row?.secret ?? null;
}

export async function saveStoreConnection(
  projectId: string,
  input: {
    provider: string;
    accountId: string;
    accountName: string;
    livemode: boolean;
    secret: string;
  },
) {
  const now = new Date().toISOString();
  await database
    .insert(storeConnections)
    .values({
      projectId,
      provider: input.provider,
      accountId: input.accountId,
      accountName: input.accountName,
      livemode: input.livemode,
      secret: input.secret,
      createdAt: now,
    })
    .onConflictDoUpdate({
      target: [storeConnections.projectId, storeConnections.provider],
      set: {
        accountId: sql`excluded.account_id`,
        accountName: sql`excluded.account_name`,
        livemode: sql`excluded.livemode`,
        secret: sql`excluded.secret`,
      },
    });
}

export async function deleteStoreConnection(projectId: string, provider: string) {
  await database
    .delete(storeConnections)
    .where(and(eq(storeConnections.projectId, projectId), eq(storeConnections.provider, provider)));
}

export async function applyStripeImport(
  projectId: string,
  input: {
    stripeProductId: string;
    name: string;
    description: string;
    active: boolean;
    targetProductId: string;
    entitlementId: string;
    prices: Array<{
      stripePriceId: string;
      nickname: string;
      active: boolean;
      amount: number;
      currency: string;
      type: "one_time" | "recurring";
      interval: BillingInterval | null;
      lookupKey: string;
      trialDays: number | null;
      rainmanPriceId: string;
    }>;
  },
) {
  const project = await getProject(projectId);
  const taken = new Set([
    ...project.products.map((product) => product.id),
    ...project.products.flatMap((product) => product.prices.map((price) => price.id)),
  ]);
  const products = project.products.map((product) => ({
    ...product,
    mappings: [...product.mappings],
    prices: product.prices.map((price) => ({ ...price, mappings: [...price.mappings] })),
  }));
  const already = products.find((product) =>
    product.mappings.some(
      (link) => link.provider === "stripe" && link.kind === "product" && link.externalId === input.stripeProductId,
    ),
  );
  if (already && input.targetProductId && already.id !== input.targetProductId) {
    throw new Error(`${input.name} is already mapped to ${already.name}.`);
  }

  let product = already ?? (input.targetProductId ? products.find((item) => item.id === input.targetProductId) : undefined);
  if (input.targetProductId && !product) throw new Error("Unknown product.");
  if (!product) {
    if (!project.entitlements.some((item) => item.id === input.entitlementId)) {
      throw new Error("Choose an entitlement this product grants.");
    }
    const name = input.name.trim();
    if (!name) throw new Error("A product needs a name.");
    const description = input.description.trim();
    const id = nextCatalogId(taken, catalogBase(name));
    product = {
      id,
      name,
      ...(description ? { description } : {}),
      active: input.active,
      plan: false,
      entitlements: [{ entitlementId: input.entitlementId }],
      mappings: [],
      prices: [],
    };
    products.push(product);
  }

  const productLink = assertStoreMapping("stripe", "product", "product", input.stripeProductId);
  const ownedElsewhere = products.some(
    (item) =>
      item.id !== product.id &&
      item.mappings.some((link) => link.provider === "stripe" && link.kind === "product" && link.externalId === productLink.externalId),
  );
  if (ownedElsewhere) throw new Error("That Stripe product is already mapped.");
  product.mappings = upsertMapping(product.mappings, productLink);

  for (const offer of input.prices) {
    const link = {
      ...assertStoreMapping("stripe", "price", "price", offer.stripePriceId),
      amount: offer.amount,
      currency: offer.currency.toUpperCase(),
    };
    const owner = products
      .flatMap((item) => item.prices.map((price) => ({ productId: item.id, price })))
      .find((item) => item.price.mappings.some((entry) => entry.provider === "stripe" && entry.kind === "price" && entry.externalId === link.externalId));
    if (offer.rainmanPriceId) {
      const price = product.prices.find((item) => item.id === offer.rainmanPriceId);
      if (!price) throw new Error("Choose a price on this product.");
      if (owner && (owner.productId !== product.id || owner.price.id !== price.id)) {
        throw new Error(`${offer.stripePriceId} is already mapped.`);
      }
      price.mappings = upsertMapping(price.mappings, link);
      if (offer.lookupKey) price.lookupKey = offer.lookupKey;
      if (offer.trialDays) price.trial = { days: offer.trialDays };
      continue;
    }
    if (owner) {
      if (owner.productId !== product.id) throw new Error(`${offer.stripePriceId} is already mapped.`);
      continue;
    }
    const nickname = offer.nickname.trim();
    const id = nextCatalogId(taken, catalogBase(nickname || `${product.id}-${offer.interval ?? "one-time"}`));
    product.prices.push(
      priceRecord(
        id,
        {
          nickname,
          active: offer.active,
          amountCents: offer.amount,
          currency: offer.currency,
          type: offer.type,
          interval: offer.interval ?? undefined,
          ...(offer.trialDays ? { trialDays: offer.trialDays } : {}),
          lookupKey: offer.lookupKey,
          entitlements: null,
        },
        [link],
      ),
    );
  }

  await saveProject(projectId, { ...project, products });
  return product.id;
}

export async function syncStripePrices(
  projectId: string,
  updates: Array<{
    stripePriceId: string;
    active: boolean;
    amount: number;
    currency: string;
    type: "one_time" | "recurring";
    interval: BillingInterval | null;
  }>,
) {
  const project = await getProject(projectId);
  const byId = new Map(updates.map((update) => [update.stripePriceId, update]));
  let count = 0;
  const products = project.products.map((product) => ({
    ...product,
    prices: product.prices.map((price) => {
      let changed = false;
      const mappings = price.mappings.map((link) => {
        if (link.provider !== "stripe" || link.kind !== "price") return link;
        const update = byId.get(link.externalId);
        if (!update) return link;
        changed = true;
        count += 1;
        return { ...link, amount: update.amount, currency: update.currency.toUpperCase() };
      });
      return changed ? { ...price, mappings } : price;
    }),
  }));
  if (count > 0) await saveProject(projectId, { ...project, products });
  return count;
}

function catalogBase(name: string) {
  const value = name
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-|-$/g, "");
  if (/^[a-z]/.test(value)) return value;
  return value ? `p-${value}` : "product";
}

function nextCatalogId(taken: Set<string>, base: string) {
  let id = base;
  let suffix = 2;
  while (taken.has(id)) {
    id = `${base}-${suffix}`;
    suffix += 1;
  }
  taken.add(id);
  return id;
}

function withTillAmount(
  link: StoreMapping,
  amount?: number | null,
  currency?: string | null,
): StoreMapping {
  const code = currency?.trim().toUpperCase() ?? "";
  if (amount != null && amount >= 0 && code.length === 3) return { ...link, amount, currency: code };
  const bare = { ...link };
  delete bare.amount;
  delete bare.currency;
  return bare;
}

function upsertMapping(mappings: StoreMapping[], link: StoreMapping) {
  return [
    ...mappings.filter(
      (item) =>
        !(item.provider === link.provider && item.kind === link.kind && item.externalId === link.externalId),
    ),
    link,
  ];
}

function uniqueCatalogId(project: Project, base: string) {
  const taken = new Set([
    ...project.products.map((product) => product.id),
    ...project.products.flatMap((product) => product.prices.map((price) => price.id)),
  ]);
  let id = base || "product";
  let suffix = 2;
  while (taken.has(id)) {
    id = `${base}-${suffix}`;
    suffix += 1;
  }
  return id;
}

export async function getLatestPaywallVersion(projectId: string, paywallId: string) {
  const [row] = await database
    .select({ id: paywallVersions.id, version: paywallVersions.version })
    .from(paywallVersions)
    .where(and(eq(paywallVersions.projectId, projectId), eq(paywallVersions.paywallId, paywallId)))
    .orderBy(desc(paywallVersions.version))
    .limit(1);
  return row ?? null;
}

export async function ensurePaywallVersion(
  projectId: string,
  paywallId: string,
  html: string | undefined,
) {
  if (!html) return null;
  const [latest] = await database
    .select({ id: paywallVersions.id, version: paywallVersions.version, html: paywallVersions.html })
    .from(paywallVersions)
    .where(and(eq(paywallVersions.projectId, projectId), eq(paywallVersions.paywallId, paywallId)))
    .orderBy(desc(paywallVersions.version))
    .limit(1);
  if (latest?.html === html) return latest.id;
  const version = (latest?.version ?? 0) + 1;
  const id = `${projectId}:${paywallId}:${version}`;
  await database.insert(paywallVersions).values({
    id,
    projectId,
    paywallId,
    version,
    html,
    createdAt: new Date().toISOString(),
  });
  return id;
}

export async function createAssignment(input: {
  projectId: string;
  applicationId?: string | null;
  customerId: string;
  placementId: string;
  platform: string;
  decision: Decision;
}): Promise<Assignment> {
  const now = new Date().toISOString();
  const present = input.decision.type === "present" ? input.decision : null;
  const matched = input.decision.type === "skip" ? null : input.decision;
  const paywallVersionId = present
    ? await ensurePaywallVersion(input.projectId, present.paywall.id, present.paywall.html)
    : null;
  const assignment: Assignment = {
    id: randomUUID(),
    projectId: input.projectId,
    createdAt: now,
    customerId: input.customerId,
    placementId: input.placementId,
    platform: input.platform,
    outcome: input.decision.type,
    campaignId: matched?.campaignId ?? null,
    audienceId: matched?.audienceId ?? null,
    paywallId: present?.paywall.id ?? null,
    paywallVersionId,
    variantIndex: present?.variantIndex ?? null,
    priceIds: present?.paywall.priceIds ?? [],
    applicationId: input.applicationId ?? null,
    presentedAt: null,
    reason: input.decision.type === "skip" ? input.decision.reason : null,
  };
  await database.insert(assignments).values({
    id: assignment.id,
    projectId: assignment.projectId,
    applicationId: assignment.applicationId,
    createdAt: assignment.createdAt,
    customerId: assignment.customerId,
    placementId: assignment.placementId,
    platform: assignment.platform,
    outcome: assignment.outcome,
    campaignId: assignment.campaignId,
    audienceId: assignment.audienceId,
    paywallId: assignment.paywallId,
    paywallVersionId: assignment.paywallVersionId,
    variantIndex: assignment.variantIndex,
    priceIds: JSON.stringify(assignment.priceIds),
    presentedAt: assignment.presentedAt,
    reason: assignment.reason,
  });
  await insertEvent(assignment, { type: "placement_registered", createdAt: now });
  return assignment;
}

export async function latestPaywallAssignment(projectId: string, userId: string, placementId: string) {
  const [row] = await database
    .select({
      campaignId: assignments.campaignId,
      audienceId: assignments.audienceId,
      paywallId: assignments.paywallId,
    })
    .from(assignments)
    .where(
      and(
        eq(assignments.projectId, projectId),
        eq(assignments.customerId, userId),
        eq(assignments.placementId, placementId),
        eq(assignments.outcome, "present"),
        isNotNull(assignments.paywallId),
      ),
    )
    .orderBy(desc(assignments.createdAt))
    .limit(1);
  if (!row?.paywallId || !row.campaignId || !row.audienceId) return null;
  return { campaignId: row.campaignId, audienceId: row.audienceId, paywallId: row.paywallId };
}

export async function confirmImpression(assignmentId: string) {
  const assignment = await getAssignment(assignmentId);
  if (!assignment) return { ok: false as const, status: 404, error: "Unknown assignment." };
  if (assignment.outcome !== "present") {
    return { ok: false as const, status: 400, error: "This assignment did not present a paywall." };
  }
  if (assignment.presentedAt) return { ok: true as const, assignment, recorded: false };
  const presentedAt = new Date().toISOString();
  const updated = await database
    .update(assignments)
    .set({ presentedAt })
    .where(and(eq(assignments.id, assignmentId), isNull(assignments.presentedAt)))
    .returning({ id: assignments.id });
  if (updated.length !== 1) {
    const current = await getAssignment(assignmentId);
    return { ok: true as const, assignment: current ?? assignment, recorded: false };
  }
  const presented = { ...assignment, presentedAt };
  await insertEvent(presented, { type: "paywall_presented", createdAt: presentedAt });
  return { ok: true as const, assignment: presented, recorded: true };
}

export async function recordClientEvent(input: { type: ClientEventType; assignmentId: string; priceId?: string }) {
  if (input.type === "paywall_presented") return await confirmImpression(input.assignmentId);
  const impression = await confirmImpression(input.assignmentId);
  if (!impression.ok) return impression;
  const assignment = impression.assignment;
  if (input.type === "paywall_dismissed") {
    const existing = await findEvent(assignment.id, "paywall_dismissed");
    if (!existing) await insertEvent(assignment, { type: "paywall_dismissed" });
    return { ok: true as const, assignment };
  }
  const priceId = input.priceId?.trim() ?? "";
  if (!assignment.priceIds.includes(priceId)) {
    return { ok: false as const, status: 400, error: "That price is not on this paywall." };
  }
  const existing = await findEvent(assignment.id, "checkout_started", priceId);
  if (!existing) await insertEvent(assignment, { type: "checkout_started", priceId });
  return { ok: true as const, assignment };
}

export async function completePurchase(input: {
  assignmentId: string;
  priceId: string;
  transactionId?: string;
  store?: string | null;
  currency?: string | null;
  serverProjectId?: string | null;
  publishableProjectId?: string | null;
}) {
  const existing = await getAssignment(input.assignmentId);
  if (!existing) return { ok: false as const, status: 404, error: "Unknown assignment." };
  const authorized =
    input.serverProjectId === existing.projectId || input.publishableProjectId === existing.projectId;
  if (!authorized) return { ok: false as const, status: 401, error: "Unknown project key." };
  const impression = await confirmImpression(input.assignmentId);
  if (!impression.ok) return impression;
  const assignment = impression.assignment;
  const priceId = input.priceId.trim();
  if (!assignment.priceIds.includes(priceId)) {
    return { ok: false as const, status: 400, error: "That price is not on this paywall." };
  }
  if (!assignment.presentedAt) {
    return { ok: false as const, status: 400, error: "This paywall has no impression to attribute." };
  }
  const project = await getProject(assignment.projectId);
  const product = findPurchasable(project.products, priceId);
  if (!product) return { ok: false as const, status: 400, error: "Unknown price." };
  if (!product.active) return { ok: false as const, status: 400, error: "That price is inactive." };
  const transactionId = input.transactionId?.trim() ?? "";
  if (!transactionId) return { ok: false as const, status: 400, error: "A transaction id is required." };
  const namedStore = settlementProvider(input.store, project.providers);
  if (input.store?.trim() && !namedStore) return { ok: false as const, status: 400, error: "Unknown store." };
  const store = namedStore ?? deviceStore(assignment.platform === "ios" || assignment.platform === "android" ? assignment.platform : "web");
  if (!store) return { ok: false as const, status: 400, error: "Name the store that charged this purchase." };
  const clientReport = input.serverProjectId !== assignment.projectId;
  const verified = !clientReport;
  const charged = chargedAmount(project, priceId, store, input.currency);
  const trial = Boolean(product.trial);
  const granted = trial ? "trialing" : "active";
  const existingLink = await priceLinkForTransaction(assignment.projectId, transactionId);
  const currentAccess = async () => ({
    entitlements: await getEntitlements(assignment.projectId, assignment.customerId),
    access: await getActiveEntitlements(assignment.projectId, assignment.customerId),
  });
  if (existingLink && existingLink.customerId !== assignment.customerId) {
    return { ok: false as const, status: 409, error: "That transaction is already recorded." };
  }
  const purchasedAt = new Date().toISOString();
  if (!existingLink && !withinAttributionWindow(assignment.presentedAt, purchasedAt)) {
    return {
      ok: false as const,
      status: 400,
      error: "This purchase is outside the 7-day attribution window.",
    };
  }
  const periodEnds = accessEnd(purchasedAt, product);
  const beforePurchase = await getActiveEntitlements(assignment.projectId, assignment.customerId);
  return await change(async () => {
  let claimed: "inserted" | "replay" | "unverified";
  try {
    claimed = await claimPurchase({
      assignment,
      product,
      transactionId,
      store,
      charged,
      trial,
      granted,
      verified,
      purchasedAt,
      periodEnds,
    });
  } catch (error) {
    if (error instanceof PurchaseTaken || isUniqueConstraint(error)) {
      const owner = await priceLinkForTransaction(assignment.projectId, transactionId);
      if (!owner || owner.customerId === assignment.customerId) {
        const access = await currentAccess();
        return {
          ok: true as const,
          duplicate: true,
          trial,
          verified: owner ? owner.status !== "unverified" : verified,
          priceId,
          ...access,
        };
      }
      return { ok: false as const, status: 409, error: "That transaction is already recorded." };
    }
    throw error;
  }
  if (claimed === "replay") {
    const owner = await priceLinkForTransaction(assignment.projectId, transactionId);
    const access = await currentAccess();
    return {
      ok: true as const,
      duplicate: true,
      trial,
      verified: owner ? owner.status !== "unverified" : verified,
      priceId,
      ...access,
    };
  }
  if (claimed === "unverified") {
    const access = await currentAccess();
    return { ok: true as const, duplicate: false, trial, verified: false, priceId, ...access };
  }
  await noteAccessChange(assignment.projectId, assignment.customerId, beforePurchase);
  const access = await currentAccess();
  return { ok: true as const, duplicate: false, trial, verified: true, priceId, ...access };
  });
}

class PurchaseTaken extends Error {
  constructor() {
    super("That transaction is already recorded.");
    this.name = "PurchaseTaken";
  }
}

async function claimPurchase(input: {
  assignment: Assignment;
  product: { productId: string; id: string };
  transactionId: string;
  store: CustomerStore;
  charged: { amount: number; currency: string };
  trial: boolean;
  granted: SubscriptionStatus;
  verified: boolean;
  purchasedAt: string;
  periodEnds: string | null;
}): Promise<"inserted" | "replay" | "unverified"> {
  const lockKey = `purchase:${input.assignment.projectId}:${input.transactionId}`;
  let result: "inserted" | "replay" | "unverified" = "inserted";
  await database.transaction(async (tx) => {
    await lockTransaction(tx, lockKey);
    const link = await priceLinkForTransaction(input.assignment.projectId, input.transactionId);
    if (link && link.customerId !== input.assignment.customerId) throw new PurchaseTaken();
    if (link?.status === "unverified" && input.verified) {
      await promoteUnverifiedLink(link, input.granted, input.periodEnds);
    }
    if (link && link.status === "unverified" && !input.verified) {
      result = "replay";
      return;
    }
    const [event] = await recordedPurchase(input.assignment.projectId, input.transactionId);
    if (link) {
      if (event && event.customerId !== input.assignment.customerId) throw new PurchaseTaken();
      if (event) {
        result = "replay";
        return;
      }
      await insertEvent(input.assignment, {
        type: input.trial ? "trial_started" : "purchase_completed",
        priceId: input.product.id,
        amountCents: input.trial ? 0 : input.charged.amount,
        currency: input.charged.currency,
        transactionId: input.transactionId,
        createdAt: input.purchasedAt,
      });
      result = link.status === "unverified" ? "inserted" : "replay";
      return;
    }
    if (event && event.customerId !== input.assignment.customerId) throw new PurchaseTaken();
    if (event) {
      result = "replay";
      return;
    }
    await insertPriceLink({
      projectId: input.assignment.projectId,
      customerId: input.assignment.customerId,
      productId: input.product.productId,
      priceId: input.product.id,
      store: input.store,
      externalId: input.transactionId,
      startedAt: input.purchasedAt,
      endsAt: null,
      status: input.verified ? input.granted : "unverified",
      currentPeriodEnd: input.periodEnds,
    });
    if (!input.verified) {
      result = "unverified";
      return;
    }
    await insertEvent(input.assignment, {
      type: input.trial ? "trial_started" : "purchase_completed",
      priceId: input.product.id,
      amountCents: input.trial ? 0 : input.charged.amount,
      currency: input.charged.currency,
      transactionId: input.transactionId,
      createdAt: input.purchasedAt,
    });
    result = "inserted";
  });
  return result;
}

function recordedPurchase(projectId: string, transactionId: string) {
  return database
    .select({ customerId: events.customerId })
    .from(events)
    .where(and(eq(events.projectId, projectId), eq(events.transactionId, transactionId)))
    .limit(1);
}

async function priceLinkForTransaction(projectId: string, externalId: string) {
  const [row] = await database
    .select({
      id: customerPriceLinks.id,
      customerId: customerPriceLinks.customerId,
      status: customerPriceLinks.status,
      subscriptionId: customerPriceLinks.subscriptionId,
    })
    .from(customerPriceLinks)
    .where(and(eq(customerPriceLinks.projectId, projectId), eq(customerPriceLinks.externalId, externalId)))
    .limit(1);
  return row ?? null;
}

async function promoteUnverifiedLink(
  link: { id: string; subscriptionId: string | null },
  status: SubscriptionStatus,
  currentPeriodEnd: string | null,
) {
  await database
    .update(customerPriceLinks)
    .set({ status, currentPeriodEnd, endsAt: null })
    .where(eq(customerPriceLinks.id, link.id));
  if (!link.subscriptionId) return;
  await database
    .update(subscriptions)
    .set({ status, currentPeriodEnd, endsAt: null })
    .where(eq(subscriptions.id, link.subscriptionId));
}

const eventColumns = {
  id: events.id,
  createdAt: events.createdAt,
  type: events.type,
  placementId: events.placementId,
  paywallId: events.paywallId,
  campaignId: events.campaignId,
  audienceId: events.audienceId,
  priceId: events.priceId,
  customerId: events.customerId,
  platform: events.platform,
  assignmentId: events.assignmentId,
  paywallVersionId: events.paywallVersionId,
  amountCents: events.amountCents,
  currency: events.currency,
  transactionId: events.transactionId,
};

function mapEvent(row: {
  id: number;
  createdAt: string;
  type: string;
  placementId: string | null;
  paywallId: string | null;
  campaignId: string | null;
  audienceId: string | null;
  priceId: string | null;
  customerId: string | null;
  platform: string | null;
  assignmentId: string | null;
  paywallVersionId: string | null;
  amountCents: number | null;
  currency: string | null;
  transactionId: string | null;
}): RainmanEvent {
  return {
    id: row.id,
    createdAt: row.createdAt,
    type: row.type as EventType,
    placementId: row.placementId,
    paywallId: row.paywallId,
    campaignId: row.campaignId,
    audienceId: row.audienceId,
    priceId: row.priceId,
    customerId: row.customerId,
    platform: row.platform,
    assignmentId: row.assignmentId,
    paywallVersionId: row.paywallVersionId,
    amountCents: row.amountCents,
    currency: row.currency,
    transactionId: row.transactionId,
  };
}

export async function listEvents(projectId: string, limit = 12): Promise<RainmanEvent[]> {
  const rows = await database
    .select(eventColumns)
    .from(events)
    .where(eq(events.projectId, projectId))
    .orderBy(desc(events.createdAt), desc(events.id))
    .limit(limit);
  return rows.map(mapEvent);
}

export async function attributionStats(projectId: string, paywallIds: string[]): Promise<AttributionStats> {
  const shownRows = await database.execute<{
    users_shown: number | string;
    impressions: number | string;
  }>(sql`
    SELECT
      COUNT(DISTINCT CASE WHEN presented_at IS NOT NULL THEN customer_id END) AS users_shown,
      COUNT(CASE WHEN presented_at IS NOT NULL THEN 1 END) AS impressions
    FROM assignments
    WHERE outcome = 'present' AND project_id = ${projectId}
  `);
  const shown = shownRows[0];
  const shownByPaywall = await database.execute<{
    paywall_id: string;
    users_shown: number | string;
    impressions: number | string;
  }>(sql`
    SELECT paywall_id,
      COUNT(DISTINCT CASE WHEN presented_at IS NOT NULL THEN customer_id END) AS users_shown,
      COUNT(CASE WHEN presented_at IS NOT NULL THEN 1 END) AS impressions
    FROM assignments
    WHERE outcome = 'present' AND paywall_id IS NOT NULL AND project_id = ${projectId}
    GROUP BY paywall_id
  `);
  const converted = await convertedRow(projectId);
  const convertedByPaywall = await database.execute<{
    paywall_id: string;
    users_converted: number | string;
    purchases: number | string;
    revenue_cents: number | string;
    currency_min: string | null;
    currency_max: string | null;
  }>(sql`
    SELECT a.paywall_id,
      COUNT(DISTINCT a.customer_id) AS users_converted,
      COUNT(CASE WHEN e.type = 'purchase_completed' THEN 1 END) AS purchases,
      COALESCE(SUM(CASE WHEN e.type = 'purchase_completed' THEN e.amount_cents ELSE 0 END), 0) AS revenue_cents,
      MIN(CASE WHEN e.type = 'purchase_completed' THEN e.currency END) AS currency_min,
      MAX(CASE WHEN e.type = 'purchase_completed' THEN e.currency END) AS currency_max
    FROM events e
    JOIN assignments a ON a.id = e.assignment_id
    WHERE e.type IN ('purchase_completed', 'trial_started')
      AND a.presented_at IS NOT NULL
      AND a.paywall_id IS NOT NULL
      AND a.project_id = ${projectId}
      AND (EXTRACT(EPOCH FROM (e.created_at::timestamptz)) - EXTRACT(EPOCH FROM (a.presented_at::timestamptz))) * 1000 <= ${attributionWindowMs}
    GROUP BY a.paywall_id
  `);

  const shownMap = new Map([...shownByPaywall].map((row) => [row.paywall_id, row]));
  const convertedMap = new Map([...convertedByPaywall].map((row) => [row.paywall_id, row]));
  return {
    usersShown: count(shown?.users_shown),
    impressions: count(shown?.impressions),
    usersConverted: count(converted.users_converted),
    purchases: count(converted.purchases),
    revenueCents: count(converted.revenue_cents),
    currency: currencyOf(converted.currency_min, converted.currency_max),
    byPaywall: paywallIds.map((paywallId) => {
      const views = shownMap.get(paywallId);
      const sales = convertedMap.get(paywallId);
      return {
        paywallId,
        usersShown: count(views?.users_shown),
        impressions: count(views?.impressions),
        usersConverted: count(sales?.users_converted),
        purchases: count(sales?.purchases),
        revenueCents: count(sales?.revenue_cents),
        currency: sales ? currencyOf(sales.currency_min, sales.currency_max) : null,
      };
    }),
  };
}

export type CampaignStats = {
  campaignId: string;
  impressions: number;
  checkouts: number;
  trials: number;
  purchases: number;
  revenueCents: number;
  currency: string | null;
};

export async function campaignStats(projectId: string): Promise<CampaignStats[]> {
  const rows = await database.execute<{
    campaign_id: string;
    impressions: number | string;
    checkouts: number | string;
    trials: number | string;
    purchases: number | string;
    revenue_cents: number | string;
    currency_min: string | null;
    currency_max: string | null;
  }>(sql`
    SELECT campaign_id,
      COUNT(CASE WHEN type = 'paywall_presented' THEN 1 END) AS impressions,
      COUNT(CASE WHEN type = 'checkout_started' THEN 1 END) AS checkouts,
      COUNT(CASE WHEN type = 'trial_started' THEN 1 END) AS trials,
      COUNT(CASE WHEN type = 'purchase_completed' THEN 1 END) AS purchases,
      COALESCE(SUM(CASE WHEN type = 'purchase_completed' THEN amount_cents ELSE 0 END), 0) AS revenue_cents,
      MIN(CASE WHEN type = 'purchase_completed' THEN currency END) AS currency_min,
      MAX(CASE WHEN type = 'purchase_completed' THEN currency END) AS currency_max
    FROM events
    WHERE project_id = ${projectId} AND campaign_id IS NOT NULL
    GROUP BY campaign_id
  `);
  return [...rows].map((row) => ({
    campaignId: row.campaign_id,
    impressions: count(row.impressions),
    checkouts: count(row.checkouts),
    trials: count(row.trials),
    purchases: count(row.purchases),
    revenueCents: count(row.revenue_cents),
    currency: currencyOf(row.currency_min, row.currency_max),
  }));
}

export async function updatePaywallHtml(projectId: string, paywallId: string, html: string): Promise<Paywall> {
  const project = await getProject(projectId);
  const paywall = project.paywalls.find((item) => item.id === paywallId);
  if (!paywall) throw new Error(`Unknown paywall "${paywallId}".`);
  const next = { ...paywall, html };
  await saveProject(projectId, {
    ...project,
    paywalls: project.paywalls.map((item) => (item.id === paywallId ? next : item)),
  });
  await ensurePaywallVersion(projectId, paywallId, html);
  return next;
}

export async function createPaywall(projectId: string, name: string): Promise<Paywall> {
  const project = await getProject(projectId);
  const taken = new Set(project.paywalls.map((item) => item.id));
  let id = createPaywallId();
  while (taken.has(id)) id = createPaywallId();
  const priceId = purchasables(project.products)[0]?.id;
  const draft = definePaywall({
    id,
    name,
    platforms: ["web", "ios", "android"],
    priceIds: priceId ? [priceId] : [],
    tokens: defaultTokens,
    blocks: [
      { id: "headline", block: "headline", text: name, subtext: "Tell them what they unlock." },
      ...(priceId ? [{ id: "cta", block: "cta", label: "Continue", priceId }] : []),
      { id: "dismiss", block: "dismiss" },
    ],
  });
  const paywall = {
    ...draft,
    html: composePaywall(draft, {
      products: purchasables(project.products, { includeInactive: true }),
      entitlements: project.entitlements,
      registry: project.registry,
    }),
  };
  await saveProject(projectId, { ...project, paywalls: [...project.paywalls, paywall] });
  await ensurePaywallVersion(projectId, paywall.id, paywall.html);
  return paywall;
}

export async function savePlacement(projectId: string, input: { id: string; description: string }): Promise<Placement> {
  const project = await getProject(projectId);
  const placement = placementSchema.parse({
    id: input.id.trim(),
    description: input.description.trim(),
  });
  const exists = project.placements.some((item) => item.id === placement.id);
  await saveProject(projectId, {
    ...project,
    placements: exists
      ? project.placements.map((item) => (item.id === placement.id ? placement : item))
      : [...project.placements, placement],
  });
  return placement;
}

export async function removePlacement(projectId: string, placementId: string) {
  const project = await getProject(projectId);
  const id = placementId.trim();
  if (!project.placements.some((item) => item.id === id)) throw new Error(`Unknown placement "${id}".`);
  const used = project.campaigns.find((campaign) => campaign.placementIds.includes(id));
  if (used) throw new Error(`Remove "${id}" from ${used.name} before deleting it.`);
  await saveProject(projectId, {
    ...project,
    placements: project.placements.filter((item) => item.id !== id),
  });
}

export async function saveCampaign(projectId: string, input: Campaign): Promise<Campaign> {
  const project = await getProject(projectId);
  const campaign = campaignSchema.parse(input);
  for (const id of campaign.placementIds) {
    if (!project.placements.some((item) => item.id === id)) throw new Error(`Unknown placement "${id}".`);
  }
  const audienceIds = new Set<string>();
  for (const audience of campaign.audiences) {
    if (audienceIds.has(audience.id)) throw new Error(`Audience "${audience.id}" is listed twice.`);
    audienceIds.add(audience.id);
    for (const id of audience.paywallIds) {
      if (!project.paywalls.some((item) => item.id === id)) throw new Error(`Unknown paywall "${id}".`);
    }
    for (const entitlementId of entitlementIdsIn(audience.filter)) {
      if (!project.entitlements.some((item) => item.id === entitlementId)) {
        throw new Error(`Unknown entitlement "${entitlementId}".`);
      }
    }
  }
  const exists = project.campaigns.some((item) => item.id === campaign.id);
  await saveProject(projectId, {
    ...project,
    campaigns: exists
      ? project.campaigns.map((item) => (item.id === campaign.id ? campaign : item))
      : [...project.campaigns, campaign],
  });
  return campaign;
}

function entitlementIdsIn(filter: Filter): string[] {
  if (filter.type === "entitlement") return [filter.entitlementId];
  if (filter.type === "and" || filter.type === "or") return filter.filters.flatMap(entitlementIdsIn);
  if (filter.type === "not") return entitlementIdsIn(filter.filter);
  return [];
}

async function convertedRow(projectId: string) {
  const rows = await database.execute<{
    users_converted: number | string;
    purchases: number | string;
    revenue_cents: number | string;
    currency_min: string | null;
    currency_max: string | null;
  }>(sql`
    SELECT
      COUNT(DISTINCT a.customer_id) AS users_converted,
      COUNT(CASE WHEN e.type = 'purchase_completed' THEN 1 END) AS purchases,
      COALESCE(SUM(CASE WHEN e.type = 'purchase_completed' THEN e.amount_cents ELSE 0 END), 0) AS revenue_cents,
      MIN(CASE WHEN e.type = 'purchase_completed' THEN e.currency END) AS currency_min,
      MAX(CASE WHEN e.type = 'purchase_completed' THEN e.currency END) AS currency_max
    FROM events e
    JOIN assignments a ON a.id = e.assignment_id
    WHERE e.type IN ('purchase_completed', 'trial_started')
      AND a.presented_at IS NOT NULL
      AND a.project_id = ${projectId}
      AND (EXTRACT(EPOCH FROM (e.created_at::timestamptz)) - EXTRACT(EPOCH FROM (a.presented_at::timestamptz))) * 1000 <= ${attributionWindowMs}
  `);
  return (
    rows[0] ?? {
      users_converted: 0,
      purchases: 0,
      revenue_cents: 0,
      currency_min: null,
      currency_max: null,
    }
  );
}

function isUniqueConstraint(error: unknown) {
  if (typeof error !== "object" || error === null) return false;
  const candidate = error as { code?: unknown; errcode?: unknown; cause?: unknown };
  if (candidate.code === "23505" || candidate.errcode === 19 || candidate.errcode === 2067) return true;
  if (typeof candidate.cause !== "object" || candidate.cause === null) return false;
  const cause = candidate.cause as { code?: unknown; errcode?: unknown };
  return cause.code === "23505" || cause.errcode === 19 || cause.errcode === 2067;
}

function count(value: number | bigint | string | null | undefined) {
  return Number(value ?? 0);
}

function currencyOf(min: string | null, max: string | null) {
  if (!min || !max || min !== max) return null;
  return min;
}

async function getAssignment(id: string): Promise<Assignment | null> {
  const [row] = await database
    .select({
      id: assignments.id,
      projectId: assignments.projectId,
      applicationId: assignments.applicationId,
      createdAt: assignments.createdAt,
      customerId: assignments.customerId,
      placementId: assignments.placementId,
      platform: assignments.platform,
      outcome: assignments.outcome,
      campaignId: assignments.campaignId,
      audienceId: assignments.audienceId,
      paywallId: assignments.paywallId,
      paywallVersionId: assignments.paywallVersionId,
      variantIndex: assignments.variantIndex,
      priceIds: assignments.priceIds,
      presentedAt: assignments.presentedAt,
      reason: assignments.reason,
    })
    .from(assignments)
    .where(eq(assignments.id, id))
    .limit(1);
  if (!row) return null;
  return mapAssignment(row);
}

function mapAssignment(row: AssignmentRow): Assignment {
  const priceIds = JSON.parse(row.priceIds) as unknown;
  return {
    id: row.id,
    projectId: row.projectId as string,
    createdAt: row.createdAt,
    customerId: row.customerId,
    placementId: row.placementId,
    platform: row.platform,
    outcome: row.outcome as Assignment["outcome"],
    campaignId: row.campaignId,
    audienceId: row.audienceId,
    paywallId: row.paywallId,
    paywallVersionId: row.paywallVersionId,
    variantIndex: row.variantIndex,
    priceIds: Array.isArray(priceIds) ? priceIds.filter((item) => typeof item === "string") : [],
    applicationId: row.applicationId,
    presentedAt: row.presentedAt,
    reason: row.reason,
  };
}

async function findEvent(assignmentId: string, type: EventType, priceId?: string) {
  const where = priceId
    ? and(eq(events.assignmentId, assignmentId), eq(events.type, type), eq(events.priceId, priceId))
    : and(eq(events.assignmentId, assignmentId), eq(events.type, type));
  const [row] = await database.select({ id: events.id }).from(events).where(where).limit(1);
  return row;
}

async function recordVerifiedPurchase(
  projectId: string,
  customerId: string,
  subscriptionId: string,
  transactionId: string,
) {
  const [link] = await database
    .select({ priceId: customerPriceLinks.priceId })
    .from(customerPriceLinks)
    .where(eq(customerPriceLinks.subscriptionId, subscriptionId))
    .limit(1);
  if (!link) return;
  const project = await getProject(projectId);
  const product = findPurchasable(project.products, link.priceId);
  const [subscription] = await database
    .select({ store: subscriptions.store })
    .from(subscriptions)
    .where(eq(subscriptions.id, subscriptionId))
    .limit(1);
  const charged = chargedAmount(project, link.priceId, subscription?.store ?? "");
  const trial = Boolean(product?.trial);
  try {
    await database.transaction(async (tx) => {
      await tx.insert(events).values({
        createdAt: new Date().toISOString(),
        type: trial ? "trial_started" : "purchase_completed",
        priceId: link.priceId,
        customerId,
        amountCents: trial ? 0 : charged.amount,
        currency: charged.currency,
        transactionId,
        projectId,
      });
    });
  } catch (error) {
    if (!isUniqueConstraint(error)) throw error;
  }
}

async function insertEvent(
  assignment: Assignment,
  event: {
    type: EventType;
    priceId?: string | null;
    amountCents?: number | null;
    currency?: string | null;
    transactionId?: string | null;
    createdAt?: string;
  },
) {
  await database.insert(events).values({
    createdAt: event.createdAt ?? new Date().toISOString(),
    type: event.type,
    placementId: assignment.placementId,
    paywallId: assignment.paywallId,
    campaignId: assignment.campaignId,
    audienceId: assignment.audienceId,
    priceId: event.priceId ?? null,
    customerId: assignment.customerId,
    platform: assignment.platform,
    assignmentId: assignment.id,
    paywallVersionId: assignment.paywallVersionId,
    amountCents: event.amountCents ?? null,
    currency: event.currency ?? null,
    transactionId: event.transactionId ?? null,
    projectId: assignment.projectId,
  });
}

const platforms = new Set(["web", "ios", "android"]);

export type AppConfigInput = {
  urlScheme?: string;
  iapKeyId?: string;
  iapIssuerId?: string;
  iapKey?: string;
  iapKeyName?: string;
  ascKeyId?: string;
  ascIssuerId?: string;
  ascVendorNumber?: string;
  ascKey?: string;
  ascKeyName?: string;
  serviceAccount?: string;
  serviceAccountName?: string;
};

type ApplicationRow = {
  id: string;
  project_id: string;
  name: string;
  platform: string;
  identifier: string;
  public_key: string;
  created_at: string;
  config: string | null;
  registrations: number | string | null;
};

export async function listApplications(projectId: string): Promise<ApplicationRecord[]> {
  return (await applicationRows(projectId)).map(mapApplication);
}

export async function getApplication(projectId: string, applicationId: string): Promise<ApplicationDetail | null> {
  const row = (await applicationRows(projectId)).find((item) => item.id === applicationId);
  if (!row) return null;
  const config = readAppConfig(row.config);
  return {
    ...mapApplication(row),
    urlScheme: config.urlScheme ?? "",
    iapKeyId: config.iapKeyId ?? "",
    iapIssuerId: config.iapIssuerId ?? "",
    iapKeyName: config.iapKey ? (config.iapKeyName ?? "In-app purchase key") : null,
    ascKeyId: config.ascKeyId ?? "",
    ascIssuerId: config.ascIssuerId ?? "",
    ascVendorNumber: config.ascVendorNumber ?? "",
    ascKeyName: config.ascKey ? (config.ascKeyName ?? "App Store Connect API key") : null,
    serviceAccountName: config.serviceAccount
      ? (config.serviceAccountName ?? "Service account")
      : null,
  };
}

export async function createApplication(input: {
  projectId: string;
  name: string;
  platform: ApplicationRecord["platform"];
  identifier: string;
  config: AppConfigInput;
}) {
  const name = input.name.trim();
  const identifier = input.identifier.trim();
  if (!name || !identifier) throw new Error("Name and identifier are required.");
  if (!platforms.has(input.platform)) throw new Error("Choose a store.");
  const id = randomUUID();
  await database.insert(applications).values({
    id,
    projectId: input.projectId,
    name,
    platform: input.platform,
    identifier,
    publicKey: `rm_${randomUUID().replaceAll("-", "")}`,
    createdAt: new Date().toISOString(),
    config: JSON.stringify(input.config),
  });
  return id;
}

export async function updateApplication(input: {
  projectId: string;
  applicationId: string;
  name: string;
  identifier: string;
  config: AppConfigInput;
}) {
  const name = input.name.trim();
  const identifier = input.identifier.trim();
  if (!name || !identifier) throw new Error("Name and identifier are required.");
  const [existing] = await database
    .select({ config: applications.config })
    .from(applications)
    .where(and(eq(applications.id, input.applicationId), eq(applications.projectId, input.projectId)))
    .limit(1);
  if (!existing) throw new Error("Unknown application.");
  const previous = readAppConfig(existing.config);
  const config: AppConfigInput = {
    ...input.config,
    iapKey: input.config.iapKey ?? previous.iapKey,
    iapKeyName: input.config.iapKey ? input.config.iapKeyName : previous.iapKeyName,
    ascKey: input.config.ascKey ?? previous.ascKey,
    ascKeyName: input.config.ascKey ? input.config.ascKeyName : previous.ascKeyName,
    serviceAccount: input.config.serviceAccount ?? previous.serviceAccount,
    serviceAccountName: input.config.serviceAccount
      ? input.config.serviceAccountName
      : previous.serviceAccountName,
  };
  const updated = await database
    .update(applications)
    .set({ name, identifier, config: JSON.stringify(config) })
    .where(and(eq(applications.id, input.applicationId), eq(applications.projectId, input.projectId)))
    .returning({ id: applications.id });
  if (updated.length !== 1) throw new Error("Unknown application.");
}

async function applicationRows(projectId: string) {
  const rows = await database.execute<ApplicationRow>(sql`
    SELECT a.id, a.project_id, a.name, a.platform, a.identifier, a.public_key, a.created_at, a.config,
           COUNT(s.id) AS registrations
    FROM applications a
    LEFT JOIN assignments s ON s.application_id = a.id
    WHERE a.project_id = ${projectId}
    GROUP BY a.id, a.project_id, a.name, a.platform, a.identifier, a.public_key, a.created_at, a.config
    ORDER BY CASE a.platform WHEN 'ios' THEN 0 WHEN 'android' THEN 1 ELSE 2 END, a.name
  `);
  return [...rows];
}

function mapApplication(row: ApplicationRow): ApplicationRecord {
  if (!platforms.has(row.platform)) {
    throw new Error("Unknown application platform.");
  }
  const config = readAppConfig(row.config);
  const credentialsReady =
    row.platform === "ios"
      ? Boolean(config.iapKey && config.iapKeyId && config.iapIssuerId)
      : true;
  return {
    id: row.id,
    projectId: row.project_id,
    name: row.name,
    platform: row.platform as ApplicationRecord["platform"],
    identifier: row.identifier,
    publicKey: row.public_key,
    createdAt: row.created_at,
    registrations: count(row.registrations),
    credentialsReady,
  };
}

function readAppConfig(value: string | null): AppConfigInput {
  if (!value) return {};
  try {
    const parsed = JSON.parse(value) as AppConfigInput;
    return parsed && typeof parsed === "object" ? parsed : {};
  } catch {
    return {};
  }
}

export async function removeApplication(projectId: string, applicationId: string) {
  await database.update(assignments).set({ applicationId: null }).where(eq(assignments.applicationId, applicationId));
  await database
    .delete(applications)
    .where(and(eq(applications.id, applicationId), eq(applications.projectId, projectId)));
}

async function seedProjectApplications(projectId: string) {
  const [project] = await database
    .select({ name: projects.name, applicationsSeeded: projects.applicationsSeeded })
    .from(projects)
    .where(eq(projects.id, projectId))
    .limit(1);
  if (!project || project.applicationsSeeded) return;
  const base = slug(project.name);
  const now = new Date().toISOString();
  const apps = [
    { platform: "ios", name: `${project.name} iOS`, identifier: `com.${base}.ios` },
    { platform: "android", name: `${project.name} Android`, identifier: `com.${base}.android` },
    { platform: "web", name: `${project.name} Web`, identifier: base },
  ];
  for (const app of apps) {
    await database.insert(applications).values({
      id: randomUUID(),
      projectId,
      name: app.name,
      platform: app.platform,
      identifier: app.identifier,
      publicKey: `rm_${randomUUID().replaceAll("-", "")}`,
      createdAt: now,
    });
  }
  await database.update(projects).set({ applicationsSeeded: 1 }).where(eq(projects.id, projectId));
}

function projectRow(value: unknown) {
  if (!value || typeof value !== "object") return null;
  const row = value as {
    id: string;
    organizationId: string;
    slug: string;
    name: string;
    publicKey: string;
    createdAt: string;
    environment?: string;
  };
  if (typeof row.id !== "string") return null;
  return row;
}

function mapProject(row: {
  id: string;
  organizationId: string;
  slug: string;
  name: string;
  publicKey: string;
  createdAt: string;
  environment?: string | null;
}): ProjectRecord {
  return {
    id: row.id,
    organizationId: row.organizationId,
    slug: row.slug,
    name: row.name,
    publicKey: row.publicKey,
    createdAt: row.createdAt,
    environment: readProjectEnvironment(row.environment),
  };
}

export async function resolveCustomerId(projectId: string, userId: string) {
  const id = userId.trim();
  if (!id) return id;
  const [alias] = await database
    .select({ customerId: customerAliases.customerId })
    .from(customerAliases)
    .where(and(eq(customerAliases.projectId, projectId), eq(customerAliases.aliasId, id)))
    .limit(1);
  return alias?.customerId ?? id;
}

export async function identifyCustomer(projectId: string, userId: string, aliasId: string) {
  const canonical = await resolveCustomerId(projectId, userId);
  const alias = aliasId.trim();
  if (!canonical || !alias) throw new Error("Identify needs the account id and the previous id.");
  if (alias === canonical) return { customerId: canonical, aliasId: alias };
  const [existing] = await database
    .select({ customerId: customerAliases.customerId })
    .from(customerAliases)
    .where(and(eq(customerAliases.projectId, projectId), eq(customerAliases.aliasId, alias)))
    .limit(1);
  if (existing?.customerId === canonical) return { customerId: canonical, aliasId: alias };
  if (existing) throw new Error("That id already belongs to another account.");
  if ((await customerKind(projectId, alias)) === "organization" || (await customerKind(projectId, canonical)) === "organization") {
    throw new Error("Identify links a user to an account. Organizations stay on their own id.");
  }
  const before = await getActiveEntitlements(projectId, canonical);
  await rememberCustomer(projectId, canonical);
  const [aliasRow] = await database
    .select({
      email: customers.email,
      name: customers.name,
      phone: customers.phone,
      attributes: customers.attributes,
    })
    .from(customers)
    .where(and(eq(customers.projectId, projectId), eq(customers.id, alias)))
    .limit(1);
  await change(async () => {
  if (aliasRow) {
    const [canonicalRow] = await database
      .select({
        email: customers.email,
        name: customers.name,
        phone: customers.phone,
        attributes: customers.attributes,
      })
      .from(customers)
      .where(and(eq(customers.projectId, projectId), eq(customers.id, canonical)))
      .limit(1);
    await moveStoredGrants(projectId, alias, canonical);
    await database
      .update(customers)
      .set({
        email: canonicalRow?.email ?? aliasRow.email,
        name: canonicalRow?.name ?? aliasRow.name,
        phone: canonicalRow?.phone ?? aliasRow.phone,
        attributes: canonicalRow?.attributes && canonicalRow.attributes !== "{}" ? canonicalRow.attributes : aliasRow.attributes,
      })
      .where(and(eq(customers.projectId, projectId), eq(customers.id, canonical)));
    await database.delete(customers).where(and(eq(customers.projectId, projectId), eq(customers.id, alias)));
  }
  await moveStoredGrants(projectId, alias, canonical);
  await database
    .update(customerPriceLinks)
    .set({ customerId: canonical })
    .where(and(eq(customerPriceLinks.projectId, projectId), eq(customerPriceLinks.customerId, alias)));
  await database
    .update(subscriptions)
    .set({ customerId: canonical })
    .where(and(eq(subscriptions.projectId, projectId), eq(subscriptions.customerId, alias)));
  await database
    .update(customerHolds)
    .set({ customerId: canonical })
    .where(and(eq(customerHolds.projectId, projectId), eq(customerHolds.customerId, alias)));
  await moveStoreAccounts(projectId, alias, canonical);
  await database
    .update(events)
    .set({ customerId: canonical })
    .where(and(eq(events.projectId, projectId), eq(events.customerId, alias)));
  await database
    .update(assignments)
    .set({ customerId: canonical })
    .where(and(eq(assignments.projectId, projectId), eq(assignments.customerId, alias)));
  const memberships = await database
    .select({ organizationId: customerMembers.organizationId, role: customerMembers.role, createdAt: customerMembers.createdAt })
    .from(customerMembers)
    .where(and(eq(customerMembers.projectId, projectId), eq(customerMembers.userId, alias)));
  for (const membership of memberships) {
    await database
      .insert(customerMembers)
      .values({
        projectId,
        organizationId: membership.organizationId,
        userId: canonical,
        role: membership.role,
        createdAt: membership.createdAt,
      })
      .onConflictDoNothing();
  }
  await database
    .delete(customerMembers)
    .where(and(eq(customerMembers.projectId, projectId), eq(customerMembers.userId, alias)));
  await database
    .update(customerAliases)
    .set({ customerId: canonical })
    .where(and(eq(customerAliases.projectId, projectId), eq(customerAliases.customerId, alias)));
  await database.insert(customerAliases).values({
    projectId,
    aliasId: alias,
    customerId: canonical,
    createdAt: new Date().toISOString(),
  });
  await noteAccessChange(projectId, canonical, before);
  });
  return { customerId: canonical, aliasId: alias };
}

function parseRecovery(value: string | null | undefined): BillingRecovery | null {
  if (!value) return null;
  try {
    const parsed = JSON.parse(value) as {
      state?: unknown;
      access?: unknown;
      accessUntil?: unknown;
      attempts?: unknown;
      nextAttemptAt?: unknown;
      failedAt?: unknown;
      code?: unknown;
    };
    const state = billingRecoveryStates.find((item) => item === parsed.state);
    if (!state) return null;
    const attempts = typeof parsed.attempts === "number" && parsed.attempts >= 0 ? Math.floor(parsed.attempts) : 0;
    const access = billingAccessModes.find((item) => item === parsed.access) ?? (state === "exhausted" ? "stop" : "grace");
    return {
      state,
      access,
      accessUntil: access === "until" && typeof parsed.accessUntil === "string" ? parsed.accessUntil : null,
      attempts,
      nextAttemptAt: typeof parsed.nextAttemptAt === "string" ? parsed.nextAttemptAt : null,
      failedAt: typeof parsed.failedAt === "string" ? parsed.failedAt : null,
      code: typeof parsed.code === "string" && parsed.code.trim() ? parsed.code.trim() : null,
    };
  } catch {
    return null;
  }
}

function recoveryPayload(recovery: BillingRecovery | null) {
  return recovery ? JSON.stringify(recovery) : null;
}

function recoveryTime(value: string | null) {
  if (!value) return null;
  const time = Date.parse(value);
  if (!Number.isFinite(time)) throw new Error("The billing date must be a date.");
  return new Date(time).toISOString();
}

function nextRecovery(existing: BillingRecovery | null, incoming: BillingRecoveryInput, now: string): BillingRecovery | null {
  if (incoming.state === "current") return null;
  const attempts =
    typeof incoming.attempts === "number" && Number.isFinite(incoming.attempts)
      ? Math.max(0, Math.floor(incoming.attempts))
      : incoming.advanceAttempt
        ? (existing?.attempts ?? 0) + 1
        : (existing?.attempts ?? 0);
  const access = incoming.access ?? (incoming.state === "exhausted" ? "stop" : (existing?.access ?? "grace"));
  const accessUntil = access === "until" ? recoveryTime(incoming.accessUntil ?? existing?.accessUntil ?? null) : null;
  if (access === "until" && !accessUntil) throw new Error("The grace period needs an end.");
  return {
    state: incoming.state,
    access,
    accessUntil,
    attempts,
    nextAttemptAt:
      incoming.nextAttemptAt === undefined ? (existing?.nextAttemptAt ?? null) : recoveryTime(incoming.nextAttemptAt),
    failedAt: incoming.failedAt === undefined ? (existing?.failedAt ?? now) : recoveryTime(incoming.failedAt),
    code: incoming.code === undefined ? (existing?.code ?? null) : incoming.code?.trim() || null,
  };
}

function ensureRetrying(existing: BillingRecovery | null): BillingRecovery {
  if (existing?.state === "retrying" || existing?.state === "action_required") return existing;
  return {
    state: "retrying",
    access: "grace",
    accessUntil: null,
    attempts: existing?.attempts ?? 0,
    nextAttemptAt: existing?.nextAttemptAt ?? null,
    failedAt: existing?.failedAt ?? null,
    code: existing?.code ?? null,
  };
}

function settleBilling(
  existing: BillingRecovery | null,
  status: SubscriptionStatus,
  billing: BillingRecoveryInput | undefined,
  now: string,
): { status: SubscriptionStatus; recovery: BillingRecovery | null } {
  if (!billing) {
    if (status === "active" || status === "trialing") return { status, recovery: null };
    if (status === "past_due") return { status, recovery: ensureRetrying(existing) };
    return { status, recovery: existing };
  }
  const recovery = nextRecovery(existing, billing, now);
  if (billing.state === "current") return { status: statusAfterCurrentSignal(status), recovery: null };
  const open = status === "active" || status === "trialing" || status === "past_due";
  return { status: open ? "past_due" : status, recovery };
}

async function subscriptionRenews(projectId: string, subscriptionId: string) {
  const links = await database
    .select({
      priceId: customerPriceLinks.priceId,
      status: customerPriceLinks.status,
      endsAt: customerPriceLinks.endsAt,
    })
    .from(customerPriceLinks)
    .where(eq(customerPriceLinks.subscriptionId, subscriptionId));
  const project = await getProject(projectId);
  return links.some((link) => {
    if (link.status === "expired" || link.endsAt) return false;
    return findPurchasable(project.products, link.priceId)?.price.type === "recurring";
  });
}

export async function applyStoreSignal(
  projectId: string,
  input: {
    store: string;
    externalId: string;
    signal: string;
    accessUntil?: string | null;
    attempts?: number;
    nextAttemptAt?: string | null;
    code?: string | null;
    storeEventAt?: string;
    currentPeriodEnd?: string;
    cancelAtPeriodEnd?: boolean;
  },
) {
  const reconciliation = reconcileBilling(input);
  if (reconciliation.kind === "recovery") {
    return recordBillingRecovery(projectId, {
      store: input.store,
      externalId: input.externalId,
      ...(input.storeEventAt ? { storeEventAt: input.storeEventAt } : {}),
      ...(input.currentPeriodEnd ? { currentPeriodEnd: input.currentPeriodEnd } : {}),
      billing: reconciliation.billing,
    });
  }
  const store = input.store.trim();
  const externalId = input.externalId.trim();
  const [row] = await database
    .select({ customerId: subscriptions.customerId })
    .from(subscriptions)
    .where(and(eq(subscriptions.projectId, projectId), eq(subscriptions.store, store), eq(subscriptions.externalId, externalId)))
    .limit(1);
  if (!row) throw new Error(storeSubscriptionMissingMessage);
  return updateSubscriptionStatus(projectId, {
    customerId: row.customerId,
    store,
    externalId,
    status: reconciliation.status,
    ...(input.storeEventAt ? { storeEventAt: input.storeEventAt } : {}),
    ...(input.currentPeriodEnd ? { currentPeriodEnd: input.currentPeriodEnd } : {}),
    ...(input.cancelAtPeriodEnd === undefined ? {} : { cancelAtPeriodEnd: input.cancelAtPeriodEnd }),
  });
}

export async function recordBillingRecovery(
  projectId: string,
  input: {
    store: string;
    externalId: string;
    storeEventAt?: string;
    currentPeriodEnd?: string;
    billing: BillingRecoveryInput;
  },
) {
  const store = input.store.trim();
  const externalId = input.externalId.trim();
  if (!store || !externalId) throw new Error("A subscription needs a store and the store's subscription id.");
  const [row] = await database
    .select({
      id: subscriptions.id,
      customerId: subscriptions.customerId,
      status: subscriptions.status,
      currentPeriodEnd: subscriptions.currentPeriodEnd,
      storeEventAt: subscriptions.storeEventAt,
      recovery: subscriptions.recovery,
    })
    .from(subscriptions)
    .where(and(eq(subscriptions.projectId, projectId), eq(subscriptions.store, store), eq(subscriptions.externalId, externalId)))
    .limit(1);
  if (!row) throw new Error(storeSubscriptionMissingMessage);
  const eventAt = storeEventTimestamp(input.storeEventAt);
  if (storeEventIsStale(row.storeEventAt, eventAt)) throw new Error(storeEventStaleMessage);
  if (input.billing.state !== "current" && !(await subscriptionRenews(projectId, row.id))) {
    throw new Error(oneTimeBillingMessage);
  }
  const current = subscriptionStatuses.find((item) => item === row.status) ?? "active";
  const now = new Date().toISOString();
  const settled = settleBilling(parseRecovery(row.recovery), current, input.billing, now);
  const before = await getActiveEntitlements(projectId, row.customerId);
  const previous = await readSubscriptionSnapshot(row.id);
  const endsAt = settled.status === "expired" || settled.status === "refunded" ? now : null;
  let periodEnd = row.currentPeriodEnd;
  if (input.currentPeriodEnd) {
    const time = Date.parse(input.currentPeriodEnd);
    if (!Number.isFinite(time)) throw new Error("The period end must be a date.");
    periodEnd = new Date(time).toISOString();
  }
  await change(async () => {
    await database
      .update(subscriptions)
      .set({
        status: settled.status,
        currentPeriodEnd: periodEnd,
        endsAt,
        recovery: recoveryPayload(settled.recovery),
        ...(eventAt ? { storeEventAt: eventAt } : {}),
      })
      .where(eq(subscriptions.id, row.id));
    await noteSubscriptionStatus(projectId, row.id, row.status, settled.status, now);
    await database
      .update(customerPriceLinks)
      .set({ status: settled.status, currentPeriodEnd: periodEnd, endsAt })
      .where(eq(customerPriceLinks.subscriptionId, row.id));
    if (row.status === "unverified" && (settled.status === "active" || settled.status === "trialing")) {
      await recordVerifiedPurchase(projectId, row.customerId, row.id, externalId);
    }
    await noteAccessChange(projectId, row.customerId, before);
    await noteSubscriptionChange(projectId, row.customerId, previous, row.id);
  });
  return customerAccess(projectId, row.customerId);
}

export async function updateSubscriptionStatus(
  projectId: string,
  input: {
    customerId?: string;
    store?: string;
    storeCustomerId?: string;
    priceId?: string;
    externalId?: string;
    status: string;
    currentPeriodEnd?: string | null;
    cancelAtPeriodEnd?: boolean;
    storeEventAt?: string;
    billing?: BillingRecoveryInput;
  },
) {
  const status = subscriptionStatuses.find((item) => item === input.status);
  if (!status) throw new Error("Status must be trialing, active, past_due, paused, canceled, refunded, or expired.");
  let store = input.store;
  if (input.store?.trim()) {
    const project = await getProject(projectId);
    const named = settlementProvider(input.store, project.providers);
    if (!named) throw new Error("Unknown store.");
    store = named;
  }
  const customerId = await resolveSubscriptionCustomer(projectId, input);
  if (!customerId) throw new Error("A customer is required.");
  const before = await getActiveEntitlements(projectId, customerId);
  const externalId = input.externalId?.trim() ?? "";
  const priceId = input.priceId?.trim() ?? "";
  if (!externalId && !priceId) throw new Error("A price or a store subscription id is required.");
  const [link] = await database
    .select({
      id: customerPriceLinks.id,
      currentPeriodEnd: customerPriceLinks.currentPeriodEnd,
      subscriptionId: customerPriceLinks.subscriptionId,
    })
    .from(customerPriceLinks)
    .where(
      and(
        eq(customerPriceLinks.projectId, projectId),
        eq(customerPriceLinks.customerId, customerId),
        externalId ? eq(customerPriceLinks.externalId, externalId) : eq(customerPriceLinks.priceId, priceId),
      ),
    )
    .orderBy(desc(customerPriceLinks.startedAt))
    .limit(1);
  const subscription = link
    ? null
    : externalId
      ? await findSubscription(projectId, customerId, store, externalId)
      : null;
  if (!link && !subscription) throw new Error("That customer has no price link to update.");
  let periodEnd = link?.currentPeriodEnd ?? subscription?.currentPeriodEnd ?? null;
  if (input.currentPeriodEnd !== undefined) {
    if (input.currentPeriodEnd === null || input.currentPeriodEnd.trim() === "") periodEnd = null;
    else {
      const time = Date.parse(input.currentPeriodEnd);
      if (!Number.isFinite(time)) throw new Error("The period end must be a date.");
      periodEnd = new Date(time).toISOString();
    }
  }
  const now = new Date().toISOString();
  const subscriptionId = link?.subscriptionId ?? subscription?.id ?? null;
  const eventAt = storeEventTimestamp(input.storeEventAt);
  if (!subscriptionId) throw new Error("That price is not on a subscription.");
  const [stored] = await database
    .select({
      storeEventAt: subscriptions.storeEventAt,
      recovery: subscriptions.recovery,
      status: subscriptions.status,
      externalId: subscriptions.externalId,
    })
    .from(subscriptions)
    .where(eq(subscriptions.id, subscriptionId))
    .limit(1);
  if (storeEventIsStale(stored?.storeEventAt, eventAt)) throw new Error(storeEventStaleMessage);
  const settled = settleBilling(parseRecovery(stored?.recovery), status, input.billing, now);
  const previous = await readSubscriptionSnapshot(subscriptionId);
  await change(async () => {
    await database
      .update(subscriptions)
      .set({
        status: settled.status,
        currentPeriodEnd: periodEnd,
        endsAt: settled.status === "expired" || settled.status === "refunded" ? now : null,
        recovery: recoveryPayload(settled.recovery),
        ...(input.cancelAtPeriodEnd === undefined ? {} : { cancelAtPeriodEnd: input.cancelAtPeriodEnd }),
        ...(eventAt ? { storeEventAt: eventAt } : {}),
      })
      .where(eq(subscriptions.id, subscriptionId));
    await noteSubscriptionStatus(projectId, subscriptionId, stored?.status ?? null, settled.status, now);
    await database
      .update(customerPriceLinks)
      .set({
        status: settled.status,
        currentPeriodEnd: periodEnd,
        endsAt: settled.status === "expired" || settled.status === "refunded" ? now : null,
      })
      .where(eq(customerPriceLinks.subscriptionId, subscriptionId));
    if (
      stored?.status === "unverified" &&
      (settled.status === "active" || settled.status === "trialing") &&
      stored.externalId
    ) {
      await recordVerifiedPurchase(projectId, customerId, subscriptionId, stored.externalId);
    }
    await noteAccessChange(projectId, customerId, before);
    await noteSubscriptionChange(projectId, customerId, previous, subscriptionId);
  });
  return customerAccess(projectId, customerId);
}

function parseStoredValue(value: unknown): number | string | null {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value !== "string" || !value) return null;
  try {
    const parsed = JSON.parse(value) as unknown;
    if (typeof parsed === "number" && Number.isFinite(parsed)) return parsed;
    if (typeof parsed === "string" && parsed) return parsed;
    if (parsed === null) return null;
  } catch {
    return null;
  }
  return null;
}

function encodeGrantValue(value: number | string | null) {
  if (value == null) return null;
  return JSON.stringify(value);
}

function mapGrantRow(row: {
  id: string;
  entitlementId: string;
  source: string;
  priceId: string | null;
  subscriptionId: string | null;
  value: string | null;
  startsAt: string | null;
  expiresAt: string | null;
  reason: string | null;
  actor: string | null;
  idempotencyKey: string | null;
  revokedAt: string | null;
  revokedBy: string | null;
}): EntitlementGrant {
  return {
    id: row.id,
    entitlementId: row.entitlementId,
    source: row.source,
    priceId: row.priceId,
    subscriptionId: row.subscriptionId,
    value: parseStoredValue(row.value),
    startsAt: row.startsAt,
    expiresAt: row.expiresAt,
    reason: row.reason,
    actor: row.actor,
    idempotencyKey: row.idempotencyKey,
    revokedAt: row.revokedAt,
    revokedBy: row.revokedBy,
  };
}

async function readStoredGrants(projectId: string, userId: string): Promise<EntitlementGrant[]> {
  const rows = await database
    .select({
      id: entitlementGrants.id,
      entitlementId: entitlementGrants.entitlementId,
      source: entitlementGrants.source,
      priceId: entitlementGrants.priceId,
      subscriptionId: entitlementGrants.subscriptionId,
      value: entitlementGrants.value,
      startsAt: entitlementGrants.startsAt,
      expiresAt: entitlementGrants.expiresAt,
      reason: entitlementGrants.reason,
      actor: entitlementGrants.actor,
      idempotencyKey: entitlementGrants.idempotencyKey,
      revokedAt: entitlementGrants.revokedAt,
      revokedBy: entitlementGrants.revokedBy,
    })
    .from(entitlementGrants)
    .where(and(eq(entitlementGrants.projectId, projectId), eq(entitlementGrants.customerId, userId)));
  return rows.map(mapGrantRow);
}

async function storedGrantsByCustomer(projectId: string) {
  const rows = await database
    .select({
      customerId: entitlementGrants.customerId,
      id: entitlementGrants.id,
      entitlementId: entitlementGrants.entitlementId,
      source: entitlementGrants.source,
      priceId: entitlementGrants.priceId,
      subscriptionId: entitlementGrants.subscriptionId,
      value: entitlementGrants.value,
      startsAt: entitlementGrants.startsAt,
      expiresAt: entitlementGrants.expiresAt,
      reason: entitlementGrants.reason,
      actor: entitlementGrants.actor,
      idempotencyKey: entitlementGrants.idempotencyKey,
      revokedAt: entitlementGrants.revokedAt,
      revokedBy: entitlementGrants.revokedBy,
    })
    .from(entitlementGrants)
    .where(eq(entitlementGrants.projectId, projectId));
  const grouped = new Map<string, EntitlementGrant[]>();
  for (const row of rows) {
    const current = grouped.get(row.customerId) ?? [];
    current.push(mapGrantRow(row));
    grouped.set(row.customerId, current);
  }
  return grouped;
}

async function insertGrantRow(
  projectId: string,
  customerId: string,
  grant: Omit<EntitlementGrant, "id">,
) {
  const id = randomUUID();
  await database.insert(entitlementGrants).values({
    id,
    projectId,
    customerId,
    entitlementId: grant.entitlementId,
    source: grant.source,
    priceId: grant.priceId,
    subscriptionId: grant.subscriptionId,
    value: encodeGrantValue(grant.value),
    startsAt: grant.startsAt,
    expiresAt: grant.expiresAt,
    reason: grant.reason,
    actor: grant.actor,
    idempotencyKey: grant.idempotencyKey,
    createdAt: new Date().toISOString(),
  });
  return id;
}

async function findGrantByKey(projectId: string, idempotencyKey: string) {
  const [row] = await database
    .select({ id: entitlementGrants.id, customerId: entitlementGrants.customerId })
    .from(entitlementGrants)
    .where(and(eq(entitlementGrants.projectId, projectId), eq(entitlementGrants.idempotencyKey, idempotencyKey)))
    .limit(1);
  return row ?? null;
}

async function moveStoredGrants(projectId: string, fromId: string, toId: string) {
  await database
    .update(entitlementGrants)
    .set({ customerId: toId })
    .where(and(eq(entitlementGrants.projectId, projectId), eq(entitlementGrants.customerId, fromId)));
}

async function noteSubscriptionStatus(
  projectId: string,
  subscriptionId: string,
  previous: string | null,
  next: string,
  at: string,
) {
  if (previous === next) return;
  const [prior] = await database
    .select({ id: subscriptionStatusEvents.id })
    .from(subscriptionStatusEvents)
    .where(eq(subscriptionStatusEvents.subscriptionId, subscriptionId))
    .limit(1);
  if (!prior && previous) {
    const [subscription] = await database
      .select({ startedAt: subscriptions.startedAt })
      .from(subscriptions)
      .where(eq(subscriptions.id, subscriptionId))
      .limit(1);
    await database.insert(subscriptionStatusEvents).values({
      id: randomUUID(),
      projectId,
      subscriptionId,
      status: previous,
      at: subscription?.startedAt ?? at,
    });
  }
  await database.insert(subscriptionStatusEvents).values({
    id: randomUUID(),
    projectId,
    subscriptionId,
    status: next,
    at,
  });
}

async function ensureSubscription(input: {
  projectId: string;
  customerId: string;
  store: string;
  externalId: string;
  status: SubscriptionStatus;
  currentPeriodEnd: string | null;
  startedAt: string;
  endsAt: string | null;
}) {
  const where = and(
    eq(subscriptions.projectId, input.projectId),
    eq(subscriptions.store, input.store),
    eq(subscriptions.externalId, input.externalId),
  );
  const [existing] = await database.select({ id: subscriptions.id }).from(subscriptions).where(where).limit(1);
  if (existing) return existing.id;
  const id = randomUUID();
  await database
    .insert(subscriptions)
    .values({
      id,
      projectId: input.projectId,
      customerId: input.customerId,
      store: input.store,
      externalId: input.externalId,
      status: input.status,
      cancelAtPeriodEnd: false,
      startedAt: input.startedAt,
      endsAt: input.endsAt,
      currentPeriodEnd: input.currentPeriodEnd,
      createdAt: input.startedAt,
    })
    .onConflictDoNothing();
  const [row] = await database.select({ id: subscriptions.id }).from(subscriptions).where(where).limit(1);
  const storedId = row?.id ?? id;
  if (storedId === id) await noteSubscriptionStatus(input.projectId, id, null, input.status, input.startedAt);
  return storedId;
}

async function listCustomerSubscriptions(
  projectId: string,
  userId: string,
  history = false,
): Promise<CustomerSubscription[]> {
  const rows = await database
    .select({
      id: subscriptions.id,
      store: subscriptions.store,
      externalId: subscriptions.externalId,
      status: subscriptions.status,
      cancelAtPeriodEnd: subscriptions.cancelAtPeriodEnd,
      pendingItems: subscriptions.pendingItems,
      recovery: subscriptions.recovery,
      startedAt: subscriptions.startedAt,
      endsAt: subscriptions.endsAt,
      currentPeriodEnd: subscriptions.currentPeriodEnd,
    })
    .from(subscriptions)
    .where(and(eq(subscriptions.projectId, projectId), eq(subscriptions.customerId, userId)))
    .orderBy(desc(subscriptions.startedAt));
  const ids = rows.map((row) => row.id);
  const changes = history && ids.length > 0 ? await listSubscriptionStatuses(ids) : new Map<string, SubscriptionStatusChange[]>();
  return rows.flatMap((row) => {
    const status = subscriptionStatuses.find((item) => item === row.status);
    if (!status) return [];
    return [
      {
        id: row.id,
        store: row.store,
        externalId: row.externalId,
        status,
        cancelAtPeriodEnd: row.cancelAtPeriodEnd,
        pendingItems: parsePendingItems(row.pendingItems),
        recovery: parseRecovery(row.recovery),
        startedAt: row.startedAt,
        endsAt: row.endsAt,
        currentPeriodEnd: row.currentPeriodEnd,
        statusHistory: changes.get(row.id) ?? [],
      },
    ];
  });
}

async function listSubscriptionStatuses(subscriptionIds: string[]) {
  const rows = await database
    .select({
      subscriptionId: subscriptionStatusEvents.subscriptionId,
      status: subscriptionStatusEvents.status,
      at: subscriptionStatusEvents.at,
    })
    .from(subscriptionStatusEvents)
    .where(inArray(subscriptionStatusEvents.subscriptionId, subscriptionIds))
    .orderBy(asc(subscriptionStatusEvents.at));
  const changes = new Map<string, SubscriptionStatusChange[]>();
  for (const row of rows) {
    const status = subscriptionStatuses.find((item) => item === row.status);
    if (!status) continue;
    const list = changes.get(row.subscriptionId) ?? [];
    list.push({ status, at: row.at });
    changes.set(row.subscriptionId, list);
  }
  return changes;
}

async function listCustomerHolds(projectId: string, userId: string): Promise<CustomerHold[]> {
  const rows = await database
    .select({
      reason: customerHolds.reason,
      heldAt: customerHolds.heldAt,
      releasedAt: customerHolds.releasedAt,
    })
    .from(customerHolds)
    .where(and(eq(customerHolds.projectId, projectId), eq(customerHolds.customerId, userId)))
    .orderBy(desc(customerHolds.heldAt));
  return rows;
}

async function listStoreAccounts(projectId: string, userId: string): Promise<CustomerStoreAccount[]> {
  const rows = await database
    .select({ store: customerStoreAccounts.store, externalId: customerStoreAccounts.externalId })
    .from(customerStoreAccounts)
    .where(and(eq(customerStoreAccounts.projectId, projectId), eq(customerStoreAccounts.customerId, userId)));
  return rows;
}

async function customerIdForStore(projectId: string, store: string, externalId: string) {
  const [row] = await database
    .select({ customerId: customerStoreAccounts.customerId })
    .from(customerStoreAccounts)
    .where(
      and(
        eq(customerStoreAccounts.projectId, projectId),
        eq(customerStoreAccounts.store, store),
        eq(customerStoreAccounts.externalId, externalId),
      ),
    )
    .limit(1);
  return row?.customerId ?? null;
}

async function saveStoreAccount(projectId: string, customerId: string, store: string, externalId: string) {
  const owner = await customerIdForStore(projectId, store, externalId);
  if (owner && owner !== customerId) throw new Error(storeCustomerTakenMessage);
  await database
    .insert(customerStoreAccounts)
    .values({ projectId, customerId, store, externalId, createdAt: new Date().toISOString() })
    .onConflictDoUpdate({
      target: [customerStoreAccounts.projectId, customerStoreAccounts.customerId, customerStoreAccounts.store],
      set: { externalId },
    });
}

async function moveStoreAccounts(projectId: string, fromId: string, toId: string) {
  const rows = await database
    .select({ store: customerStoreAccounts.store, externalId: customerStoreAccounts.externalId })
    .from(customerStoreAccounts)
    .where(and(eq(customerStoreAccounts.projectId, projectId), eq(customerStoreAccounts.customerId, fromId)));
  for (const row of rows) {
    const owner = await customerIdForStore(projectId, row.store, row.externalId);
    if (owner && owner !== fromId && owner !== toId) {
      throw new Error(storeCustomerTakenMessage);
    }
  }
  await database
    .delete(customerStoreAccounts)
    .where(and(eq(customerStoreAccounts.projectId, projectId), eq(customerStoreAccounts.customerId, fromId)));
  for (const row of rows) {
    await saveStoreAccount(projectId, toId, row.store, row.externalId);
  }
}

async function findSubscription(projectId: string, customerId: string, store: string | undefined, externalId: string) {
  const filters = [
    eq(subscriptions.projectId, projectId),
    eq(subscriptions.customerId, customerId),
    eq(subscriptions.externalId, externalId),
  ];
  if (store?.trim()) filters.push(eq(subscriptions.store, store.trim()));
  const [row] = await database
    .select({ id: subscriptions.id, currentPeriodEnd: subscriptions.currentPeriodEnd })
    .from(subscriptions)
    .where(and(...filters))
    .limit(1);
  return row ?? null;
}

async function resolveSubscriptionCustomer(
  projectId: string,
  input: { customerId?: string; store?: string; storeCustomerId?: string },
) {
  const requested = input.customerId?.trim() ?? "";
  if (requested) return await resolveCustomerId(projectId, requested);
  const store = input.store?.trim() ?? "";
  const externalId = input.storeCustomerId?.trim() ?? "";
  if (!store || !externalId) return "";
  return (await customerIdForStore(projectId, store, externalId)) ?? "";
}

function parsePendingItems(value: string | null): PendingSubscriptionItem[] {
  if (!value) return [];
  try {
    const parsed = JSON.parse(value) as unknown;
    if (!Array.isArray(parsed)) return [];
    return parsed.flatMap((item) => {
      if (!item || typeof item !== "object") return [];
      const record = item as { priceId?: unknown; quantity?: unknown };
      const priceId = typeof record.priceId === "string" ? record.priceId : "";
      const quantity = typeof record.quantity === "number" ? record.quantity : 1;
      if (!priceId || !Number.isInteger(quantity) || quantity <= 0) return [];
      return [{ priceId, quantity }];
    });
  } catch {
    return [];
  }
}

function pendingItemsPayload(items: PendingSubscriptionItem[]) {
  return items.length > 0 ? JSON.stringify(items) : null;
}

async function customerIsHeld(projectId: string, customerId: string) {
  if (!customerId) return false;
  const [row] = await database
    .select({ heldAt: customers.heldAt })
    .from(customers)
    .where(and(eq(customers.projectId, projectId), eq(customers.id, customerId)))
    .limit(1);
  return Boolean(row?.heldAt);
}

async function customerLinks(projectId: string, customerId: string): Promise<CustomerPriceLink[]> {
  const rows = await database
    .select({
      id: customerPriceLinks.id,
      productId: customerPriceLinks.productId,
      priceId: customerPriceLinks.priceId,
      store: customerPriceLinks.store,
      externalId: customerPriceLinks.externalId,
      startedAt: customerPriceLinks.startedAt,
      endsAt: customerPriceLinks.endsAt,
      status: customerPriceLinks.status,
      currentPeriodEnd: customerPriceLinks.currentPeriodEnd,
      subscriptionId: customerPriceLinks.subscriptionId,
      quantity: customerPriceLinks.quantity,
      entitlements: customerPriceLinks.entitlements,
      recovery: subscriptions.recovery,
      subscriptionStatus: subscriptions.status,
      subscriptionPeriodEnd: subscriptions.currentPeriodEnd,
      subscriptionEndsAt: subscriptions.endsAt,
    })
    .from(customerPriceLinks)
    .leftJoin(subscriptions, eq(customerPriceLinks.subscriptionId, subscriptions.id))
    .where(and(eq(customerPriceLinks.projectId, projectId), eq(customerPriceLinks.customerId, customerId)));
  return rows.map(mapPriceLink);
}

async function resolvedAccess(projectId: string, customerId: string) {
  if (await customerIsHeld(projectId, customerId)) return [];
  const project = await getProject(projectId);
  const grants = combineGrants(
    project,
    await readStoredGrants(projectId, customerId),
    await customerLinks(projectId, customerId),
  );
  return expandIncludes(project, resolveActiveEntitlements(project, grants));
}

function advancePeriod(from: string, interval: BillingInterval) {
  const cursor = new Date(from);
  const now = Date.now();
  const months = interval === "year" ? 12 : interval === "quarter" ? 3 : 1;
  for (let step = 0; step < 2400 && cursor.getTime() <= now; step += 1) {
    cursor.setUTCMonth(cursor.getUTCMonth() + months);
  }
  return cursor.toISOString();
}

async function promotePending(
  projectId: string,
  project: Project,
  row: {
    id: string;
    customerId: string;
    store: string;
    externalId: string;
    status: string;
    currentPeriodEnd: string;
  },
  pending: PendingSubscriptionItem[],
) {
  const previous = await readSubscriptionSnapshot(row.id);
  const now = new Date().toISOString();
  const recurring = pending
    .map((item) => findPurchasable(project.products, item.priceId))
    .find((item) => item?.price.type === "recurring");
  const periodEnd =
    recurring?.price.type === "recurring" ? advancePeriod(row.currentPeriodEnd, recurring.price.interval) : null;
  const priceIds = new Set(pending.map((item) => item.priceId));
  const links = await database
    .select({ id: customerPriceLinks.id, priceId: customerPriceLinks.priceId })
    .from(customerPriceLinks)
    .where(eq(customerPriceLinks.subscriptionId, row.id));
  for (const link of links) {
    if (priceIds.has(link.priceId)) continue;
    await database
      .update(customerPriceLinks)
      .set({ status: "expired", endsAt: now })
      .where(eq(customerPriceLinks.id, link.id));
  }
  for (const item of pending) {
    const purchasable = findPurchasable(project.products, item.priceId);
    if (!purchasable) continue;
    const existing = links.find((link) => link.priceId === item.priceId);
    if (existing) {
      await database
        .update(customerPriceLinks)
        .set({ quantity: item.quantity, status: "active", endsAt: null, currentPeriodEnd: periodEnd })
        .where(eq(customerPriceLinks.id, existing.id));
    } else {
      await insertPriceLink({
        projectId,
        customerId: row.customerId,
        productId: purchasable.productId,
        priceId: purchasable.id,
        store: row.store,
        externalId: `${row.externalId}:${purchasable.id}`,
        subscriptionExternalId: row.externalId,
        startedAt: now,
        endsAt: null,
        status: "active",
        currentPeriodEnd: periodEnd,
        quantity: item.quantity,
      });
    }
  }
  await database
    .update(subscriptions)
    .set({ pendingItems: null, currentPeriodEnd: periodEnd, status: "active", endsAt: null })
    .where(eq(subscriptions.id, row.id));
  await noteSubscriptionStatus(projectId, row.id, row.status, "active", now);
  await noteSubscriptionChange(projectId, row.customerId, previous, row.id);
}

async function applyDueSchedules(projectId: string, customerId: string, emit = true) {
  if (!customerId) return;
  const now = Date.now();
  const rows = await database
    .select({
      id: subscriptions.id,
      customerId: subscriptions.customerId,
      store: subscriptions.store,
      externalId: subscriptions.externalId,
      status: subscriptions.status,
      currentPeriodEnd: subscriptions.currentPeriodEnd,
      pendingItems: subscriptions.pendingItems,
    })
    .from(subscriptions)
    .where(and(eq(subscriptions.projectId, projectId), eq(subscriptions.customerId, customerId)));
  const due = rows.flatMap((row) => {
    const pending = parsePendingItems(row.pendingItems);
    const end = Date.parse(row.currentPeriodEnd ?? "");
    const open = row.status === "active" || row.status === "trialing";
    if (!open || pending.length === 0 || !Number.isFinite(end) || end > now || !row.currentPeriodEnd) return [];
    return [{ ...row, currentPeriodEnd: row.currentPeriodEnd, pending }];
  });
  if (due.length === 0) return;
  await change(async () => {
    const before = emit ? await resolvedAccess(projectId, customerId) : [];
    const project = await getProject(projectId);
    for (const row of due) await promotePending(projectId, project, row, row.pending);
    if (!emit) return;
    const next = await resolvedAccess(projectId, customerId);
    if (accessFingerprint(before) === accessFingerprint(next)) return;
    await writeAccessChange(projectId, customerId, before, next);
  });
}

function highestEnum(
  id: string,
  feature: { options?: string[] } | undefined,
  grants: EntitlementGrant[],
): ActiveEntitlement {
  const options = feature?.options ?? [];
  const ranked = [...grants].sort((left, right) => {
    const leftRank = typeof left.value === "string" ? options.indexOf(left.value) : -1;
    const rightRank = typeof right.value === "string" ? options.indexOf(right.value) : -1;
    if (leftRank !== rightRank) return leftRank - rightRank;
    if (!left.expiresAt) return 1;
    if (!right.expiresAt) return -1;
    return Date.parse(left.expiresAt) - Date.parse(right.expiresAt);
  });
  const best = ranked[ranked.length - 1];
  return {
    id,
    type: "enum",
    value: best?.value ?? null,
    expiresAt: best?.expiresAt ?? null,
  };
}

function mergeResolved(project: Project, left: ActiveEntitlement[], right: ActiveEntitlement[]) {
  const ids: string[] = [];
  for (const item of [...left, ...right]) {
    if (!ids.includes(item.id)) ids.push(item.id);
  }
  return ids.flatMap((id) => {
    const items = [...left, ...right].filter((item) => item.id === id);
    const first = items[0];
    if (!first) return [];
    const feature = project.entitlements.find((entitlement) => entitlement.id === id);
    const type = feature?.type ?? first.type;
    if (type === "number" && feature?.aggregation === "sum") {
      const value = items.reduce((sum, item) => sum + (typeof item.value === "number" ? item.value : 0), 0);
      return [
        {
          id,
          type,
          value,
          expiresAt: items.reduce((expiry, item) => mergeExpiry(expiry, item.expiresAt), first.expiresAt),
        },
      ];
    }
    if (type === "enum") {
      return [
        highestEnum(
          id,
          feature,
          items.map((item) => ({
            id: item.id,
            entitlementId: id,
            source: "manual",
            priceId: null,
            subscriptionId: null,
            value: item.value,
            startsAt: null,
            expiresAt: item.expiresAt,
            reason: null,
            actor: null,
            idempotencyKey: null,
            revokedAt: null,
            revokedBy: null,
          })),
        ),
      ];
    }
    let current = first;
    for (const item of items.slice(1)) {
      const leftValue = typeof current.value === "number" ? current.value : null;
      const rightValue = typeof item.value === "number" ? item.value : null;
      const value =
        type === "number"
          ? leftValue == null
            ? rightValue
            : rightValue == null
              ? leftValue
              : Math.max(leftValue, rightValue)
          : current.value ?? item.value;
      current = { id, type, value, expiresAt: mergeExpiry(current.expiresAt, item.expiresAt) };
    }
    return [current];
  });
}

function accessFingerprint(access: ActiveEntitlement[]) {
  return JSON.stringify(
    access.map((item) => ({ id: item.id, type: item.type, value: item.value, expiresAt: item.expiresAt })),
  );
}

async function writeAccessChange(
  projectId: string,
  customerId: string,
  previous: ActiveEntitlement[],
  next: ActiveEntitlement[],
) {
  const id = randomUUID();
  const createdAt = new Date().toISOString();
  const notice = { projectId, id, customerId, createdAt, previous, next };
  const webhookId = randomUUID();
  const now = new Date().toISOString();
  await database.transaction(async (tx) => {
    await tx.insert(accessEvents).values({
      id,
      projectId,
      customerId,
      createdAt,
      previous: JSON.stringify(previous),
      next: JSON.stringify(next),
    });
    await tx.insert(noticeOutbox).values({
      id: randomUUID(),
      projectId,
      kind: "access",
      payload: JSON.stringify(notice),
      status: "pending",
      attempts: 0,
      nextAttemptAt: now,
      createdAt: now,
    });
    const [endpoint] = await tx
      .select({ id: accessWebhookEndpoints.id })
      .from(accessWebhookEndpoints)
      .where(eq(accessWebhookEndpoints.projectId, projectId))
      .limit(1);
    if (!endpoint) return;
    await tx.insert(accessWebhookDeliveries).values({
      id: webhookId,
      projectId,
      endpointId: endpoint.id,
      eventId: id,
      payload: JSON.stringify(notice),
      status: "pending",
      attempts: 0,
      nextAttemptAt: now,
      createdAt: now,
    });
  });
  try {
    await afterThisCommit(() => deliverDueWebhooks(projectId));
  } catch {
    // The webhook row stays pending. `rainman deliver` retries it.
  }
}

async function noteAccessChange(projectId: string, customerId: string, before: ActiveEntitlement[]) {
  await applyDueSchedules(projectId, customerId, false);
  const next = await refreshAccess(projectId, customerId, false);
  if (accessFingerprint(before) === accessFingerprint(next)) return;
  await writeAccessChange(projectId, customerId, before, next);
}

export async function setBillingGrace(projectId: string, days: number | null) {
  if (days != null && (!Number.isInteger(days) || days < 0)) throw new Error("Grace is a number of days.");
  const project = await getProject(projectId);
  const { billingGraceDays: _ignored, ...rest } = project;
  await saveProject(projectId, days == null ? rest : { ...rest, billingGraceDays: days });
}

export async function holdCustomer(projectId: string, userId: string, reason?: string | null) {
  const customerId = await resolveCustomerId(projectId, userId);
  if (!customerId) throw new Error("Choose a customer.");
  await rememberCustomer(projectId, customerId);
  const before = await getActiveEntitlements(projectId, customerId);
  const now = new Date().toISOString();
  const holdReason = reason?.trim() || null;
  const [open] = await database
    .select({ id: customerHolds.id })
    .from(customerHolds)
    .where(
      and(eq(customerHolds.projectId, projectId), eq(customerHolds.customerId, customerId), isNull(customerHolds.releasedAt)),
    )
    .limit(1);
  await change(async () => {
    if (open) {
      await database.update(customerHolds).set({ reason: holdReason }).where(eq(customerHolds.id, open.id));
      await database
        .update(customers)
        .set({ holdReason })
        .where(and(eq(customers.projectId, projectId), eq(customers.id, customerId)));
    } else {
      await database.insert(customerHolds).values({
        id: randomUUID(),
        projectId,
        customerId,
        reason: holdReason,
        heldAt: now,
        releasedAt: null,
      });
      await database
        .update(customers)
        .set({ heldAt: now, holdReason })
        .where(and(eq(customers.projectId, projectId), eq(customers.id, customerId)));
    }
    await noteAccessChange(projectId, customerId, before);
  });
  return await customerAccess(projectId, customerId);
}

export async function releaseCustomer(projectId: string, userId: string) {
  const customerId = await resolveCustomerId(projectId, userId);
  if (!customerId) throw new Error("Choose a customer.");
  const before = await getActiveEntitlements(projectId, customerId);
  await change(async () => {
    await database
      .update(customerHolds)
      .set({ releasedAt: new Date().toISOString() })
      .where(
        and(eq(customerHolds.projectId, projectId), eq(customerHolds.customerId, customerId), isNull(customerHolds.releasedAt)),
      );
    await database
      .update(customers)
      .set({ heldAt: null, holdReason: null })
      .where(and(eq(customers.projectId, projectId), eq(customers.id, customerId)));
    await noteAccessChange(projectId, customerId, before);
  });
  return await customerAccess(projectId, customerId);
}

export async function getAccessWebhook(projectId: string) {
  const [row] = await database
    .select({ url: accessWebhookEndpoints.url, createdAt: accessWebhookEndpoints.createdAt })
    .from(accessWebhookEndpoints)
    .where(eq(accessWebhookEndpoints.projectId, projectId))
    .limit(1);
  return row ?? null;
}

export async function setAccessWebhook(projectId: string, url: string | null) {
  const trimmed = url?.trim() ?? "";
  let parsed: URL | null = null;
  if (trimmed) {
    try {
      parsed = new URL(trimmed);
    } catch {
      throw new Error("A webhook needs a URL.");
    }
    if (parsed.protocol !== "https:" && parsed.protocol !== "http:") {
      throw new Error("A webhook needs an http or https URL.");
    }
    const record = await getProjectRecord(projectId);
    const target = webhookTargetError(parsed, record?.environment === "production");
    if (target) throw new Error(target);
  }
  await database.delete(accessWebhookEndpoints).where(eq(accessWebhookEndpoints.projectId, projectId));
  if (!parsed) return { url: null as string | null, secret: null as string | null };
  const secret = `whsec_${randomBytes(24).toString("base64url")}`;
  await database.insert(accessWebhookEndpoints).values({
    id: randomUUID(),
    projectId,
    url: parsed.toString(),
    secret,
    createdAt: new Date().toISOString(),
  });
  return { url: parsed.toString(), secret };
}

function webhookTargetError(url: URL, production: boolean) {
  if (url.username || url.password) return "A webhook URL cannot include a username or password.";
  const host = webhookHost(url.hostname);
  if (production && isPrivateWebhookHost(host)) return "A production webhook cannot target a private address.";
  if (production && url.protocol === "http:" && !isLoopbackWebhookHost(host)) return "A production webhook uses https.";
  return "";
}

function webhookHost(hostname: string) {
  const host = hostname.replace(/^\[|\]$/g, "").toLowerCase();
  const dotted = /^::ffff:(\d{1,3}(?:\.\d{1,3}){3})$/.exec(host);
  if (dotted) return dotted[1] ?? host;
  const mapped = /^::ffff:([0-9a-f]{1,4}):([0-9a-f]{1,4})$/.exec(host);
  if (!mapped) return host;
  const high = Number.parseInt(mapped[1] ?? "", 16);
  const low = Number.parseInt(mapped[2] ?? "", 16);
  return `${high >> 8}.${high & 255}.${low >> 8}.${low & 255}`;
}

function isLoopbackWebhookHost(host: string) {
  return host === "localhost" || host === "127.0.0.1" || host === "::1";
}

function isPrivateWebhookHost(host: string) {
  if (isLoopbackWebhookHost(host)) return false;
  if (host === "0.0.0.0" || host === "::" || host === "metadata.google.internal") return true;
  const v4 = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(host);
  if (!v4) {
    return host.startsWith("fc") || host.startsWith("fd") || host.startsWith("fe80");
  }
  const parts = [Number(v4[1]), Number(v4[2]), Number(v4[3]), Number(v4[4])];
  if (parts.some((part) => part > 255)) return true;
  const first = parts[0] ?? 0;
  const second = parts[1] ?? 0;
  if (first === 10 || first === 0 || first === 127) return true;
  if (first === 169 && second === 254) return true;
  if (first === 172 && second >= 16 && second <= 31) return true;
  if (first === 192 && second === 168) return true;
  if (first === 100 && second >= 64 && second <= 127) return true;
  return false;
}

const webhookAttempts = 5;
const webhookClaimMs = 60_000;

async function enqueueNotice(projectId: string, kind: "access" | "subscription", payload: unknown) {
  const now = new Date().toISOString();
  await database.insert(noticeOutbox).values({
    id: randomUUID(),
    projectId,
    kind,
    payload: JSON.stringify(payload),
    status: "pending",
    attempts: 0,
    nextAttemptAt: now,
    createdAt: now,
  });
}

export async function deliverPendingNotices(
  listeners: { access?: readonly AccessChangeListener[]; subscription?: readonly SubscriptionChangeListener[] },
  limit = 20,
) {
  const access = listeners.access ?? [];
  const subscriptions = listeners.subscription ?? [];
  const kinds = [...(access.length > 0 ? ["access"] : []), ...(subscriptions.length > 0 ? ["subscription"] : [])];
  if (kinds.length === 0) return 0;
  const now = new Date().toISOString();
  const due = await database
    .select({
      id: noticeOutbox.id,
      kind: noticeOutbox.kind,
      payload: noticeOutbox.payload,
      attempts: noticeOutbox.attempts,
      nextAttemptAt: noticeOutbox.nextAttemptAt,
    })
    .from(noticeOutbox)
    .where(and(eq(noticeOutbox.status, "pending"), lte(noticeOutbox.nextAttemptAt, now), inArray(noticeOutbox.kind, kinds)))
    .orderBy(asc(noticeOutbox.createdAt))
    .limit(limit);
  let delivered = 0;
  for (const row of due) {
    if (!(await claimNotice(row.id, row.nextAttemptAt))) continue;
    try {
      const payload = JSON.parse(row.payload) as {
        projectId: string;
        customerId: string;
        previous: unknown;
        next: unknown;
        id?: string;
        createdAt?: string;
      };
      if (row.kind === "access") {
        for (const listener of access) await listener(payload as Parameters<AccessChangeListener>[0]);
      } else {
        for (const listener of subscriptions) await listener(payload as Parameters<SubscriptionChangeListener>[0]);
      }
      await database
        .update(noticeOutbox)
        .set({ status: "delivered", attempts: row.attempts + 1, lastError: null })
        .where(eq(noticeOutbox.id, row.id));
      delivered += 1;
    } catch (error) {
      await retryNotice(row.id, row.attempts, error instanceof Error ? error.message : "Delivery failed.");
    }
  }
  return delivered;
}

async function claimNotice(id: string, nextAttemptAt: string) {
  const lease = new Date(Date.now() + webhookClaimMs).toISOString();
  const claimed = await database
    .update(noticeOutbox)
    .set({ nextAttemptAt: lease })
    .where(and(eq(noticeOutbox.id, id), eq(noticeOutbox.status, "pending"), eq(noticeOutbox.nextAttemptAt, nextAttemptAt)))
    .returning({ id: noticeOutbox.id });
  return claimed.length > 0;
}

export async function deliverPendingWork(listeners: {
  access?: readonly AccessChangeListener[];
  subscription?: readonly SubscriptionChangeListener[];
}) {
  const notices = await deliverPendingNotices(listeners);
  const now = new Date().toISOString();
  const projects = await database
    .selectDistinct({ projectId: accessWebhookDeliveries.projectId })
    .from(accessWebhookDeliveries)
    .where(and(eq(accessWebhookDeliveries.status, "pending"), lte(accessWebhookDeliveries.nextAttemptAt, now)))
    .limit(20);
  for (const project of projects) await deliverDueWebhooks(project.projectId);
  return notices;
}

// One URL, attempted when the change is written and again by `rainman deliver`. The row is claimed
// before the POST so overlapping reads send it once. A claim that never finishes is due again after a minute.
export async function deliverDueWebhooks(projectId: string) {
  const now = new Date().toISOString();
  const due = await database
    .select({
      id: accessWebhookDeliveries.id,
      endpointId: accessWebhookDeliveries.endpointId,
      payload: accessWebhookDeliveries.payload,
      attempts: accessWebhookDeliveries.attempts,
      nextAttemptAt: accessWebhookDeliveries.nextAttemptAt,
    })
    .from(accessWebhookDeliveries)
    .where(
      and(
        eq(accessWebhookDeliveries.projectId, projectId),
        eq(accessWebhookDeliveries.status, "pending"),
        lte(accessWebhookDeliveries.nextAttemptAt, now),
      ),
    )
    .limit(20);
  for (const delivery of due) {
    if (!(await claimWebhook(delivery.id, delivery.nextAttemptAt))) continue;
    const [endpoint] = await database
      .select({ url: accessWebhookEndpoints.url, secret: accessWebhookEndpoints.secret })
      .from(accessWebhookEndpoints)
      .where(eq(accessWebhookEndpoints.id, delivery.endpointId))
      .limit(1);
    if (!endpoint) {
      await database
        .update(accessWebhookDeliveries)
        .set({ status: "failed", attempts: delivery.attempts + 1, lastError: "The webhook endpoint is gone." })
        .where(eq(accessWebhookDeliveries.id, delivery.id));
      continue;
    }
    const timestamp = Math.floor(Date.now() / 1000);
    const signature = createHmac("sha256", endpoint.secret).update(`${timestamp}.${delivery.payload}`).digest("hex");
    try {
      const response = await fetch(endpoint.url, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "rainman-signature": `t=${timestamp},v1=${signature}`,
        },
        body: delivery.payload,
        signal: AbortSignal.timeout(2000),
      });
      if (response.ok) {
        await database
          .update(accessWebhookDeliveries)
          .set({ status: "delivered", attempts: delivery.attempts + 1, lastError: null })
          .where(eq(accessWebhookDeliveries.id, delivery.id));
      } else {
        await retryWebhook(delivery.id, delivery.attempts, `HTTP ${response.status}`);
      }
    } catch (error) {
      await retryWebhook(delivery.id, delivery.attempts, error instanceof Error ? error.message : "Delivery failed.");
    }
  }
}

async function claimWebhook(id: string, nextAttemptAt: string) {
  const lease = new Date(Date.now() + webhookClaimMs).toISOString();
  const claimed = await database
    .update(accessWebhookDeliveries)
    .set({ nextAttemptAt: lease })
    .where(
      and(
        eq(accessWebhookDeliveries.id, id),
        eq(accessWebhookDeliveries.status, "pending"),
        eq(accessWebhookDeliveries.nextAttemptAt, nextAttemptAt),
      ),
    )
    .returning({ id: accessWebhookDeliveries.id });
  return claimed.length > 0;
}

async function retryNotice(id: string, attempts: number, message: string) {
  const nextAttempts = attempts + 1;
  const minutes = [5, 15, 60, 180][nextAttempts - 1] ?? 180;
  await database
    .update(noticeOutbox)
    .set({
      status: nextAttempts >= webhookAttempts ? "failed" : "pending",
      attempts: nextAttempts,
      nextAttemptAt: new Date(Date.now() + minutes * 60_000).toISOString(),
      lastError: message,
    })
    .where(eq(noticeOutbox.id, id));
}

async function retryWebhook(id: string, attempts: number, message: string) {
  const nextAttempts = attempts + 1;
  const minutes = [5, 15, 60, 180][nextAttempts - 1] ?? 180;
  await database
    .update(accessWebhookDeliveries)
    .set({
      status: nextAttempts >= webhookAttempts ? "failed" : "pending",
      attempts: nextAttempts,
      nextAttemptAt: new Date(Date.now() + minutes * 60_000).toISOString(),
      lastError: message,
    })
    .where(eq(accessWebhookDeliveries.id, id));
}

export type AccessChange = {
  id: string;
  customerId: string;
  createdAt: string;
  previous: ActiveEntitlement[];
  next: ActiveEntitlement[];
};

export async function listAccessChanges(projectId: string, userId?: string, limit = 50): Promise<AccessChange[]> {
  try {
    await deliverDueWebhooks(projectId);
  } catch {
    // Listing changes still returns the stored facts when a retry cannot be sent.
  }
  const cap = Number.isInteger(limit) && limit > 0 ? Math.min(limit, 100) : 50;
  const rows = await database
    .select({
      id: accessEvents.id,
      customerId: accessEvents.customerId,
      createdAt: accessEvents.createdAt,
      previous: accessEvents.previous,
      next: accessEvents.next,
    })
    .from(accessEvents)
    .where(
      userId?.trim()
        ? and(eq(accessEvents.projectId, projectId), eq(accessEvents.customerId, userId.trim()))
        : eq(accessEvents.projectId, projectId),
    )
    .orderBy(desc(accessEvents.createdAt))
    .limit(cap);
  return rows.flatMap((row) => {
    try {
      const previous = JSON.parse(row.previous) as ActiveEntitlement[];
      const next = JSON.parse(row.next) as ActiveEntitlement[];
      if (!Array.isArray(previous) || !Array.isArray(next)) return [];
      return [{ id: row.id, customerId: row.customerId, createdAt: row.createdAt, previous, next }];
    } catch {
      return [];
    }
  });
}

export async function upsertCustomerSubscription(
  projectId: string,
  input: {
    customerId?: string;
    store: string;
    externalId: string;
    storeCustomerId?: string;
    status?: string;
    currentPeriodEnd?: string | null;
    cancelAtPeriodEnd?: boolean;
    items?: { priceId: string; quantity?: number; externalId?: string; freezeEntitlements?: boolean }[];
    pendingItems?: { priceId: string; quantity?: number }[];
    storeEventAt?: string;
    billing?: BillingRecoveryInput;
  },
) {
  const externalId = input.externalId.trim();
  const items = input.items ?? [];
  if (!input.store.trim() || !externalId) throw new Error("A subscription needs a store and the store's subscription id.");
  if (items.length === 0 && input.pendingItems === undefined) throw new Error("A subscription needs at least one price.");
  const status = subscriptionStatuses.find((item) => item === (input.status ?? "active"));
  if (!status) throw new Error("Status must be trialing, active, past_due, paused, canceled, refunded, or expired.");
  const project = await getProject(projectId);
  const store = settlementProvider(input.store, project.providers);
  if (!store) throw new Error("Unknown store.");
  const [existingSubscription] = await database
    .select({
      id: subscriptions.id,
      status: subscriptions.status,
      storeEventAt: subscriptions.storeEventAt,
      recovery: subscriptions.recovery,
    })
    .from(subscriptions)
    .where(and(eq(subscriptions.projectId, projectId), eq(subscriptions.store, store), eq(subscriptions.externalId, externalId)))
    .limit(1);
  const eventAt = storeEventTimestamp(input.storeEventAt);
  if (storeEventIsStale(existingSubscription?.storeEventAt, eventAt)) throw new Error(storeEventStaleMessage);
  const customerId = await resolveSubscriptionCustomer(projectId, input);
  if (!customerId) throw new Error("A customer is required.");
  await rememberCustomer(projectId, customerId);
  if (input.storeCustomerId?.trim()) await saveStoreAccount(projectId, customerId, store, input.storeCustomerId.trim());
  const before = await getActiveEntitlements(projectId, customerId);
  const previous = existingSubscription ? await readSubscriptionSnapshot(existingSubscription.id) : null;
  const now = new Date().toISOString();
  let periodEnd: string | null = null;
  if (typeof input.currentPeriodEnd === "string" && input.currentPeriodEnd.trim()) {
    const time = Date.parse(input.currentPeriodEnd);
    if (!Number.isFinite(time)) throw new Error("The period end must be a date.");
    periodEnd = new Date(time).toISOString();
  }
  const settled = settleBilling(parseRecovery(existingSubscription?.recovery), status, input.billing, now);
  const endsAt = settled.status === "expired" || settled.status === "refunded" ? now : null;
  await change(async () => {
  const subscriptionId = await ensureSubscription({
    projectId,
    customerId,
    store,
    externalId,
    status: settled.status,
    currentPeriodEnd: periodEnd,
    startedAt: now,
    endsAt,
  });
  await database
    .update(subscriptions)
    .set({
      customerId,
      status: settled.status,
      currentPeriodEnd: periodEnd,
      endsAt,
      recovery: recoveryPayload(settled.recovery),
      ...(typeof input.cancelAtPeriodEnd === "boolean" ? { cancelAtPeriodEnd: input.cancelAtPeriodEnd } : {}),
      ...(eventAt ? { storeEventAt: eventAt } : {}),
      ...(input.pendingItems ? { pendingItems: pendingItemsPayload(scheduledItems(project, input.pendingItems)) } : {}),
    })
    .where(eq(subscriptions.id, subscriptionId));
  await noteSubscriptionStatus(
    projectId,
    subscriptionId,
    existingSubscription?.status ?? settled.status,
    settled.status,
    now,
  );
  const priceIds = new Set<string>();
  for (const item of items) {
    const priceId = item.priceId.trim();
    const purchasable = findPurchasable(project.products, priceId);
    if (!purchasable) throw new Error("Unknown price.");
    const quantity = item.quantity ?? 1;
    if (!Number.isInteger(quantity) || quantity <= 0) throw new Error("Quantity needs a positive whole number.");
    priceIds.add(priceId);
    const frozen = frozenEntitlementPayload(item, purchasable);
    const itemExternal = item.externalId?.trim() || `${externalId}:${priceId}`;
    const [existing] = await database
      .select({ id: customerPriceLinks.id })
      .from(customerPriceLinks)
      .where(
        and(
          eq(customerPriceLinks.projectId, projectId),
          eq(customerPriceLinks.subscriptionId, subscriptionId),
          eq(customerPriceLinks.priceId, priceId),
        ),
      )
      .limit(1);
    if (existing) {
      await database
        .update(customerPriceLinks)
        .set({
          quantity,
          status: settled.status,
          currentPeriodEnd: periodEnd,
          endsAt,
          store,
          externalId: itemExternal,
          ...(frozen === undefined ? {} : { entitlements: frozen }),
        })
        .where(eq(customerPriceLinks.id, existing.id));
    } else {
      await insertPriceLink({
        projectId,
        customerId,
        productId: purchasable.productId,
        priceId: purchasable.id,
        store,
        externalId: itemExternal,
        subscriptionExternalId: externalId,
        startedAt: now,
        endsAt,
        status: settled.status,
        currentPeriodEnd: periodEnd,
        quantity,
        entitlements: frozen ?? null,
      });
    }
  }
  const currentItems = await database
    .select({ id: customerPriceLinks.id, priceId: customerPriceLinks.priceId })
    .from(customerPriceLinks)
    .where(eq(customerPriceLinks.subscriptionId, subscriptionId));
  for (const item of currentItems) {
    if (priceIds.has(item.priceId)) continue;
    await database
      .update(customerPriceLinks)
      .set({ status: "expired", endsAt: now })
      .where(eq(customerPriceLinks.id, item.id));
  }
  await noteAccessChange(projectId, customerId, before);
  await noteSubscriptionChange(projectId, customerId, previous, subscriptionId);
  });
  return await customerAccess(projectId, customerId);
}

function scheduledItems(project: Project, items: { priceId: string; quantity?: number }[]) {
  return items.map((item) => {
    const priceId = item.priceId.trim();
    if (!findPurchasable(project.products, priceId)) throw new Error("Unknown price.");
    const quantity = item.quantity ?? 1;
    if (!Number.isInteger(quantity) || quantity <= 0) throw new Error("Quantity needs a positive whole number.");
    return { priceId, quantity };
  });
}

export async function storeEventSeen(projectId: string, store: string, eventId: string) {
  const id = eventId.trim();
  if (!id) return false;
  const [row] = await database
    .select({ eventId: storeEvents.eventId })
    .from(storeEvents)
    .where(and(eq(storeEvents.projectId, projectId), eq(storeEvents.store, store), eq(storeEvents.eventId, id)))
    .limit(1);
  return Boolean(row);
}

export async function rememberStoreEvent(projectId: string, store: string, eventId: string) {
  const id = eventId.trim();
  if (!id) return;
  await database
    .insert(storeEvents)
    .values({ projectId, store, eventId: id, receivedAt: new Date().toISOString() })
    .onConflictDoNothing();
}

export async function rememberStoreCharge(
  projectId: string,
  store: string,
  input: { chargeId?: string; paymentIntentId?: string; subscriptionExternalId: string },
) {
  const subscriptionExternalId = input.subscriptionExternalId.trim();
  const paymentIntentId = input.paymentIntentId?.trim() || null;
  const chargeId = input.chargeId?.trim() || (paymentIntentId ? `pi:${paymentIntentId}` : "");
  if (!subscriptionExternalId || !chargeId) return false;
  await database
    .insert(storeCharges)
    .values({ projectId, store, chargeId, subscriptionExternalId, paymentIntentId })
    .onConflictDoUpdate({
      target: [storeCharges.projectId, storeCharges.store, storeCharges.chargeId],
      set: { subscriptionExternalId, paymentIntentId },
    });
  return true;
}

export async function customerIdForStoreSubscription(projectId: string, store: string, externalId: string) {
  const id = externalId.trim();
  if (!id) return null;
  const [row] = await database
    .select({ customerId: subscriptions.customerId })
    .from(subscriptions)
    .where(and(eq(subscriptions.projectId, projectId), eq(subscriptions.store, store), eq(subscriptions.externalId, id)))
    .limit(1);
  return row?.customerId ?? null;
}

export async function subscriptionForStoreCharge(
  projectId: string,
  store: string,
  input: { chargeId?: string; paymentIntentId?: string },
) {
  const chargeId = input.chargeId?.trim() ?? "";
  const paymentIntentId = input.paymentIntentId?.trim() ?? "";
  const matches = [
    ...(chargeId ? [eq(storeCharges.chargeId, chargeId)] : []),
    ...(paymentIntentId ? [eq(storeCharges.paymentIntentId, paymentIntentId), eq(storeCharges.chargeId, `pi:${paymentIntentId}`)] : []),
  ];
  if (matches.length === 0) return null;
  const [row] = await database
    .select({ subscriptionExternalId: storeCharges.subscriptionExternalId })
    .from(storeCharges)
    .where(and(eq(storeCharges.projectId, projectId), eq(storeCharges.store, store), or(...matches)))
    .limit(1);
  return row?.subscriptionExternalId ?? null;
}

function storeEventTimestamp(value: string | undefined) {
  if (!value) return null;
  const time = Date.parse(value);
  if (!Number.isFinite(time)) return null;
  return new Date(time).toISOString();
}

function storeEventIsStale(stored: string | null | undefined, incoming: string | null) {
  if (!incoming) return false;
  const previous = Date.parse(stored ?? "");
  const next = Date.parse(incoming);
  return Number.isFinite(previous) && Number.isFinite(next) && previous > next;
}

async function readSubscriptionSnapshot(subscriptionId: string): Promise<SubscriptionSnapshot | null> {
  const [row] = await database
    .select({
      store: subscriptions.store,
      externalId: subscriptions.externalId,
      status: subscriptions.status,
      currentPeriodEnd: subscriptions.currentPeriodEnd,
      cancelAtPeriodEnd: subscriptions.cancelAtPeriodEnd,
      pendingItems: subscriptions.pendingItems,
      recovery: subscriptions.recovery,
    })
    .from(subscriptions)
    .where(eq(subscriptions.id, subscriptionId))
    .limit(1);
  if (!row) return null;
  const links = await database
    .select({ priceId: customerPriceLinks.priceId, quantity: customerPriceLinks.quantity, endsAt: customerPriceLinks.endsAt })
    .from(customerPriceLinks)
    .where(eq(customerPriceLinks.subscriptionId, subscriptionId));
  return {
    store: row.store,
    externalId: row.externalId,
    status: row.status,
    currentPeriodEnd: row.currentPeriodEnd,
    cancelAtPeriodEnd: row.cancelAtPeriodEnd,
    items: links
      .filter((link) => !link.endsAt)
      .map((link) => ({ priceId: link.priceId, quantity: link.quantity }))
      .sort((left, right) => left.priceId.localeCompare(right.priceId)),
    pendingItems: parsePendingItems(row.pendingItems).sort((left, right) => left.priceId.localeCompare(right.priceId)),
    recovery: parseRecovery(row.recovery),
  };
}

async function noteSubscriptionChange(
  projectId: string,
  customerId: string,
  previous: SubscriptionSnapshot | null,
  subscriptionId: string | null,
) {
  if (!subscriptionId) return;
  const next = await readSubscriptionSnapshot(subscriptionId);
  if (!next) return;
  if (previous && JSON.stringify(previous) === JSON.stringify(next)) return;
  await enqueueNotice(projectId, "subscription", { projectId, customerId, previous, next });
}

function createPaywallId() {
  return `pw_${randomUUID().replaceAll("-", "").slice(0, 16)}`;
}

function slug(name: string) {
  const value = name
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-|-$/g, "");
  return value || "paywall";
}

const projectIdAlphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

function createProjectId() {
  const bytes = randomBytes(32);
  let id = "";
  for (let index = 0; index < 32; index += 1) {
    id += projectIdAlphabet[bytes[index]! % projectIdAlphabet.length];
  }
  return id;
}

async function unusedProjectSlug(organizationId: string, base: string) {
  let value = base;
  let suffix = 2;
  while (
    (
      await database
        .select({ id: projects.id })
        .from(projects)
        .where(and(eq(projects.organizationId, organizationId), eq(projects.slug, value)))
        .limit(1)
    )[0]
  ) {
    value = `${base}-${suffix}`;
    suffix += 1;
  }
  return value;
}
