import { sql } from "drizzle-orm";
import {
  boolean,
  index,
  integer,
  pgTable,
  primaryKey,
  text,
  unique,
  uniqueIndex,
} from "drizzle-orm/pg-core";

export const projects = pgTable(
  "projects",
  {
    id: text("id").primaryKey(),
    organizationId: text("organization_id").notNull(),
    slug: text("slug").notNull(),
    name: text("name").notNull(),
    publicKey: text("public_key").notNull().unique(),
    body: text("body").notNull(),
    createdAt: text("created_at").notNull(),
    applicationsSeeded: integer("applications_seeded"),
    secretKey: text("secret_key"),
    environment: text("environment").notNull().default("production"),
    catalogVersion: integer("catalog_version").notNull().default(1),
    revision: integer("revision").notNull().default(1),
  },
  (table) => [
    unique("projects_organization_slug").on(table.organizationId, table.slug),
    index("projects_organization").on(table.organizationId),
  ],
);

export const applications = pgTable(
  "applications",
  {
    id: text("id").primaryKey(),
    projectId: text("project_id").notNull(),
    name: text("name").notNull(),
    platform: text("platform").notNull(),
    identifier: text("identifier").notNull(),
    publicKey: text("public_key").notNull().unique(),
    createdAt: text("created_at").notNull(),
    config: text("config"),
  },
  (table) => [
    unique("applications_project_platform_identifier").on(table.projectId, table.platform, table.identifier),
    index("applications_project").on(table.projectId),
  ],
);

export const customers = pgTable(
  "customers",
  {
    projectId: text("project_id").notNull(),
    id: text("id").notNull(),
    kind: text("kind").notNull().default("user"),
    heldAt: text("held_at"),
    holdReason: text("hold_reason"),
    accessSnapshot: text("access_snapshot"),
    accessSnapshotUntil: text("access_snapshot_until"),
    accessCatalogVersion: integer("access_catalog_version"),
    firstSeen: text("first_seen"),
    lastSeen: text("last_seen"),
    attributes: text("attributes"),
    email: text("email"),
    name: text("name"),
    phone: text("phone"),
  },
  (table) => [primaryKey({ columns: [table.projectId, table.id] })],
);

export const customerMembers = pgTable(
  "customer_members",
  {
    projectId: text("project_id").notNull(),
    organizationId: text("organization_id").notNull(),
    userId: text("user_id").notNull(),
    role: text("role").notNull(),
    createdAt: text("created_at").notNull(),
  },
  (table) => [
    primaryKey({ columns: [table.projectId, table.organizationId, table.userId] }),
    index("customer_members_user").on(table.projectId, table.userId),
  ],
);

export const events = pgTable(
  "events",
  {
    id: integer("id").primaryKey().generatedByDefaultAsIdentity(),
    createdAt: text("created_at").notNull(),
    type: text("type").notNull(),
    placementId: text("placement_id"),
    paywallId: text("paywall_id"),
    campaignId: text("campaign_id"),
    audienceId: text("audience_id"),
    priceId: text("price_id"),
    customerId: text("customer_id"),
    platform: text("platform"),
    assignmentId: text("assignment_id"),
    paywallVersionId: text("paywall_version_id"),
    amountCents: integer("amount_cents"),
    currency: text("currency"),
    transactionId: text("transaction_id"),
    projectId: text("project_id"),
  },
  (table) => [
    index("events_assignment").on(table.assignmentId),
    index("events_type").on(table.type),
    index("events_project").on(table.projectId),
    uniqueIndex("events_transaction")
      .on(table.projectId, table.transactionId)
      .where(sql`${table.transactionId} IS NOT NULL`),
  ],
);

export const assignments = pgTable(
  "assignments",
  {
    id: text("id").primaryKey(),
    createdAt: text("created_at").notNull(),
    customerId: text("customer_id").notNull(),
    placementId: text("placement_id").notNull(),
    platform: text("platform").notNull(),
    outcome: text("outcome").notNull(),
    campaignId: text("campaign_id"),
    audienceId: text("audience_id"),
    paywallId: text("paywall_id"),
    paywallVersionId: text("paywall_version_id"),
    variantIndex: integer("variant_index"),
    priceIds: text("price_ids").notNull(),
    presentedAt: text("presented_at"),
    reason: text("reason"),
    projectId: text("project_id"),
    applicationId: text("application_id"),
  },
  (table) => [
    index("assignments_outcome").on(table.outcome, table.presentedAt),
    index("assignments_project").on(table.projectId),
  ],
);

export const paywallVersions = pgTable(
  "paywall_versions",
  {
    id: text("id").primaryKey(),
    projectId: text("project_id").notNull(),
    paywallId: text("paywall_id").notNull(),
    version: integer("version").notNull(),
    html: text("html").notNull(),
    createdAt: text("created_at").notNull(),
  },
  (table) => [unique("paywall_versions_project_paywall_version").on(table.projectId, table.paywallId, table.version)],
);

export const storeConnections = pgTable(
  "store_connections",
  {
    projectId: text("project_id").notNull(),
    provider: text("provider").notNull(),
    accountId: text("account_id").notNull(),
    accountName: text("account_name").notNull(),
    livemode: boolean("livemode").notNull(),
    secret: text("secret").notNull(),
    createdAt: text("created_at").notNull(),
  },
  (table) => [primaryKey({ columns: [table.projectId, table.provider] })],
);

export const customerAliases = pgTable(
  "customer_aliases",
  {
    projectId: text("project_id").notNull(),
    aliasId: text("alias_id").notNull(),
    customerId: text("customer_id").notNull(),
    createdAt: text("created_at").notNull(),
  },
  (table) => [
    primaryKey({ columns: [table.projectId, table.aliasId] }),
    index("customer_aliases_customer").on(table.projectId, table.customerId),
  ],
);

export const customerPriceLinks = pgTable(
  "customer_price_links",
  {
    id: text("id").primaryKey(),
    projectId: text("project_id").notNull(),
    customerId: text("customer_id").notNull(),
    productId: text("product_id").notNull(),
    priceId: text("price_id").notNull(),
    store: text("store"),
    externalId: text("external_id"),
    startedAt: text("started_at").notNull(),
    endsAt: text("ends_at"),
    status: text("status").notNull().default("active"),
    currentPeriodEnd: text("current_period_end"),
    subscriptionId: text("subscription_id"),
    quantity: integer("quantity").notNull().default(1),
    entitlements: text("entitlements"),
  },
  (table) => [uniqueIndex("customer_price_links_external").on(table.projectId, table.externalId)],
);

export const subscriptionStatusEvents = pgTable(
  "subscription_status_events",
  {
    id: text("id").primaryKey(),
    projectId: text("project_id").notNull(),
    subscriptionId: text("subscription_id").notNull(),
    status: text("status").notNull(),
    at: text("at").notNull(),
  },
  (table) => [index("subscription_status_events_subscription").on(table.subscriptionId, table.at)],
);

export const customerHolds = pgTable(
  "customer_holds",
  {
    id: text("id").primaryKey(),
    projectId: text("project_id").notNull(),
    customerId: text("customer_id").notNull(),
    reason: text("reason"),
    heldAt: text("held_at").notNull(),
    releasedAt: text("released_at"),
  },
  (table) => [index("customer_holds_customer").on(table.projectId, table.customerId, table.heldAt)],
);

export const subscriptions = pgTable(
  "subscriptions",
  {
    id: text("id").primaryKey(),
    projectId: text("project_id").notNull(),
    customerId: text("customer_id").notNull(),
    store: text("store").notNull(),
    externalId: text("external_id").notNull(),
    status: text("status").notNull().default("active"),
    cancelAtPeriodEnd: boolean("cancel_at_period_end").notNull().default(false),
    startedAt: text("started_at").notNull(),
    endsAt: text("ends_at"),
    currentPeriodEnd: text("current_period_end"),
    pendingItems: text("pending_items"),
    storeEventAt: text("store_event_at"),
    recovery: text("recovery"),
    createdAt: text("created_at").notNull(),
  },
  (table) => [
    unique("subscriptions_store_external").on(table.projectId, table.store, table.externalId),
    index("subscriptions_customer").on(table.projectId, table.customerId),
  ],
);

export const entitlementGrants = pgTable(
  "entitlement_grants",
  {
    id: text("id").primaryKey(),
    projectId: text("project_id").notNull(),
    customerId: text("customer_id").notNull(),
    entitlementId: text("entitlement_id").notNull(),
    source: text("source").notNull(),
    priceId: text("price_id"),
    subscriptionId: text("subscription_id"),
    value: text("value"),
    startsAt: text("starts_at"),
    expiresAt: text("expires_at"),
    reason: text("reason"),
    actor: text("actor"),
    idempotencyKey: text("idempotency_key"),
    revokedAt: text("revoked_at"),
    revokedBy: text("revoked_by"),
    createdAt: text("created_at").notNull(),
  },
  (table) => [
    index("entitlement_grants_customer").on(table.projectId, table.customerId),
    uniqueIndex("entitlement_grants_idempotency")
      .on(table.projectId, table.idempotencyKey)
      .where(sql`${table.idempotencyKey} IS NOT NULL`),
  ],
);

export const customerStoreAccounts = pgTable(
  "customer_store_accounts",
  {
    projectId: text("project_id").notNull(),
    customerId: text("customer_id").notNull(),
    store: text("store").notNull(),
    externalId: text("external_id").notNull(),
    createdAt: text("created_at").notNull(),
  },
  (table) => [
    primaryKey({ columns: [table.projectId, table.customerId, table.store] }),
    unique("customer_store_accounts_external").on(table.projectId, table.store, table.externalId),
  ],
);

export const accessWebhookEndpoints = pgTable(
  "access_webhook_endpoints",
  {
    id: text("id").primaryKey(),
    projectId: text("project_id").notNull(),
    url: text("url").notNull(),
    secret: text("secret").notNull(),
    createdAt: text("created_at").notNull(),
  },
  (table) => [unique("access_webhook_endpoints_project").on(table.projectId)],
);

export const noticeOutbox = pgTable(
  "notice_outbox",
  {
    id: text("id").primaryKey(),
    projectId: text("project_id").notNull(),
    kind: text("kind").notNull(),
    payload: text("payload").notNull(),
    status: text("status").notNull(),
    attempts: integer("attempts").notNull().default(0),
    nextAttemptAt: text("next_attempt_at").notNull(),
    lastError: text("last_error"),
    createdAt: text("created_at").notNull(),
  },
  (table) => [index("notice_outbox_due").on(table.status, table.nextAttemptAt)],
);

export const accessWebhookDeliveries = pgTable(
  "access_webhook_deliveries",
  {
    id: text("id").primaryKey(),
    projectId: text("project_id").notNull(),
    endpointId: text("endpoint_id").notNull(),
    eventId: text("event_id").notNull(),
    payload: text("payload").notNull(),
    status: text("status").notNull(),
    attempts: integer("attempts").notNull().default(0),
    nextAttemptAt: text("next_attempt_at").notNull(),
    lastError: text("last_error"),
    createdAt: text("created_at").notNull(),
  },
  (table) => [index("access_webhook_deliveries_due").on(table.projectId, table.status, table.nextAttemptAt)],
);

export const storeEvents = pgTable(
  "store_events",
  {
    projectId: text("project_id").notNull(),
    store: text("store").notNull(),
    eventId: text("event_id").notNull(),
    receivedAt: text("received_at").notNull(),
  },
  (table) => [primaryKey({ columns: [table.projectId, table.store, table.eventId] })],
);

export const storeCharges = pgTable(
  "store_charges",
  {
    projectId: text("project_id").notNull(),
    store: text("store").notNull(),
    chargeId: text("charge_id").notNull(),
    subscriptionExternalId: text("subscription_external_id").notNull(),
    paymentIntentId: text("payment_intent_id"),
  },
  (table) => [
    primaryKey({ columns: [table.projectId, table.store, table.chargeId] }),
    index("store_charges_payment_intent").on(table.projectId, table.store, table.paymentIntentId),
  ],
);

export const accessEvents = pgTable(
  "access_events",
  {
    id: text("id").primaryKey(),
    projectId: text("project_id").notNull(),
    customerId: text("customer_id").notNull(),
    createdAt: text("created_at").notNull(),
    previous: text("previous").notNull(),
    next: text("next").notNull(),
  },
  (table) => [
    index("access_events_project").on(table.projectId, table.createdAt),
    index("access_events_customer").on(table.projectId, table.customerId),
  ],
);
