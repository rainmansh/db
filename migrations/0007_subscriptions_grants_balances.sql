ALTER TABLE "customer_price_links" ADD COLUMN "subscription_id" text;--> statement-breakpoint
ALTER TABLE "customer_price_links" ADD COLUMN "quantity" integer;--> statement-breakpoint
CREATE TABLE "subscriptions" (
  "id" text PRIMARY KEY,
  "project_id" text NOT NULL,
  "customer_id" text NOT NULL,
  "store" text NOT NULL,
  "external_id" text NOT NULL,
  "status" text DEFAULT 'active' NOT NULL,
  "cancel_at_period_end" boolean DEFAULT false NOT NULL,
  "started_at" text NOT NULL,
  "ends_at" text,
  "current_period_end" text,
  "created_at" text NOT NULL,
  CONSTRAINT "subscriptions_store_external" UNIQUE("project_id","store","external_id")
);--> statement-breakpoint
CREATE INDEX "subscriptions_customer" ON "subscriptions" USING btree ("project_id","customer_id");--> statement-breakpoint
CREATE TABLE "entitlement_grants" (
  "id" text PRIMARY KEY,
  "project_id" text NOT NULL,
  "customer_id" text NOT NULL,
  "entitlement_id" text NOT NULL,
  "source" text NOT NULL,
  "price_id" text,
  "subscription_id" text,
  "value" text,
  "starts_at" text,
  "expires_at" text,
  "reason" text,
  "idempotency_key" text,
  "revoked_at" text,
  "created_at" text NOT NULL
);--> statement-breakpoint
CREATE INDEX "entitlement_grants_customer" ON "entitlement_grants" USING btree ("project_id","customer_id");--> statement-breakpoint
CREATE UNIQUE INDEX "entitlement_grants_idempotency" ON "entitlement_grants" USING btree ("project_id","idempotency_key") WHERE "idempotency_key" IS NOT NULL;--> statement-breakpoint
CREATE TABLE "customer_store_accounts" (
  "project_id" text NOT NULL,
  "customer_id" text NOT NULL,
  "store" text NOT NULL,
  "external_id" text NOT NULL,
  "created_at" text NOT NULL,
  CONSTRAINT "customer_store_accounts_project_id_customer_id_store_pk" PRIMARY KEY("project_id","customer_id","store"),
  CONSTRAINT "customer_store_accounts_external" UNIQUE("project_id","store","external_id")
);--> statement-breakpoint
CREATE TABLE "usage_events" (
  "id" text PRIMARY KEY,
  "project_id" text NOT NULL,
  "customer_id" text NOT NULL,
  "entitlement_id" text NOT NULL,
  "amount" integer NOT NULL,
  "idempotency_key" text,
  "created_at" text NOT NULL
);--> statement-breakpoint
CREATE INDEX "usage_events_customer" ON "usage_events" USING btree ("project_id","customer_id","entitlement_id","created_at");--> statement-breakpoint
CREATE UNIQUE INDEX "usage_events_idempotency" ON "usage_events" USING btree ("project_id","idempotency_key") WHERE "idempotency_key" IS NOT NULL;--> statement-breakpoint
CREATE TABLE "access_events" (
  "id" text PRIMARY KEY,
  "project_id" text NOT NULL,
  "customer_id" text NOT NULL,
  "created_at" text NOT NULL,
  "previous" text NOT NULL,
  "next" text NOT NULL
);--> statement-breakpoint
CREATE INDEX "access_events_project" ON "access_events" USING btree ("project_id","created_at");--> statement-breakpoint
CREATE INDEX "access_events_customer" ON "access_events" USING btree ("project_id","customer_id");--> statement-breakpoint
INSERT INTO "entitlement_grants" (
  "id", "project_id", "customer_id", "entitlement_id", "source", "price_id", "value", "expires_at", "created_at"
)
SELECT
  md5(app_users.project_id || ':' || app_users.id || ':' || legacy.ordinality::text || ':' || COALESCE(legacy.item->>'entitlementId', '')),
  app_users.project_id,
  app_users.id,
  legacy.item->>'entitlementId',
  COALESCE(NULLIF(legacy.item->>'source', ''), 'manual'),
  NULLIF(legacy.item->>'priceId', ''),
  CASE
    WHEN legacy.item->'value' IS NULL OR jsonb_typeof(legacy.item->'value') = 'null' THEN NULL
    ELSE (legacy.item->'value')::text
  END,
  NULLIF(legacy.item->>'expiresAt', ''),
  to_char(now() AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')
FROM "app_users"
CROSS JOIN LATERAL jsonb_array_elements(
  CASE
    WHEN app_users.entitlements ~ '^[[:space:]]*\[' THEN app_users.entitlements::jsonb
    ELSE '[]'::jsonb
  END
) WITH ORDINALITY AS legacy(item, ordinality)
WHERE COALESCE(legacy.item->>'entitlementId', '') <> ''
  AND COALESCE(legacy.item->>'priceId', '') = '';
