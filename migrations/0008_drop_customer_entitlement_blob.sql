ALTER TABLE "app_users" DROP COLUMN "entitlements";--> statement-breakpoint
UPDATE "customer_price_links" SET "quantity" = 1 WHERE "quantity" IS NULL;--> statement-breakpoint
ALTER TABLE "customer_price_links" ALTER COLUMN "quantity" SET DEFAULT 1;--> statement-breakpoint
ALTER TABLE "customer_price_links" ALTER COLUMN "quantity" SET NOT NULL;--> statement-breakpoint
INSERT INTO "subscriptions" (
  "id", "project_id", "customer_id", "store", "external_id", "status", "cancel_at_period_end", "started_at", "ends_at", "current_period_end", "created_at"
)
SELECT
  md5(link.project_id || ':' || COALESCE(link.store, 'stripe') || ':' || link.external_id),
  link.project_id,
  link.customer_id,
  COALESCE(link.store, 'stripe'),
  link.external_id,
  link.status,
  false,
  link.started_at,
  link.ends_at,
  link.current_period_end,
  link.started_at
FROM "customer_price_links" AS link
WHERE link.subscription_id IS NULL
  AND link.external_id IS NOT NULL
ON CONFLICT ON CONSTRAINT "subscriptions_store_external" DO NOTHING;--> statement-breakpoint
UPDATE "customer_price_links" AS link
SET "subscription_id" = sub.id
FROM "subscriptions" AS sub
WHERE link.subscription_id IS NULL
  AND link.external_id IS NOT NULL
  AND sub.project_id = link.project_id
  AND sub.store = COALESCE(link.store, 'stripe')
  AND sub.external_id = link.external_id;
