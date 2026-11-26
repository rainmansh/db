ALTER TABLE "projects" ADD COLUMN "catalog_version" integer DEFAULT 1 NOT NULL;--> statement-breakpoint
ALTER TABLE "app_users" ADD COLUMN "access_snapshot" text;--> statement-breakpoint
ALTER TABLE "app_users" ADD COLUMN "access_snapshot_until" text;--> statement-breakpoint
ALTER TABLE "app_users" ADD COLUMN "access_catalog_version" integer;--> statement-breakpoint
ALTER TABLE "customer_price_links" ADD COLUMN "entitlements" text;
