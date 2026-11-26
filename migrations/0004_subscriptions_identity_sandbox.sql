ALTER TABLE "projects" ADD COLUMN "environment" text DEFAULT 'live' NOT NULL;
--> statement-breakpoint
ALTER TABLE "customer_price_links" ADD COLUMN "status" text DEFAULT 'active' NOT NULL;
--> statement-breakpoint
ALTER TABLE "customer_price_links" ADD COLUMN "current_period_end" text;
--> statement-breakpoint
UPDATE "customer_price_links" SET "current_period_end" = "ends_at" WHERE "current_period_end" IS NULL AND "ends_at" IS NOT NULL;
--> statement-breakpoint
UPDATE "customer_price_links" SET "status" = 'expired' WHERE "ends_at" IS NOT NULL AND "ends_at" <= to_char(now() AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"');
--> statement-breakpoint
CREATE TABLE "customer_aliases" (
  "project_id" text NOT NULL,
  "alias_id" text NOT NULL,
  "user_id" text NOT NULL,
  "created_at" text NOT NULL,
  CONSTRAINT "customer_aliases_project_id_alias_id_pk" PRIMARY KEY("project_id","alias_id")
);
--> statement-breakpoint
CREATE INDEX "customer_aliases_user" ON "customer_aliases" USING btree ("project_id","user_id");
