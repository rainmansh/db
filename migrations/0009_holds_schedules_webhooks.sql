DROP TABLE "usage_events";--> statement-breakpoint
ALTER TABLE "app_users" ADD COLUMN "held_at" text;--> statement-breakpoint
ALTER TABLE "app_users" ADD COLUMN "hold_reason" text;--> statement-breakpoint
ALTER TABLE "subscriptions" ADD COLUMN "pending_items" text;--> statement-breakpoint
ALTER TABLE "entitlement_grants" ADD COLUMN "actor" text;--> statement-breakpoint
ALTER TABLE "entitlement_grants" ADD COLUMN "revoked_by" text;--> statement-breakpoint
CREATE TABLE "access_webhook_endpoints" (
  "id" text PRIMARY KEY,
  "project_id" text NOT NULL,
  "url" text NOT NULL,
  "secret" text NOT NULL,
  "created_at" text NOT NULL,
  CONSTRAINT "access_webhook_endpoints_project" UNIQUE("project_id")
);--> statement-breakpoint
CREATE TABLE "access_webhook_deliveries" (
  "id" text PRIMARY KEY,
  "project_id" text NOT NULL,
  "endpoint_id" text NOT NULL,
  "event_id" text NOT NULL,
  "payload" text NOT NULL,
  "status" text NOT NULL,
  "attempts" integer DEFAULT 0 NOT NULL,
  "next_attempt_at" text NOT NULL,
  "last_error" text,
  "created_at" text NOT NULL
);--> statement-breakpoint
CREATE INDEX "access_webhook_deliveries_due" ON "access_webhook_deliveries" USING btree ("project_id","status","next_attempt_at");
