CREATE TABLE "subscription_status_events" (
  "id" text PRIMARY KEY,
  "project_id" text NOT NULL,
  "subscription_id" text NOT NULL,
  "status" text NOT NULL,
  "at" text NOT NULL
);--> statement-breakpoint
CREATE INDEX "subscription_status_events_subscription" ON "subscription_status_events" USING btree ("subscription_id","at");--> statement-breakpoint
CREATE TABLE "customer_holds" (
  "id" text PRIMARY KEY,
  "project_id" text NOT NULL,
  "customer_id" text NOT NULL,
  "reason" text,
  "held_at" text NOT NULL,
  "released_at" text
);--> statement-breakpoint
CREATE INDEX "customer_holds_customer" ON "customer_holds" USING btree ("project_id","customer_id","held_at");
