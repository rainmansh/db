ALTER TABLE "subscriptions" ADD COLUMN "store_event_at" text;--> statement-breakpoint
CREATE TABLE "store_events" (
  "project_id" text NOT NULL,
  "store" text NOT NULL,
  "event_id" text NOT NULL,
  "received_at" text NOT NULL,
  CONSTRAINT "store_events_pkey" PRIMARY KEY("project_id","store","event_id")
);--> statement-breakpoint
CREATE TABLE "store_charges" (
  "project_id" text NOT NULL,
  "store" text NOT NULL,
  "charge_id" text NOT NULL,
  "subscription_external_id" text NOT NULL,
  "payment_intent_id" text,
  CONSTRAINT "store_charges_pkey" PRIMARY KEY("project_id","store","charge_id")
);--> statement-breakpoint
CREATE INDEX "store_charges_payment_intent" ON "store_charges" USING btree ("project_id","store","payment_intent_id");
