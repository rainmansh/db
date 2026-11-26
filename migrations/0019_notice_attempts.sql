ALTER TABLE "notice_outbox" ADD COLUMN "attempts" integer DEFAULT 0 NOT NULL;--> statement-breakpoint
ALTER TABLE "notice_outbox" ADD COLUMN "last_error" text;