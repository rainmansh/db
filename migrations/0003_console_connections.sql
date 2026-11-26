CREATE TABLE "console_connections" (
  "id" text PRIMARY KEY NOT NULL,
  "organization_id" text NOT NULL,
  "name" text NOT NULL,
  "api_url" text NOT NULL,
  "secret_key" text NOT NULL,
	"created_at" text NOT NULL
);
--> statement-breakpoint
CREATE INDEX "console_connections_organization" ON "console_connections" USING btree ("organization_id");
