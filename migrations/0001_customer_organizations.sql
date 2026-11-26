CREATE TABLE "customer_members" (
	"project_id" text NOT NULL,
	"organization_id" text NOT NULL,
	"user_id" text NOT NULL,
	"role" text NOT NULL,
	"created_at" text NOT NULL,
	CONSTRAINT "customer_members_project_id_organization_id_user_id_pk" PRIMARY KEY("project_id","organization_id","user_id")
);
--> statement-breakpoint
ALTER TABLE "app_users" ADD COLUMN "kind" text DEFAULT 'user' NOT NULL;--> statement-breakpoint
CREATE INDEX "customer_members_user" ON "customer_members" USING btree ("project_id","user_id");