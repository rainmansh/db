UPDATE "projects" SET "environment" = 'production' WHERE "environment" = 'live';--> statement-breakpoint
UPDATE "projects" SET "environment" = 'development' WHERE "environment" = 'sandbox';--> statement-breakpoint
UPDATE "projects" AS project
SET "slug" = regexp_replace(project."slug", '--sandbox$', '--development')
WHERE project."environment" = 'development'
  AND project."slug" LIKE '%--sandbox'
  AND NOT EXISTS (
    SELECT 1 FROM "projects" AS other
    WHERE other."organization_id" = project."organization_id"
      AND other."slug" = regexp_replace(project."slug", '--sandbox$', '--development')
      AND other."id" <> project."id"
  );--> statement-breakpoint
ALTER TABLE "projects" ALTER COLUMN "environment" SET DEFAULT 'production';
