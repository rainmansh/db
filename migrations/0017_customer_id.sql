ALTER TABLE "app_users" RENAME TO "customers";
ALTER TABLE "customers" RENAME CONSTRAINT "app_users_project_id_id_pk" TO "customers_project_id_id_pk";
ALTER TABLE "events" RENAME COLUMN "user_id" TO "customer_id";
ALTER TABLE "assignments" RENAME COLUMN "user_id" TO "customer_id";
ALTER TABLE "customer_aliases" RENAME COLUMN "user_id" TO "customer_id";
ALTER INDEX "customer_aliases_user" RENAME TO "customer_aliases_customer";
