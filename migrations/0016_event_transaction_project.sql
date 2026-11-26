DROP INDEX IF EXISTS "events_transaction";
CREATE UNIQUE INDEX "events_transaction" ON "events" ("project_id", "transaction_id") WHERE "transaction_id" IS NOT NULL;
