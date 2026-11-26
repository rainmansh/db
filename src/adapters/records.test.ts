import assert from "node:assert/strict";
import test from "node:test";
import { sql } from "drizzle-orm";
import { drizzleAdapter } from "./drizzle.ts";
import { openPostgres } from "./postgres.ts";

const url = process.env.RAINMAN_TEST_DATABASE_URL ?? "postgresql://rainman:rainman@127.0.0.1:5433/rainman_test";

test("the adapter creates, finds, updates, counts, and rolls a record back", async () => {
  const opened = openPostgres(url, 1);
  try {
    const [named] = await opened.database.execute<{ name: string }>(sql`select current_database() as name`);
    assert.equal(named?.name, "rainman_test");
    const adapter = drizzleAdapter(opened.database, { provider: "pg" });
    const id = "adapter-record-test";
    const data = {
      id,
      organizationId: "adapter-org",
      slug: "adapter-record",
      name: "Record",
      publicKey: "pk_adapter_record",
      body: "{}",
      createdAt: "2026-01-01T00:00:00.000Z",
    };
    await adapter.delete({ model: "projects", where: [{ field: "id", value: id }] });
    const created = await adapter.create<{ name: string }>({ model: "projects", data });
    assert.equal(created.name, "Record");
    const found = await adapter.findOne<{ name: string }>({
      model: "projects",
      where: [{ field: "id", value: id }],
      select: ["name"],
    });
    assert.equal(found?.name, "Record");
    const listed = await adapter.findMany<{ id: string }>({
      model: "projects",
      where: [{ field: "slug", value: "adapter", operator: "starts_with" }],
      sortBy: { field: "name", direction: "asc" },
    });
    assert.equal(listed.some((row) => row.id === id), true);
    assert.equal(await adapter.update({ model: "projects", where: [], update: { name: "Nope" } }), null);
    assert.equal(await adapter.deleteMany({ model: "projects", where: [] }), 0);
    await adapter.update({ model: "projects", where: [{ field: "id", value: id }], update: { name: "Updated" } });
    assert.equal(await adapter.count({ model: "projects", where: [{ field: "name", value: "Updated" }] }), 1);

    await adapter
      .transaction(async () => {
        await adapter.update({ model: "projects", where: [{ field: "id", value: id }], update: { name: "Rolled" } });
        const pending = await adapter.findOne<{ name: string }>({ model: "projects", where: [{ field: "id", value: id }] });
        assert.equal(pending?.name, "Rolled");
        throw new Error("rollback");
      })
      .catch((error: Error) => assert.equal(error.message, "rollback"));
    const kept = await adapter.findOne<{ name: string }>({ model: "projects", where: [{ field: "id", value: id }] });
    assert.equal(kept?.name, "Updated");

    await adapter.transaction(async (trx) => {
      await trx.update({ model: "projects", where: [{ field: "id", value: id }], update: { name: "Kept" } });
    });
    const renamed = await adapter.findOne<{ name: string }>({ model: "projects", where: [{ field: "id", value: id }] });
    assert.equal(renamed?.name, "Kept");
    assert.equal(await adapter.deleteMany({ model: "projects", where: [{ field: "id", value: id }] }), 1);
    assert.equal(await adapter.findOne({ model: "projects", where: [{ field: "id", value: id }] }), null);
  } finally {
    await opened.database.execute(sql`delete from projects where id = 'adapter-record-test'`).catch(() => undefined);
    await opened.close();
  }
});
