import { asc } from "drizzle-orm";
import { database } from "./context.ts";
import { readProjectEnvironment } from "./environment.ts";
import { projects } from "./schema.ts";

export async function listAllProjects() {
  const rows = await database
    .select({
      id: projects.id,
      organizationId: projects.organizationId,
      slug: projects.slug,
      name: projects.name,
      publicKey: projects.publicKey,
      createdAt: projects.createdAt,
      environment: projects.environment,
    })
    .from(projects)
    .orderBy(asc(projects.createdAt));
  return rows.map((row) => ({
    id: row.id,
    organizationId: row.organizationId,
    slug: row.slug,
    name: row.name,
    publicKey: row.publicKey,
    createdAt: row.createdAt,
    environment: readProjectEnvironment(row.environment),
  }));
}
