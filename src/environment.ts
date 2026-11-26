const environmentName = /^[a-z][a-z0-9_-]{0,31}$/;

/** The environment stored on a project row. The name has to be set. */
export function readProjectEnvironment(value: string | null | undefined): string {
  return projectEnvironment(value);
}

/** A config environment. The name is required. */
export function projectEnvironment(value: string | null | undefined): string {
  const environment = value?.trim().toLowerCase() ?? "";
  if (!environment) {
    throw new Error("Set environment to production, development, staging, or another short name.");
  }
  if (!environmentName.test(environment)) {
    throw new Error("environment is a short name such as production, development, or staging.");
  }
  return environment;
}

/** Production keeps the catalog id. Every other environment gets its own slug. */
export function projectSlugForEnvironment(catalogId: string, environment: string): string {
  if (environment === "production") return catalogId;
  return `${catalogId}--${environment}`;
}
