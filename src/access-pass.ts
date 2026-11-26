import { createHmac, timingSafeEqual } from "node:crypto";

export type AccessPassEntitlement = {
  id: string;
  type: "boolean" | "number" | "enum";
  value: number | string | null;
  expiresAt: string | null;
};

export type AccessPass = {
  projectId: string;
  customerId: string;
  organizationId: string | null;
  access: AccessPassEntitlement[];
  exp: number;
};

export const accessPassTtlSeconds = 5 * 60;

export function signAccessPass(secret: string, pass: AccessPass) {
  const body = Buffer.from(JSON.stringify(pass)).toString("base64url");
  const signature = createHmac("sha256", secret).update(body).digest("base64url");
  return {
    token: `${body}.${signature}`,
    expiresAt: new Date(pass.exp * 1000).toISOString(),
  };
}

export function verifyAccessPass(secret: string, token: string, now = Date.now()): AccessPass | null {
  const parts = token.split(".");
  if (parts.length !== 2) return null;
  const [body, signature] = parts;
  if (!body || !signature) return null;
  const expected = createHmac("sha256", secret).update(body).digest("base64url");
  if (!safeEqual(expected, signature)) return null;
  try {
    const parsed = JSON.parse(Buffer.from(body, "base64url").toString("utf8")) as Partial<AccessPass>;
    if (!parsed || typeof parsed.projectId !== "string" || typeof parsed.customerId !== "string") return null;
    if (typeof parsed.exp !== "number" || parsed.exp * 1000 <= now) return null;
    if (!Array.isArray(parsed.access)) return null;
    return {
      projectId: parsed.projectId,
      customerId: parsed.customerId,
      organizationId: typeof parsed.organizationId === "string" ? parsed.organizationId : null,
      access: parsed.access.flatMap((item) => {
        if (!item || typeof item !== "object") return [];
        const record = item as Partial<AccessPassEntitlement>;
        if (typeof record.id !== "string") return [];
        if (record.type !== "boolean" && record.type !== "number" && record.type !== "enum") return [];
        const value = typeof record.value === "number" || typeof record.value === "string" ? record.value : null;
        const expiresAt = typeof record.expiresAt === "string" ? record.expiresAt : null;
        return [{ id: record.id, type: record.type, value, expiresAt }];
      }),
      exp: parsed.exp,
    };
  } catch {
    return null;
  }
}

function safeEqual(expected: string, actual: string) {
  const left = Buffer.from(expected);
  const right = Buffer.from(actual);
  if (left.length !== right.length) return false;
  return timingSafeEqual(left, right);
}
