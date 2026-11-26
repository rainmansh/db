export const billingRecoveryStates = ["retrying", "action_required", "exhausted"] as const;
export type BillingRecoveryState = (typeof billingRecoveryStates)[number];

export const billingAccessModes = ["grace", "until", "retain", "stop"] as const;
export type BillingAccessMode = (typeof billingAccessModes)[number];

export type BillingRecovery = {
  state: BillingRecoveryState;
  access: BillingAccessMode;
  accessUntil: string | null;
  attempts: number;
  nextAttemptAt: string | null;
  failedAt: string | null;
  code: string | null;
};

export type BillingRecoveryInput = {
  state: BillingRecoveryState | "current";
  access?: BillingAccessMode;
  accessUntil?: string | null;
  attempts?: number;
  nextAttemptAt?: string | null;
  failedAt?: string | null;
  code?: string | null;
  advanceAttempt?: boolean;
};

export type BillingReconciliation =
  | { kind: "recovery"; billing: BillingRecoveryInput }
  | { kind: "status"; status: "paused" | "canceled" | "refunded" | "expired" };

const stores = ["stripe", "app_store", "play", "shopify", "gumroad"] as const;

type StoreSignal = {
  state?: BillingRecoveryInput["state"];
  access?: BillingAccessMode;
  status?: "paused" | "canceled" | "refunded" | "expired";
};

// Each store keeps its own charge and retry. The signal is the fact that store reports.
// Access is the rule that store documents for that fact.
const signals: Record<(typeof stores)[number], Record<string, StoreSignal>> = {
  stripe: {
    payment_failed: { state: "retrying", access: "grace" },
    payment_action_required: { state: "action_required", access: "grace" },
    unpaid: { state: "exhausted", access: "stop" },
    paid: { state: "current" },
    paused: { status: "paused" },
  },
  app_store: {
    grace_period: { state: "retrying", access: "until" },
    billing_retry: { state: "retrying", access: "stop" },
    grace_expired: { state: "retrying", access: "stop" },
    recovered: { state: "current" },
    expired: { status: "expired" },
    refunded: { status: "refunded" },
    revoked: { status: "refunded" },
  },
  play: {
    in_grace_period: { state: "retrying", access: "until" },
    on_hold: { state: "retrying", access: "stop" },
    pending: { status: "paused" },
    paused: { status: "paused" },
    recovered: { state: "current" },
    canceled: { status: "canceled" },
    revoked: { status: "refunded" },
    expired: { status: "expired" },
  },
  shopify: {
    attempt_failed: { state: "retrying", access: "grace" },
    action_required: { state: "action_required", access: "grace" },
    contract_failed: { state: "exhausted", access: "stop" },
    paid: { state: "current" },
    paused: { status: "paused" },
    canceled: { status: "canceled" },
    expired: { status: "expired" },
  },
  gumroad: {
    pending_failure: { state: "retrying", access: "retain" },
    payment_method: { state: "action_required", access: "retain" },
    failed_payment: { state: "exhausted", access: "stop" },
    pending_cancellation: { status: "canceled" },
    ended: { status: "expired" },
    refunded: { status: "refunded" },
    paid: { state: "current" },
  },
};

export function statusAfterCurrentSignal<Status extends string>(status: Status): Status | "active" {
  if (status === "past_due" || status === "unverified") return "active";
  return status;
}

export function reconcileBilling(input: {
  store: string;
  signal: string;
  accessUntil?: string | null;
  attempts?: number;
  nextAttemptAt?: string | null;
  code?: string | null;
}): BillingReconciliation {
  const store = stores.find((item) => item === input.store.trim());
  if (!store) throw new Error("Choose a store Rainman reconciles.");
  const signal = signals[store][input.signal.trim()];
  if (!signal) throw new Error("That billing signal is not one Rainman reconciles.");
  if (signal.status) return { kind: "status", status: signal.status };
  const state = signal.state ?? "current";
  const access = signal.access ?? (state === "exhausted" ? "stop" : "grace");
  if (access === "until" && !input.accessUntil) throw new Error("The grace period needs an end.");
  return {
    kind: "recovery",
    billing: {
      state,
      access,
      ...(access === "until" ? { accessUntil: input.accessUntil } : {}),
      ...(typeof input.attempts === "number"
        ? { attempts: input.attempts }
        : state === "current" || state === "exhausted"
          ? {}
          : { advanceAttempt: true }),
      ...(input.nextAttemptAt !== undefined ? { nextAttemptAt: input.nextAttemptAt } : {}),
      ...(input.code !== undefined ? { code: input.code } : {}),
    },
  };
}
