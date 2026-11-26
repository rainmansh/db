import type { BillingRecovery } from "./billing.ts";

export type AccessChangeNotice = {
  projectId: string;
  id: string;
  customerId: string;
  createdAt: string;
  previous: unknown;
  next: unknown;
};

export type AccessChangeListener = (event: AccessChangeNotice) => Promise<void> | void;

export type SubscriptionSnapshot = {
  store: string;
  externalId: string;
  status: string;
  currentPeriodEnd: string | null;
  cancelAtPeriodEnd: boolean;
  items: Array<{ priceId: string; quantity: number }>;
  pendingItems: Array<{ priceId: string; quantity: number }>;
  recovery: BillingRecovery | null;
};

export type SubscriptionChangeNotice = {
  projectId: string;
  customerId: string;
  previous: SubscriptionSnapshot | null;
  next: SubscriptionSnapshot;
};

export type SubscriptionChangeListener = (event: SubscriptionChangeNotice) => Promise<void> | void;

