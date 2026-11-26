import assert from "node:assert/strict";
import test from "node:test";
import { reconcileBilling, statusAfterCurrentSignal } from "./billing.ts";

test("each store signal reconciles to the access rule that store documents", () => {
  assert.equal(reconcileBilling({ store: "stripe", signal: "payment_failed" }).kind, "recovery");
  const stripe = reconcileBilling({ store: "stripe", signal: "payment_failed", attempts: 2, code: "insufficient_funds" });
  assert.equal(stripe.kind, "recovery");
  if (stripe.kind === "recovery") {
    assert.equal(stripe.billing.state, "retrying");
    assert.equal(stripe.billing.access, "grace");
    assert.equal(stripe.billing.attempts, 2);
  }

  const appleGrace = reconcileBilling({
    store: "app_store",
    signal: "grace_period",
    accessUntil: "2026-11-16T00:00:00.000Z",
  });
  assert.equal(appleGrace.kind, "recovery");
  if (appleGrace.kind === "recovery") assert.equal(appleGrace.billing.access, "until");

  const appleRetry = reconcileBilling({ store: "app_store", signal: "billing_retry" });
  assert.equal(appleRetry.kind, "recovery");
  if (appleRetry.kind === "recovery") {
    assert.equal(appleRetry.billing.state, "retrying");
    assert.equal(appleRetry.billing.access, "stop");
  }

  const hold = reconcileBilling({ store: "play", signal: "on_hold" });
  assert.equal(hold.kind, "recovery");
  if (hold.kind === "recovery") assert.equal(hold.billing.access, "stop");

  const playGrace = reconcileBilling({ store: "play", signal: "in_grace_period", accessUntil: "2026-11-04T00:00:00.000Z" });
  assert.equal(playGrace.kind, "recovery");
  if (playGrace.kind === "recovery") assert.equal(playGrace.billing.access, "until");

  const shop = reconcileBilling({ store: "shopify", signal: "attempt_failed" });
  assert.equal(shop.kind, "recovery");
  if (shop.kind === "recovery") assert.equal(shop.billing.access, "grace");
  assert.equal(reconcileBilling({ store: "shopify", signal: "contract_failed" }).kind, "recovery");
  assert.equal(reconcileBilling({ store: "shopify", signal: "canceled" }).kind, "status");

  const gumroad = reconcileBilling({ store: "gumroad", signal: "pending_failure" });
  assert.equal(gumroad.kind, "recovery");
  if (gumroad.kind === "recovery") assert.equal(gumroad.billing.access, "retain");
  const card = reconcileBilling({ store: "gumroad", signal: "payment_method" });
  assert.equal(card.kind, "recovery");
  if (card.kind === "recovery") assert.equal(card.billing.state, "action_required");
  assert.deepEqual(reconcileBilling({ store: "gumroad", signal: "failed_payment" }).kind, "recovery");
  assert.equal(reconcileBilling({ store: "gumroad", signal: "refunded" }).kind, "status");

  assert.deepEqual(reconcileBilling({ store: "play", signal: "paused" }), { kind: "status", status: "paused" });
  assert.deepEqual(reconcileBilling({ store: "app_store", signal: "revoked" }), { kind: "status", status: "refunded" });
});

test("a collected payment opens an unverified or past-due contract", () => {
  assert.equal(statusAfterCurrentSignal("unverified"), "active");
  assert.equal(statusAfterCurrentSignal("past_due"), "active");
  assert.equal(statusAfterCurrentSignal("trialing"), "trialing");
});

test("a store grace period names its end", () => {
  assert.throws(() => reconcileBilling({ store: "app_store", signal: "grace_period" }), /grace period/);
  assert.throws(() => reconcileBilling({ store: "play", signal: "mystery" }), /not one Rainman reconciles/);
});
