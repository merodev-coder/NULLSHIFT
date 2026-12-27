import { test } from "node:test";
import assert from "node:assert/strict";
import { transitions, policy } from "../src/policy.js";
import { isolated } from "../src/isolated.js";
import { Nullshift } from "../sdk/index.js";
test("every lifecycle edge", () => {
  const edges = [
    "pending processing",
    "pending cancelled",
    "processing completed",
    "processing failed",
    "processing cancelled",
    "failed retrying",
    "failed dead-lettered",
    "delayed delayed",
    "delayed pending",
    "delayed cancelled",
    "retrying pending",
    "retrying cancelled",
    "dead-lettered pending",
  ];
  for (const [from, to] of Object.entries(transitions))
    for (const state of Object.keys(transitions))
      assert.equal(
        (to as readonly string[]).includes(state),
        edges.includes(from + " " + state),
      );
});
test("reject invalid queue limits and retry ranges", () => {
  for (const x of [
    { completed: 0 },
    { jitter: 2 },
    { maxPending: -1 },
    { attempts: 13 },
    { backoff: "fast" },
  ])
    assert.equal(policy.safeParse(x).success, false);
});
test("terminate a stuck trusted handler", { timeout: 4000 }, async () => {
  const run = isolated("dist/tests/spin.js", "spin");
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 350);
  await assert.rejects(
    run({}, { signal: controller.signal, id: "fixture", attempt: 1 }),
    /isolated exit/,
  );
  clearTimeout(timer);
});
test("safe retry reuses idempotency key and cancellation is never retried", async (t) => {
  const keys: string[] = [];
  t.mock.method(
    globalThis,
    "fetch",
    async (_url: string, init: RequestInit) => {
      keys.push(new Headers(init.headers).get("Idempotency-Key") || "");
      return new Response("{}", {
        status: 503,
        headers: { "content-type": "application/json" },
      });
    },
  );
  const c = new Nullshift("http://localhost", "test", { retries: 1 });
  await assert.rejects(c.submit("q", { type: "echo" }), /503/);
  await assert.rejects(c.cancel("id"), /503/);
  assert.ok(keys[0]);
  assert.deepEqual(keys, [keys[0], keys[0], ""]);
});
