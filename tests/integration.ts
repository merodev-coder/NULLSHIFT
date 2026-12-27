import assert from "node:assert/strict";
import { fixture, until } from "./harness.js";
await fixture(async (c, q, start, url) => {
  assert.equal((await fetch(url + "/queues")).status, 401);
  const echo = { type: "echo", payload: { ok: true } };
  await assert.rejects(c.submit(q, { ...echo, priority: 10 }), /400/);
  await c.pause(q);
  await assert.rejects(c.submit(q, echo), /409/);
  await c.pause(q, false);
  const jobs = await Promise.all(
    Array.from({ length: 20 }, () => c.submit(q, echo, "same")),
  );
  assert.equal(new Set(jobs.map((j) => j.id)).size, 1);
  await assert.rejects(c.submit(q, { type: "sleep" }, "same"), /409/);
  const cancelled = await c.submit(q, { ...echo, delayMs: 5000 });
  assert.equal((await c.cancel(cancelled.id)).state, "cancelled");
  const slow = await c.submit(q, {
    type: "sleep",
    payload: { ms: 1700 },
    priority: 9,
  });
  const p = start();
  const state = async (id: string, s: string) => (await c.get(id)).state === s;
  await until(() => state(slow.id, "processing"));
  p.kill("SIGKILL");
  start();
  start();
  await until(() => state(slow.id, "completed"), 15000);
  assert.equal((await c.get(slow.id)).attempt, 2);
  const bad = await c.submit(q, {
    type: "sleep",
    payload: { ms: 500 },
    timeoutMs: 50,
    attempts: 1,
  });
  await until(() => state(bad.id, "dead-lettered"));
  assert.ok((await c.list(q, "dead")).includes(bad.id));
  await c.replay(bad.id);
  const schedule = await c.submit(q, { ...echo, everyMs: 1000 });
  await until(async () =>
    (await c.history(schedule.id)).some((h) => h.event.reason === "occurrence"),
  );
  await c.cancel(schedule.id);
  const batch = await Promise.all(
    Array.from({ length: 40 }, () => c.submit(q, echo)),
  );
  await until(async () =>
    (await Promise.all(batch.map((j) => state(j.id, "completed")))).every(
      Boolean,
    ),
  );
  await until(async () => (await c.metrics()).historyBacklog === 0);
  for (const j of batch) {
    assert.deepEqual((await c.get(j.id)).result, echo.payload);
    assert.deepEqual(
      (await c.history(j.id)).map((h) => h.event.state),
      ["pending", "processing", "completed"],
    );
  }
  console.log(
    "PASS auth, validation, pause, deduplication, cancellation, crash recovery, timeout, replay, recurrence, distributed claims and history",
  );
});
