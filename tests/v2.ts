import { fixture, until } from "./harness.js";
import { Nullshift } from "../sdk/index.js";
import { db, redis } from "../src/db.js";
import { get, change } from "../src/engine.js";
import { drain } from "../src/history.js";
import { randomBytes, createHash, randomUUID } from "node:crypto";
import assert from "node:assert/strict";
await fixture(async (c, q, start, url, restart, interruptResponse) => {
  await interruptResponse();
  await redis.connect();
  const key = randomBytes(32).toString("hex");
  const digest = createHash("sha256").update(key).digest("hex");
  const other = q + "b";
  await c.create(other);
  const restricted = new Nullshift(url + "/api/v2", key);
  const echo = { type: "echo" };
  await db.query(
    "INSERT INTO api_keys(digest,allowed,scopes) VALUES($1,$2,$3)",
    [digest, [q], ["jobs:read", "jobs:replay", "queues:read"]],
  );
  try {
    const hidden = await c.submit(other, echo);
    const visible = await c.submit(q, echo);
    assert.deepEqual(
      (await restricted.queues()).map((x) => x.name),
      [q],
    );
    assert.equal((await restricted.get(visible.id)).state, "pending");
    for (const task of [
      () => restricted.get(hidden.id),
      () => restricted.history(hidden.id),
      () => restricted.cancel(visible.id),
      () => restricted.replay(hidden.id),
      () => restricted.list(other),
      () => restricted.submit(q, echo),
      () => restricted.metrics(),
      () => restricted.change("replay", [hidden.id]),
    ])
      await assert.rejects(task(), /403/);
    assert.equal(
      (
        await fetch(url + "/jobs/" + visible.id + "/%63ancel", {
          method: "POST",
          headers: { authorization: "Bearer " + key },
        })
      ).status,
      403,
    );
    await db.query("UPDATE api_keys SET expires=now() WHERE digest=$1", [
      digest,
    ]);
    await assert.rejects(restricted.get(visible.id), /401/);
    await db.query("UPDATE api_keys SET expires=NULL WHERE digest=$1", [
      digest,
    ]);
    const bucket = "ns:limit:" + digest;
    await redis.set(bucket, "4999", { EX: 60 });
    await restricted.get(visible.id);
    await assert.rejects(restricted.get(visible.id), /429/);
    assert.equal(await redis.get(bucket), "5001");
    await redis.del(bucket);
    await Promise.all(
      Array.from({ length: 12 }, () => restricted.get(visible.id)),
    );
    assert.equal(await redis.get(bucket), "12");
    await db.query("UPDATE api_keys SET revoked=now() WHERE digest=$1", [
      digest,
    ]);
    await assert.rejects(restricted.get(visible.id), /401/);
    console.log(
      "PASS concurrent quota accounting and immediate key revocation",
    );
    await c.cancel(hidden.id);
    await c.cancel(visible.id);
    console.log(
      "PASS scoped V2 keys, direct and encoded paths, expiry, bulk authorization",
    );
  } finally {
    await db.query("DELETE FROM api_keys WHERE digest=$1", [digest]);
  }
  await c.configure(q, {
    executionPaused: true,
    maxPending: 2,
    maxConcurrent: 1,
    attempts: 2,
    backoff: "fixed",
    baseMs: 75,
    capMs: 75,
    fairEvery: 2,
  });
  const pair = await c.bulk(q, [echo, echo], "pair");
  await assert.rejects(c.submit(q, echo), /429/);
  assert.deepEqual(
    (await c.bulk(q, [echo, echo], "pair")).map((x) => x.id),
    pair.map((x) => x.id),
  );
  assert.equal(await change("claim", "", q, "a", "test"), null);
  await c.configure(q, { executionPaused: false });
  const a = await change("claim", "", q, "a", "test");
  assert.equal(a?.id, pair[0].id);
  assert.equal(await change("claim", "", q, "b", "test"), null);
  assert.ok(await change("done", a!.id, q, "a", "{}"));
  assert.equal(await change("done", a!.id, q, "a", "{}"), null);
  await c.change("cancel", [pair[1].id]);
  await c.configure(q, { maxPending: 50, completed: 1, idempotency: 1 });
  const low = await c.submit(q, echo);
  const high = await c.submit(q, { ...echo, priority: 9 });
  assert.equal((await change("claim", "", q, "fair", "test"))?.id, low.id);
  await c.change("cancel", [low.id, high.id]);
  console.log(
    "PASS duplicate acknowledgment, FIFO, fairness, capacity, execution pause and concurrency",
  );
  const pressureKey = "ns:q:" + q + ":ready";
  const ghost = "00000000000000000000:" + randomUUID();
  await redis.zAdd(pressureKey, { score: -10, value: ghost });
  try {
    await assert.rejects(
      change("claim", "", q, "a", "test"),
      /inconsistent ready/,
    );
    assert.equal(await redis.zScore(pressureKey, ghost), -10);
  } finally {
    await redis.zRem(pressureKey, ghost);
  }
  const parent = await c.submit(q, echo);
  const child = await c.submit(q, { ...echo, dependsOn: parent.id });
  const failed = await c.submit(q, { type: "absent" });
  const blocked = await c.submit(q, { ...echo, dependsOn: failed.id });
  await assert.rejects(
    c.submit(q, { ...echo, dependsOn: randomUUID() }),
    /409/,
  );
  start();
  start();
  assert.equal((await c.wait(child.id)).state, "completed");
  assert.equal((await c.wait(blocked.id)).state, "cancelled");
  assert.equal((await c.get(failed.id)).attempt, 2);
  assert.ok((await c.workers()).length);
  await until(async () => !(await get(child.id)));
  assert.equal((await c.get(child.id)).state, "completed");
  assert.ok(
    (await c.snapshots(q, "completed")).items.some((x) => x.id === child.id),
  );
  console.log(
    "PASS dependency outcomes, fixed retries, worker discovery, snapshot-checked archival and fallback",
  );
  await c.configure(q, { idempotency: 60 });
  const pending = await c.submit(
    q,
    { type: "sleep", payload: { ms: 1600 } },
    "restart",
  );
  await until(async () => (await c.get(pending.id)).state === "processing");
  await restart();
  assert.equal(
    (await c.submit(q, { type: "sleep", payload: { ms: 1600 } }, "restart")).id,
    pending.id,
  );
  assert.equal((await c.wait(pending.id)).state, "completed");
  await until(async () => (await c.history(pending.id)).length >= 3);
  console.log(
    "PASS API and projector restart during work and duplicate HTTP retry",
  );
  const archived = await c.get(child.id);
  await db.query("UPDATE jobs SET archived=NULL WHERE id=$1", [archived.id]);
  await redis.zAdd("ns:archiving", {
    score: archived.version,
    value: archived.id,
  });
  assert.equal((await c.get(child.id)).state, "completed");
  await until(
    async () => (await redis.zScore("ns:archiving", child.id)) === null,
  );
  const stream = "test:" + randomUUID();
  const event = {
    job: JSON.stringify({
      id: parent.id,
      queue: q,
      state: "pending",
      version: 1,
      payload: "{}",
    }),
    reason: "",
  };
  await redis.xAdd(stream, "*", event);
  await drain(stream);
  assert.equal((await c.get(parent.id)).state, "completed");
  const bad = await redis.xAdd(stream, "*", { job: "{" });
  await assert.rejects(drain(stream));
  assert.equal(await redis.xLen(stream), 1);
  await db.query(
    "INSERT INTO projection_repairs(stream_id,replacement) VALUES($1,$2)",
    [bad, event],
  );
  try {
    await drain(stream);
    assert.equal(await redis.xLen(stream), 0);
  } finally {
    await db.query("DELETE FROM projection_repairs WHERE stream_id=$1", [bad]);
  }
  console.log(
    "PASS stale stream replay, malformed event preservation and repair",
  );
});
