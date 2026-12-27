import { fixture, until } from "./harness.js";
import { db } from "../src/db.js";
import assert from "node:assert/strict";
await fixture(async (c, q, start) => {
  start();
  start();
  await until(
    async () => (await c.workers()).filter((x) => x.queue === q).length >= 2,
  );
  const jobs = Array.from({ length: 20 }, () => ({ type: "echo" }));
  const samples: number[] = [],
    ids = new Set<string>();
  const t = performance.now();
  await Promise.all(
    Array.from({ length: 5 }, async () => {
      for (let i = 0; i < 20; i++) {
        const begin = performance.now();
        const rows = await c.bulk(q, jobs);
        samples.push(performance.now() - begin);
        for (const j of rows) ids.add(j.id);
      }
    }),
  );
  const submitted = performance.now() - t;
  assert.equal(ids.size, 2000);
  await until(
    async () =>
      (
        await db.query(
          "select count(*)::int n from jobs where queue=$1 and snapshot->>'state'='completed'",
          [q],
        )
      ).rows[0].n === 2000,
    60000,
  );
  samples.sort((a, b) => a - b);
  console.log({
    accepted: ids.size,
    jobsPerSecond: 2000000 / submitted,
    batchP95: samples[94],
    projectedMs: performance.now() - t,
  });
});
