import { fixture, until } from "./harness.js";
import { db } from "../src/db.js";
await fixture(async (c, q, start) => {
  start();
  start();
  const t = performance.now();
  const job = await c.submit(q, { type: "sleep", payload: { ms: 5200 } });
  const accepted = performance.now() - t;
  await until(async () => (await c.get(job.id)).state === "completed");
  const observed = performance.now() - t;
  const samples: number[] = [];
  const begin = performance.now();
  await Promise.all(
    Array.from({ length: 10 }, async () => {
      for (let i = 0; i < 30; i++) {
        const s = performance.now();
        await c.submit(q, { type: "echo" });
        samples.push(performance.now() - s);
      }
    }),
  );
  const perSecond = 300000 / (performance.now() - begin);
  samples.sort((a, b) => a - b);
  console.log({
    transport: process.env.SDK_TRANSPORT ?? "fetch",
    accepted,
    observed,
    perSecond,
    p50: samples[149],
    p95: samples[284],
    p99: samples[296],
  });
  await until(
    async () =>
      (await c.metrics()).historyBacklog === 0 &&
      (
        await db.query(
          "SELECT id FROM jobs WHERE queue=$1 AND snapshot->>'state'='completed'",
          [q],
        )
      ).rowCount === 301,
  );
});
