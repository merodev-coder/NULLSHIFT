import { fixture, until } from "./harness.js";
import { db, redis } from "../src/db.js";
import { setTimeout as wait } from "node:timers/promises";
await fixture(async (c, q, start) => {
  await redis.connect();
  const info = async (k: string) =>
    Number((await redis.info()).match(new RegExp(k + ":([0-9]+)"))?.[1]);
  const count = () => info("total_commands_processed");
  const workers = Number(process.env.WORKERS || 2);
  for (let i = 0; i < workers; i++) start();
  await wait(1800);
  const before = await count();
  await wait(3000);
  const initial = await count();
  const probe = await c.submit(q, { type: "echo" });
  await until(async () => (await c.history(probe.id)).length === 3);
  const h = await c.history(probe.id);
  console.log({
    workers,
    idleCommands: initial - before,
    probeWait: h[1].event.at - h[0].event.at,
  });
  const t = performance.now();
  let peak = 0,
    lagMs = 0;
  const times: number[] = [];
  const n = Number(process.env.ROUNDS || 100);
  await Promise.all(
    Array.from({ length: 20 }, async () => {
      for (let i = 0; i < n; i++) {
        const s = performance.now();
        await c.submit(q, {
          type: i % 10 === 0 ? "missing" : i % 5 ? "echo" : "sleep",
          payload: { ms: 15 },
          attempts: 1,
          priority: i % 4,
          delayMs: i % 7 ? 0 : 100,
        });
        times.push(performance.now() - s);
        if (i % 20 === 0) {
          const m = await c.metrics();
          peak = Math.max(peak, m.historyBacklog);
          lagMs = Math.max(lagMs, m.gauges.lagMs);
        }
      }
    }),
  );
  const submitted = performance.now() - t;
  await until(
    async () =>
      (
        await db.query(
          "select count(*)::int n from jobs where queue=$1 and snapshot->>'state' in ('completed','dead-lettered')",
          [q],
        )
      ).rows[0].n ===
      20 * n + 1,
    120000,
  );
  const elapsed = performance.now() - t;
  times.sort((a, b) => a - b);
  console.log({
    jobs: times.length,
    submitted,
    elapsed,
    peak,
    lagMs,
    commands: (await count()) - initial,
    redisBytes: await info("used_memory"),
    percentiles: [0.5, 0.95, 0.99].map(
      (p) => times[Math.ceil(p * times.length) - 1],
    ),
  });
  console.log(
    (
      await db.query(
        `with d as (select job_id, min((event->>'at')::bigint) filter(where event->>'state'='processing') as claimed,min((event->>'at')::bigint) as created,max((event->>'at')::bigint) as ended from history join jobs on jobs.id=job_id where queue=$1 group by job_id) select avg(claimed-created)::float as wait,avg(ended-claimed)::float as execution from d`,
        [q],
      )
    ).rows,
  );
});
