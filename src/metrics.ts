import { db, redis, env } from "./db.js";
export async function workers(allowed: string[] | null) {
  const result = [];
  for await (const keys of redis.scanIterator({
    MATCH: "ns:w:*",
    COUNT: 100,
  })) {
    if (!keys.length) continue;
    for (const raw of await redis.mGet(keys))
      if (raw?.startsWith("{")) {
        const w = JSON.parse(raw);
        if (!allowed || allowed.includes(w.queue)) result.push(w);
      }
  }
  return result;
}
export async function pressure() {
  const memory = Number(
    (await redis.info("memory")).match(/used_memory:(\d+)/)?.[1],
  );
  if (memory > env.MEMORY_MB * 1048576)
    await redis.set("ns:pressure", "1", { EX: 3 });
  return { memory, backlog: await redis.xLen("ns:events") };
}
export async function metrics() {
  const { memory, backlog } = await pressure();
  const first = (await redis.xRange("ns:events", "-", "+", { COUNT: 1 }))[0];
  const depths: Record<string, number> = {
    ready: 0,
    due: 0,
    leases: 0,
    dead: 0,
  };
  for (const { name } of (await db.query("SELECT name FROM queues")).rows) {
    const keys = Object.keys(depths);
    const values = await Promise.all(
      keys.map((k) => redis.zCard("ns:q:" + name + ":" + k)),
    );
    keys.forEach((k, i) => (depths[k] += values[i]));
  }
  return {
    transitions: await redis.hGetAll("ns:metrics"),
    historyBacklog: backlog,
    timing: await redis.hGetAll("ns:timing"),
    gauges: {
      ...depths,
      workers: (await workers(null)).length,
      redisBytes: memory,
      lagMs: first
        ? Math.max(0, Date.now() - Number(first.id.split("-")[0]))
        : 0,
    },
  };
}
export function prometheus(data: Awaited<ReturnType<typeof metrics>>) {
  const lines = ["nullshift_history_backlog " + data.historyBacklog];
  for (const [k, v] of Object.entries({
    ...data.transitions,
    ...data.gauges,
    ...data.timing,
  }))
    lines.push("nullshift_" + k.replace(/[^a-zA-Z0-9_]/g, "_") + " " + v);
  return lines.join("\n") + "\n";
}
