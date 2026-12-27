import { safe } from "./json.js";
import { randomUUID } from "node:crypto";
import { setTimeout as wait } from "node:timers/promises";
import { close, env, redis, log } from "./db.js";
import { change, tick, name, type RecordJob } from "./engine.js";
import { pathToFileURL } from "node:url";
export type Handler = (
  data: Record<string, unknown>,
  ctx: { signal: AbortSignal; id: string; attempt: number },
) => Promise<unknown>;
import { notifications } from "./wake.js";
import { config } from "./policy.js";
export class PermanentError extends Error {}
const worker = (env.WORKER_ID || "worker") + "-" + randomUUID();
let active = 0;
async function execute(j: RecordJob, handlers: Map<string, Handler>) {
  active++;
  const start = performance.now();
  const context = { jobId: j.id, queue: j.queue, worker, attempt: j.attempt };
  log("started", context);
  const controller = new AbortController();
  const { signal } = controller;
  const update = (op: "beat" | "fail" | "done", arg = "") =>
    change(op, j.id, j.queue, j.token!, arg);
  let reason = "handler error";
  const beat = setInterval(() => {
    void update("beat")
      .then((ok) => {
        if (!ok) {
          reason = "ownership lost";
          controller.abort();
        }
      })
      .catch(() => {
        reason = "redis unavailable";
        controller.abort();
      });
  }, env.LEASE_MS / 3);
  const timer = setTimeout(() => {
    reason = "timeout";
    controller.abort();
  }, j.timeoutMs);
  try {
    const handle = handlers.get(j.type);
    if (!handle) {
      reason = "unknown handler";
      throw Error();
    }
    const output = await Promise.race([
      handle(JSON.parse(j.payload), { signal, id: j.id, attempt: j.attempt }),
      new Promise<never>((_, reject) =>
        signal.addEventListener("abort", () => reject(Error()), { once: true }),
      ),
    ]);
    const result = JSON.stringify(output ?? null);
    if (Buffer.byteLength(result) > 16384 || !safe(JSON.parse(result)))
      throw Error();
    if (await update("done", result))
      log("completed", { ...context, duration: performance.now() - start });
  } catch (e) {
    if (e instanceof PermanentError) reason = "permanent";
    log("failed", {
      ...context,
      category: reason,
      duration: performance.now() - start,
    });
    await update("fail", reason);
  } finally {
    active--;
    clearTimeout(timer);
    clearInterval(beat);
  }
}
export async function run(
  handlers: Map<string, Handler>,
  queue = name.parse(process.env.QUEUE ?? "default"),
) {
  name.parse(queue);
  await redis.connect();
  const hints = await notifications(queue);
  let stop = false;
  let nextRefresh = 0;
  async function register() {
    const settings = await config(queue);
    if (!settings) throw Error("unknown queue");
    const policyKey = "ns:q:" + queue + ":policy";
    await redis.eval(
      "local current=redis.call('GET',KEYS[1]); if not current or current==ARGV[1] then redis.call('SET',KEYS[1],ARGV[1],'EX',5) end",
      { keys: [policyKey], arguments: [JSON.stringify(settings)] },
    );
    await redis.set(
      "ns:w:" + worker,
      JSON.stringify({
        worker,
        queue,
        active,
        slots: env.CONCURRENCY,
        status: stop ? "draining" : active ? "active" : "idle",
        heartbeat: Date.now(),
      }),
      { EX: env.WORKER_TTL },
    );
  }
  for (const s of ["SIGTERM", "SIGINT"])
    process.once(s, () => {
      stop = true;
      void register().catch(() => {});
    });
  // Prime policy before slots make their first claim. The scheduler retries outages.
  await register().catch(() => log("registration_error"));
  async function loop(schedule: boolean) {
    while (!stop) {
      try {
        if (schedule) {
          if (Date.now() >= nextRefresh) {
            await register();
            nextRefresh = Date.now() + 1000;
          }
          await tick(queue);
          await wait(Math.min(250, env.LEASE_MS / 4));
        } else {
          const job = await change(
            "claim",
            "",
            queue,
            randomUUID(),
            worker,
            "registered",
          );
          if (job) await execute(job, handlers);
          else await hints.idle();
        }
      } catch {
        log("worker_error");
        await wait(500);
      }
    }
  }
  log("worker_ready", { worker, queue });
  await Promise.all([
    loop(true),
    ...Array.from({ length: env.CONCURRENCY }, () => loop(false)),
  ]);
  hints.close();
  await redis.del("ns:w:" + worker).catch(() => {});
  await close();
}
if (import.meta.url === pathToFileURL(process.argv[1]).href)
  await run(
    new Map<string, Handler>([
      ["echo", async (data) => data],
      [
        "sleep",
        async ({ ms }, { signal }) => {
          if (typeof ms !== "number" || ms < 0 || ms > 60000) throw Error();
          await wait(ms, null, { signal });
          return { slept: ms };
        },
      ],
    ]),
  );
