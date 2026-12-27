import { randomUUID } from "node:crypto";
import { setTimeout as wait } from "node:timers/promises";
import { connect, close, env, redis, log } from "./db.js";
import { change, tick, name, type RecordJob } from "./engine.js";
import { pathToFileURL } from "node:url";
export type Handler = (
  data: Record<string, unknown>,
  ctx: { signal: AbortSignal; id: string; attempt: number },
) => Promise<unknown>;
const worker = randomUUID();
async function execute(j: RecordJob, handlers: Map<string, Handler>) {
  const controller = new AbortController();
  const { signal } = controller;
  const update = (op: string, arg = "") =>
    change(op, j.id, j.queue, j.token!, arg);
  let reason = "handler error";
  const beat = setInterval(() => {
    void update("beat")
      .then((ok) => {
        if (!ok) controller.abort();
      })
      .catch(() => controller.abort());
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
    if (
      Buffer.byteLength(result) > 16384 ||
      JSON.stringify(JSON.parse(result)).includes("\\u0000")
    )
      throw Error();
    await update("done", result);
  } catch {
    await update("fail", reason);
  } finally {
    clearTimeout(timer);
    clearInterval(beat);
  }
}
export async function run(
  handlers: Map<string, Handler>,
  queue = name.parse(process.env.QUEUE ?? "default"),
) {
  await connect();
  let stop = false;
  for (const s of ["SIGTERM", "SIGINT"])
    process.once(s, () => {
      stop = true;
    });
  async function loop(schedule: boolean) {
    while (!stop) {
      try {
        if (schedule) {
          await redis.set("ns:w:" + worker, queue, { PX: env.LEASE_MS });
          await tick(queue);
          await wait(Math.min(250, env.LEASE_MS / 4));
        } else {
          const job = await change("claim", "", queue, randomUUID(), worker);
          if (job) await execute(job, handlers);
          else await wait(75);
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
