import express, { type ErrorRequestHandler } from "express";
import { createHash } from "node:crypto";
import { z } from "zod";
import { db, redis, connect, close, log, env } from "./db.js";
import { name, input, get, change, submit, expose } from "./engine.js";
import { drain } from "./history.js";
const app = express();
app.disable("x-powered-by");
app.use((req, res, next) => {
  const start = performance.now();
  res.set("Cache-Control", "no-store");
  res.on("finish", () =>
    log("http", {
      status: res.statusCode,
      ms: Math.round(performance.now() - start),
    }),
  );
  next();
});
app.get("/health", async (_, res) => {
  try {
    await Promise.all([redis.ping(), db.query("SELECT 1 FROM queues LIMIT 1")]);
    res.json({ ok: true });
  } catch {
    res.status(503).json({ ok: false });
  }
});
async function allowed(key: string, max: number) {
  return (
    Number(
      await redis.eval(
        "local n=redis.call('INCR',KEYS[1]); if n==1 then redis.call('EXPIRE',KEYS[1],60) end; return n",
        { keys: ["ns:limit:" + key] },
      ),
    ) <= max
  );
}
app.use(async (req, res, next) => {
  if (!(await allowed("ip:" + req.ip, env.RATE_LIMIT * 5)))
    return res.sendStatus(429);
  const key = /^Bearer ([0-9a-f]{64})$/.exec(
    req.get("authorization") || "",
  )?.[1];
  const digest = createHash("sha256")
    .update(key || "")
    .digest("hex");
  if (
    !key ||
    !(await db.query("SELECT 1 FROM api_keys WHERE digest=$1", [digest]))
      .rowCount
  )
    return res.sendStatus(401);
  if (!(await allowed(digest, env.RATE_LIMIT))) return res.sendStatus(429);
  next();
});
app.use(express.json({ limit: "32kb", inflate: false }));
app.get("/queues", async (_, res) =>
  res.json((await db.query("SELECT * FROM queues ORDER BY name")).rows),
);
app.post("/queues", async (req, res) => {
  const { name: q, paused } = z
    .strictObject({ name, paused: z.boolean().default(false) })
    .parse(req.body);
  const row = await db.query(
    "INSERT INTO queues(name,config) VALUES($1,$2) ON CONFLICT DO NOTHING",
    [q, { paused }],
  );
  res.sendStatus(row.rowCount ? 201 : 409);
});
app.use("/queues/:queue", async (req, res, next) => {
  const queue = name.parse(req.params.queue);
  const row = await db.query("SELECT config FROM queues WHERE name=$1", [
    queue,
  ]);
  if (!row.rowCount) return res.sendStatus(404);
  res.locals.queue = queue;
  res.locals.paused = row.rows[0].config.paused;
  next();
});
app.patch("/queues/:queue", async (req, res) => {
  const data = z.strictObject({ paused: z.boolean() }).parse(req.body);
  await db.query("UPDATE queues SET config=$2 WHERE name=$1", [
    res.locals.queue,
    data,
  ]);
  res.json(data);
});
app.post("/queues/:queue/jobs", async (req, res) => {
  if (res.locals.paused) return res.sendStatus(409);
  const data = input.parse(req.body);
  if (!safe(data.payload)) return res.sendStatus(400);
  const key = name.optional().parse(req.get("Idempotency-Key"));
  const j = await submit(res.locals.queue, data, key);
  if (!j) return res.sendStatus(409);
  res.status(202).json(expose(j));
});
function safe(x: unknown, depth = 0): boolean {
  if (depth > 32) return false;
  if (typeof x === "string") return !x.includes("\0") && x.isWellFormed();
  if (typeof x === "number") return Number.isFinite(x);
  return (
    !x ||
    typeof x !== "object" ||
    Object.entries(x).every(([k, v]) => safe(k) && safe(v, depth + 1))
  );
}
const page = z.coerce.number().int().min(0).max(10000000).default(0);
app.get("/queues/:queue/jobs", async (req, res) => {
  const start = page.parse(req.query.offset);
  const index = z.enum(["all", "dead"]).default("all").parse(req.query.index);
  res.json(
    await redis.zRange(
      "ns:q:" + res.locals.queue + ":" + index,
      start,
      start + 99,
      { REV: true },
    ),
  );
});
app.use("/jobs/:id", async (req, res, next) => {
  const j = await get(z.uuid().parse(req.params.id));
  if (!j) return res.sendStatus(404);
  res.locals.job = j;
  next();
});
app.get("/jobs/:id", (_, res) => res.json(expose(res.locals.job)));
app.get("/jobs/:id/history", async (req, res) =>
  res.json(
    (
      await db.query(
        "SELECT version,event FROM history WHERE job_id=$1 ORDER BY version LIMIT 100 OFFSET $2",
        [req.params.id, page.parse(req.query.offset)],
      )
    ).rows,
  ),
);
app.post("/jobs/:id/:action", async (req, res) => {
  const action = z.enum(["cancel", "replay"]).parse(req.params.action);
  const j = await change(action, req.params.id, res.locals.job.queue);
  if (!j) return res.sendStatus(409);
  res.json(expose(j));
});
app.get("/metrics", async (_, res) => {
  res.json({
    transitions: await redis.hGetAll("ns:metrics"),
    historyBacklog: await redis.xLen("ns:events"),
  });
});
app.use((_, res) => res.sendStatus(404));
const errors: ErrorRequestHandler = (err, _, res, next) => {
  if (res.headersSent) return next(err);
  const code =
    err instanceof z.ZodError
      ? 400
      : [400, 413, 415].includes(err.status)
        ? err.status
        : 503;
  res.sendStatus(code);
};
app.use(errors);
await connect();
const server = app.listen(env.PORT, "127.0.0.1", () =>
  log("listening", { port: env.PORT }),
);
server.requestTimeout = 15000;
server.headersTimeout = 10000;
let stopping = false;
const project = (async () => {
  while (!stopping) {
    try {
      if ((await drain()) === 128) continue;
    } catch {
      log("history_error");
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
})();
for (const s of ["SIGINT", "SIGTERM"])
  process.once(s, () => {
    stopping = true;
    server.close(async () => {
      await project;
      await close();
    });
  });
