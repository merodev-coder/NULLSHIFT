import { safe } from "./json.js";
import express, { type ErrorRequestHandler } from "express";
import { authenticate, permit } from "./auth.js";
import { config, policy, Problem } from "./policy.js";
import { metrics, workers, pressure, prometheus } from "./metrics.js";
import { cleanup } from "./maintenance.js";
import { randomUUID } from "node:crypto";
import { z } from "zod";
import { db, redis, connect, close, log, env } from "./db.js";
import {
  prepareEngine,
  name,
  input,
  get,
  change,
  submit,
  expose,
} from "./engine.js";
import { drain } from "./history.js";
const app = express();
app.disable("x-powered-by");
app.disable("etag");
const batchInput = z.array(z.record(z.string(), z.unknown())).min(1).max(20);
const optionalKey = name.optional();
app.use((req, res, next) => {
  const requestId = randomUUID();
  res.set("X-Request-ID", requestId);
  res.locals.v2 = /^\/api\/v2(?:\/|$)/.test(req.url);
  if (res.locals.v2) req.url = req.url.slice(7) || "/";
  res.sendStatus = (status) => {
    if (status >= 400)
      return res.status(status).json({
        code:
          res.locals.code ||
          (
            {
              400: "INVALID_INPUT",
              401: "UNAUTHORIZED",
              403: "FORBIDDEN",
              404: "NOT_FOUND",
              409: "CONFLICT",
              413: "BODY_LIMIT",
              429: "RATE_LIMIT",
              503: "UNAVAILABLE",
            } as Record<number, string>
          )[status] ||
          "HTTP_ERROR",
        requestId,
      });
    return res.status(status).send("Created");
  };
  const start = performance.now();
  res.set("Cache-Control", "no-store");
  res.on("finish", () =>
    log("http", {
      requestId,
      status: res.statusCode,
      ms: Math.round(performance.now() - start),
    }),
  );
  next();
});
app.get("/live", (_, res) => res.json({ ok: true }));
app.get(["/health", "/ready"], async (_, res) => {
  try {
    await Promise.all([redis.ping(), db.query("SELECT 1 FROM queues LIMIT 1")]);
    const { memory, backlog } = await pressure();
    if (memory > env.MEMORY_MB * 1048576 || backlog >= env.BACKLOG)
      return res.sendStatus(503);
    res.json({ ok: true });
  } catch {
    res.status(503).json({ ok: false });
  }
});
app.use(authenticate);
app.use(express.json({ limit: "32kb", inflate: false }));
app.get("/queues", async (_, res) => {
  const g = res.locals.grant;
  if (!g.scopes.includes("admin") && !g.scopes.includes("queues:read"))
    return res.sendStatus(403);
  res.json(
    (
      await db.query(
        "SELECT * FROM queues WHERE $1::text[] IS NULL OR name=ANY($1) ORDER BY name",
        [g.allowed],
      )
    ).rows,
  );
});
app.post("/queues", async (req, res) => {
  const { name: q, ...data } = policy.extend({ name }).parse(req.body);
  permit(res.locals.grant, "queues:write", q);
  const row = await db.query(
    "INSERT INTO queues(name,config) VALUES($1,$2) ON CONFLICT DO NOTHING",
    [q, data],
  );
  res.sendStatus(row.rowCount ? 201 : 409);
});
app.use("/queues/:queue", async (req, res, next) => {
  const q = name.parse(req.params.queue);
  const g = res.locals.grant;
  if (g.allowed && !g.allowed.includes(q)) return res.sendStatus(403);
  const p =
    res.locals.prefetched === q
      ? g.config === null
        ? null
        : policy.parse(g.config)
      : await config(q);
  if (!p) return res.sendStatus(404);
  res.locals.queue = q;
  res.locals.policy = p;
  next();
});
app.patch("/queues/:queue", async (req, res) => {
  const q = res.locals.queue;
  permit(res.locals.grant, "queues:write", q);
  const fields = z.record(z.string(), z.unknown()).parse(req.body);
  const checked = policy.parse({ ...res.locals.policy, ...fields });
  const patch = Object.fromEntries(
    Object.entries(checked).filter(([k]) => Object.hasOwn(fields, k)),
  );
  const { rows } = await db.query(
    "UPDATE queues SET config=config || $2::jsonb WHERE name=$1 RETURNING config",
    [q, patch],
  );
  const p = policy.parse(rows[0].config);
  await redis.set("ns:q:" + q + ":policy", JSON.stringify(p), { EX: 5 });
  res.json(p);
});
app.post(["/queues/:queue/jobs", "/queues/:queue/bulk"], async (req, res) => {
  const q = res.locals.queue,
    p = res.locals.policy;
  permit(res.locals.grant, "jobs:write", q);
  if (p.paused) return res.sendStatus(409);
  const bulk = req.path.endsWith("/bulk");
  const data = batchInput
    .parse(bulk ? req.body : [req.body])
    .map((x) =>
      input.parse({ attempts: p.attempts, timeoutMs: p.timeoutMs, ...x }),
    );
  if (!safe(data)) return res.sendStatus(400);
  const key = optionalKey.parse(req.get("Idempotency-Key"));
  if (bulk && !key) return res.sendStatus(400);
  const start = Date.now();
  // Bound fanout to the validated 20 items. Redis serializes each admission.
  const replies = await Promise.allSettled(
    data.map((x, i) => submit(q, x, bulk ? key + ":" + i : key, p)),
  );
  const result = [];
  for (const reply of replies) {
    if (reply.status === "rejected") throw reply.reason;
    if (!reply.value) return res.sendStatus(409);
    result.push(expose(reply.value));
  }
  const ms = Date.now() - start;
  void redis
    .hIncrBy(
      "ns:timing",
      "submit_bin_" + ([5, 10, 25, 50, 100, 500].find((x) => ms <= x) || "inf"),
      1,
    )
    .catch(() => {});
  res.status(202).json(bulk ? result : result[0]);
});
app.post("/bulk/:action", async (req, res) => {
  const action = z.enum(["cancel", "replay"]).parse(req.params.action);
  const ids = z.array(z.uuid()).min(1).max(20).parse(req.body);
  const jobs = await Promise.all(ids.map(get));
  for (const j of jobs) {
    if (!j) return res.sendStatus(404);
    permit(
      res.locals.grant,
      action === "cancel" ? "jobs:cancel" : "jobs:replay",
      j.queue,
    );
  }
  const out = [];
  for (const j of jobs)
    if (j)
      out.push({
        id: j.id,
        changed: !!(await change(
          action,
          j.id,
          j.queue,
          JSON.stringify(await config(j.queue)),
        )),
      });
  res.json(out);
});
app.get("/queues/:queue/snapshots", async (req, res) => {
  const q = res.locals.queue;
  permit(res.locals.grant, "jobs:read", q);
  const cursor = z.uuid().optional().parse(req.query.cursor);
  const state = z
    .enum([
      "completed",
      "dead-lettered",
      "pending",
      "cancelled",
      "delayed",
      "processing",
      "retrying",
    ])
    .optional()
    .parse(req.query.state);
  const asc =
    z.enum(["asc", "desc"]).default("asc").parse(req.query.order) === "asc";
  const rows = (
    await db.query(
      "SELECT id,snapshot FROM jobs WHERE queue=$1 AND ($2::uuid IS NULL OR id " +
        (asc ? ">" : "<") +
        " $2) AND ($3::text IS NULL OR snapshot->>'state'=$3) ORDER BY id " +
        (asc ? "ASC" : "DESC") +
        " LIMIT 51",
      [q, cursor, state],
    )
  ).rows;
  res.json({
    items: rows.slice(0, 50).map((x) => x.snapshot),
    next: rows.length > 50 ? rows[49].id : null,
  });
});
const page = z.coerce.number().int().min(0).max(10000000).default(0);
app.get("/queues/:queue/jobs", async (req, res) => {
  permit(res.locals.grant, "jobs:read", res.locals.queue);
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
  const id = z.uuid().parse(req.params.id);
  const j =
    (await get(id)) ??
    (
      await db.query(
        "SELECT snapshot FROM jobs WHERE id=$1 AND (archived IS NOT NULL OR version=$2)",
        [id, await redis.zScore("ns:archiving", id)],
      )
    ).rows[0]?.snapshot;
  if (!j) return res.sendStatus(404);
  if (req.method !== "POST") permit(res.locals.grant, "jobs:read", j.queue);
  res.locals.job = j;
  next();
});
app.get("/jobs/:id", (_, res) =>
  res.json(
    typeof res.locals.job.payload === "string"
      ? expose(res.locals.job)
      : res.locals.job,
  ),
);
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
  permit(
    res.locals.grant,
    action === "cancel" ? "jobs:cancel" : "jobs:replay",
    res.locals.job.queue,
  );
  const j = await change(
    action,
    req.params.id,
    res.locals.job.queue,
    JSON.stringify(await config(res.locals.job.queue)),
  );
  if (!j) return res.sendStatus(409);
  res.json(expose(j));
});
app.get("/workers", async (_, res) => {
  const g = res.locals.grant;
  permit({ ...g, allowed: null }, "metrics:read");
  res.json(await workers(g.allowed));
});
app.get(["/metrics", "/prometheus"], async (req, res) => {
  permit(res.locals.grant, "metrics:read");
  const data = await metrics();
  if (req.path === "/prometheus")
    return res.type("text/plain").send(prometheus(data));
  res.json(data);
});
app.use((_, res) => res.sendStatus(404));
const errors: ErrorRequestHandler = (err, _, res, next) => {
  if (res.headersSent) return next(err);
  if (err instanceof Problem) {
    res.locals.code = err.code;
    return res.sendStatus(err.status);
  }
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
await prepareEngine();
batchInput.parse([{ type: "echo" }]);
input.parse({ type: "echo" });
const server = app.listen(env.PORT, env.BIND, () =>
  log("listening", { port: env.PORT }),
);
server.requestTimeout = 15000;
server.headersTimeout = 10000;
let stopping = false;
const project = (async () => {
  let failures = 0,
    next = 0;
  while (!stopping) {
    try {
      if (Date.now() > next) {
        next = Date.now() + 1000;
        await pressure();
        await cleanup(true);
      }
      const n = await drain();
      failures = 0;
      if (n === env.BATCH) continue;
    } catch {
      log("history_error");
      await redis
        .hIncrBy("ns:metrics", "projectionFailures", 1)
        .catch(() => {});
      await new Promise((r) =>
        setTimeout(
          r,
          Math.min(
            30000,
            env.PROJECTION_RETRY_MS * 2 ** Math.min(8, failures++),
          ),
        ),
      );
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
