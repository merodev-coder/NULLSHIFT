import { db, redis, close, env } from "./db.js";
import { randomBytes, createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { scope } from "./auth.js";
import { name } from "./engine.js";
import { cleanup, reconcile } from "./maintenance.js";
import { Nullshift } from "../sdk/index.js";
import { z } from "zod";
const args = process.argv.slice(2);
if (args[0] === "admin") args.shift();
if (args[0] === "key" && args.length > 1) args.shift();
const [cmd, arg, value, option, expires, description] = args;
try {
  if (cmd === "migrate") {
    for (const f of ["001", "002"])
      await db.query(await readFile("src/migrations/" + f + ".sql", "utf8"));
  } else if (cmd === "create" || cmd === "rotate" || cmd === "key") {
    const key = randomBytes(32).toString("hex");
    const digest = createHash("sha256").update(key).digest("hex");
    if (cmd === "rotate") {
      const row = await db.query(
        "WITH old AS (UPDATE api_keys SET revoked=now() WHERE digest=$1 AND revoked IS NULL AND (expires IS NULL OR expires>now()) RETURNING *) INSERT INTO api_keys(digest,label,scopes,allowed,expires,description) SELECT $2,label,scopes,allowed,expires,description FROM old",
        [arg, digest],
      );
      if (!row.rowCount) throw Error("No active key");
    } else {
      const scopes =
        cmd === "key"
          ? ["admin"]
          : z.array(scope).min(1).parse(value?.split(","));
      const queues =
        option === "*" || cmd === "key"
          ? null
          : z.array(name).min(1).parse(option?.split(","));
      await db.query(
        "INSERT INTO api_keys(digest,label,scopes,allowed,expires,description) VALUES($1,$2,$3,$4,$5,$6)",
        [
          digest,
          name.parse(arg || "admin"),
          scopes,
          queues,
          expires ? z.iso.datetime().parse(expires) : null,
          description || "",
        ],
      );
    }
    console.log(key);
  } else if (cmd === "list")
    console.log(
      (await db.query("SELECT * FROM api_keys ORDER BY created_at DESC")).rows,
    );
  else if (cmd === "revoke")
    console.log(
      (
        await db.query(
          "UPDATE api_keys SET revoked=now() WHERE digest=$1 AND revoked IS NULL",
          [arg],
        )
      ).rowCount,
    );
  else if (["cleanup", "reconcile", "diagnose", "repair"].includes(cmd)) {
    await redis.connect();
    if (cmd === "cleanup") console.log(await cleanup(arg === "--apply"));
    else if (cmd === "reconcile") await reconcile();
    else if (cmd === "diagnose")
      console.log(
        (await redis.xRange("ns:events", "-", "+", { COUNT: env.BATCH })).map(
          (x) => x.id,
        ),
      );
    else {
      const id = z
        .string()
        .regex(/^\d+-\d+$/)
        .parse(arg);
      if (
        option !== "--apply" ||
        !(await redis.xRange("ns:events", id, id)).length
      )
        throw Error("Need queued ID, replacement path and --apply");
      const event = JSON.parse(await readFile(value, "utf8"));
      const job = JSON.parse(event.job);
      z.uuid().parse(job.id);
      await db.query(
        "INSERT INTO projection_repairs VALUES($1,$2) ON CONFLICT(stream_id) DO UPDATE SET replacement=$2,at=now()",
        [id, event],
      );
    }
  } else {
    const url = "http://127.0.0.1:" + env.PORT + "/api/v2";
    const c = new Nullshift(url, process.env.API_KEY || "");
    const actions: Record<string, () => Promise<unknown>> = {
      "queue create": () => c.create(value),
      "queue list": () => c.queues(),
      "queue inspect": async () =>
        (await c.queues()).find((q) => q.name === value),
      "queue pause": () => c.pause(value),
      "queue resume": () => c.pause(value, false),
      "job get": () => c.get(value),
      "job cancel": () => c.cancel(value),
      "job replay": () => c.replay(value),
      metrics: () => c.metrics(),
      "worker list": () => c.workers(),
      health: async () => (await fetch(url + "/health")).json(),
    };
    const fn = actions[args.slice(0, 2).join(" ")];
    if (!fn) throw Error("Unknown command");
    console.log(await fn());
  }
} finally {
  await close();
}
