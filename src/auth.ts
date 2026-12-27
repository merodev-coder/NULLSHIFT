import { createHash } from "node:crypto";
import { db, redis, env } from "./db.js";
import { z } from "zod";
import type { RequestHandler } from "express";
import { Problem } from "./policy.js";
export const scope = z.enum([
  "jobs:read",
  "jobs:write",
  "jobs:cancel",
  "jobs:replay",
  "queues:read",
  "queues:write",
  "metrics:read",
  "admin",
]);
export type Scope = z.infer<typeof scope>;
type Grant = { scopes: Scope[]; allowed: string[] | null };
export function permit(g: Grant, s: Scope, q?: string) {
  if (
    !(g.scopes.includes("admin") || g.scopes.includes(s)) ||
    (g.allowed !== null && (!q || !g.allowed.includes(q)))
  )
    throw new Problem(403, "FORBIDDEN");
}
async function limit(key: string, max: number) {
  const n = await redis.eval(
    "local n=redis.call('INCR',KEYS[1]); if n==1 then redis.call('EXPIRE',KEYS[1],60) end; return n",
    { keys: ["ns:limit:" + key] },
  );
  if (Number(n) > max) throw new Problem(429, "RATE_LIMIT");
}
export const authenticate: RequestHandler = async (req, res, next) => {
  await limit("ip:" + req.ip, env.RATE_LIMIT * 5);
  const key = /^Bearer ([0-9a-f]{64})$/.exec(
    req.get("authorization") || "",
  )?.[1];
  const digest = createHash("sha256")
    .update(key || "")
    .digest("hex");
  const grant =
    key &&
    (
      await db.query<Grant>(
        "SELECT scopes,allowed FROM api_keys WHERE digest=$1 AND revoked IS NULL AND (expires IS NULL OR expires>now())",
        [digest],
      )
    ).rows[0];
  if (!grant) throw new Problem(401, "UNAUTHORIZED");
  await limit(digest, env.RATE_LIMIT);
  res.locals.grant = grant;
  void db
    .query(
      "UPDATE api_keys SET last_used=now() WHERE digest=$1 AND (last_used IS NULL OR last_used<now()-interval '1 minute')",
      [digest],
    )
    .catch(() => {});
  next();
};
