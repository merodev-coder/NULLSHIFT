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
// Only increment an existing key bucket. Never allocate buckets for unknown tokens.
const admission = `
local function hit(k)
 local n=redis.call('INCR',k)
 if n==1 then redis.call('EXPIRE',k,60) end
 return n
end
if hit(KEYS[1])>tonumber(ARGV[1])*5 then return -1 end
if redis.call('EXISTS',KEYS[2])==0 then return 0 end
if hit(KEYS[2])>tonumber(ARGV[1]) then return -1 end
return 1`;
async function limit(key: string, max: number) {
  const n = await redis.eval(
    "local n=redis.call('INCR',KEYS[1]); if n==1 then redis.call('EXPIRE',KEYS[1],60) end; return n",
    { keys: ["ns:limit:" + key] },
  );
  if (Number(n) > max) throw new Problem(429, "RATE_LIMIT");
}
type Access = Grant & { config: unknown; stale: boolean };
// Share only queued reads. Drop the entry before dispatch so a later request
// cannot reuse an earlier database snapshot after a revoke or policy update.
const pending = new Map<string, Promise<Access | undefined>>();
function lookup(digest: string, queue?: string) {
  const id = digest + ":" + (queue ?? "");
  const queued = pending.get(id);
  if (queued) return queued;
  const task = new Promise<void>((resolve) => setImmediate(resolve)).then(
    async () => {
      pending.delete(id);
      const { rows } = await db.query<Access>({
        name: "grant-and-policy",
        text: `SELECT k.scopes,k.allowed,q.config,
 (k.last_used IS NULL OR k.last_used<now()-interval '1 minute') AS stale
 FROM api_keys k LEFT JOIN queues q ON q.name=$2
 WHERE k.digest=$1 AND k.revoked IS NULL AND (k.expires IS NULL OR k.expires>now())`,
        values: [digest, queue ?? null],
      });
      return rows[0];
    },
  );
  pending.set(id, task);
  return task;
}
export const authenticate: RequestHandler = async (req, res, next) => {
  const key = /^Bearer ([0-9a-f]{64})$/.exec(
    req.get("authorization") || "",
  )?.[1];
  const digest = createHash("sha256")
    .update(key || "")
    .digest("hex");
  const counted = await redis.eval(admission, {
    keys: ["ns:limit:ip:" + req.ip, "ns:limit:" + digest],
    arguments: [String(env.RATE_LIMIT)],
  });
  if (counted === -1) throw new Problem(429, "RATE_LIMIT");
  if (!key) throw new Problem(401, "UNAUTHORIZED");
  // Read policy and current grant in the same snapshot, without caching credentials.
  const queue = /^\/queues\/([\w-]{1,64})(?:\/|$)/.exec(req.path)?.[1];
  const grant = await lookup(digest, queue);
  if (!grant) throw new Problem(401, "UNAUTHORIZED");
  if (counted === 0) await limit(digest, env.RATE_LIMIT);
  res.locals.grant = grant;
  res.locals.prefetched = queue;
  if (grant.stale)
    void db
      .query(
        "UPDATE api_keys SET last_used=now() WHERE digest=$1 AND (last_used IS NULL OR last_used<now()-interval '1 minute')",
        [digest],
      )
      .catch(() => {});
  next();
};
