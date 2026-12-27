import { script } from "./script.js";
import { policy, Problem, type Policy, type transitions } from "./policy.js";
import { redis, env } from "./db.js";
import { randomUUID, createHash } from "node:crypto";
import { z } from "zod";
export const name = z.string().regex(/^[a-zA-Z0-9_-]{1,64}$/);
export const input = z
  .strictObject({
    type: name,
    payload: z.record(z.string(), z.unknown()).default({}),
    priority: z.int().min(0).max(9).default(0),
    attempts: z.int().min(1).max(12).default(3),
    timeoutMs: z.int().min(10).max(3600000).default(30000),
    delayMs: z.int().min(0).max(31536000000).optional(),
    runAt: z.iso.datetime().optional(),
    dependsOn: z.uuid().optional(),
    onFailure: z.enum(["cancel", "run"]).default("cancel"),
    missed: z.enum(["skip", "coalesce"]).default("coalesce"),
    everyMs: z.int().min(1000).max(31536000000).optional(),
  })
  .refine((x) => x.delayMs === undefined || !x.runAt);
export type RecordJob = Omit<z.output<typeof input>, "payload"> & {
  payload: string;
  id: string;
  queue: string;
  state: keyof typeof transitions;
  attempt: number;
  version: number;
  token?: string;
  member?: string;
  result?: string;
};
export function expose({ token, member, payload, result, ...job }: RecordJob) {
  return {
    ...job,
    payload: JSON.parse(payload) as unknown,
    result: result ? (JSON.parse(result) as unknown) : undefined,
  };
}
export async function get(id: string) {
  const s = await redis.get("ns:j:" + id);
  return s ? (JSON.parse(s) as RecordJob) : null;
}
export async function submit(
  queue: string,
  data: z.output<typeof input>,
  key?: string,
  p: Policy = policy.parse({}),
) {
  const { delayMs, runAt, payload, ...opts } = data;
  const j = {
    ...opts,
    queue,
    id: randomUUID(),
    payload: JSON.stringify(payload),
    attempt: 0,
    version: 0,
  };
  return change(
    "add",
    j.id,
    queue,
    JSON.stringify(j),
    key || "",
    String(runAt ? Date.parse(runAt) : 0),
    String(delayMs || 0),
    createHash("sha256").update(JSON.stringify(data)).digest("hex"),
    JSON.stringify(p),
  );
}
let sha: string | undefined;
export async function prepareEngine() {
  sha = await redis.scriptLoad(script);
}
async function execute(args: string[]) {
  sha ??= await redis.scriptLoad(script);
  try {
    return await redis.evalSha(sha, { arguments: args });
  } catch (e) {
    if (!(e instanceof Error && e.message.startsWith("NOSCRIPT"))) throw e;
    sha = await redis.scriptLoad(script);
    return redis.evalSha(sha, { arguments: args });
  }
}
export async function change(
  action:
    | "claim"
    | "add"
    | "cancel"
    | "replay"
    | "tick"
    | "beat"
    | "fail"
    | "done"
    | "archive",
  id = "",
  queue = "",
  ...args: string[]
) {
  const s = await execute([
    action,
    id,
    "ns:q:" + queue + ":",
    String(env.LEASE_MS),
    String(env.BACKLOG),
    ...args,
  ]);
  if (s === "capacity") throw new Problem(429, "QUEUE_FULL");
  if (s === "overload") throw new Problem(503, "OVERLOAD");
  if (s === "dependency") throw new Problem(409, "INVALID_DEPENDENCY");
  return typeof s === "string" ? (JSON.parse(s) as RecordJob) : null;
}
export const tick = (queue: string) =>
  change("tick", "", queue, ...Array.from({ length: 16 }, () => randomUUID()));
