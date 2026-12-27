import { z } from "zod";

const seconds = z.int().min(1).max(31536000);
export const policy = z.strictObject({
  paused: z.boolean().default(false),
  executionPaused: z.boolean().default(false),
  maxPending: z.int().min(1).max(1000000).default(10000),
  maxConcurrent: z.int().min(1).max(10000).default(128),
  attempts: z.int().min(1).max(12).default(3),
  timeoutMs: z.int().min(10).max(3600000).default(30000),
  backoff: z.enum(["fixed", "exponential"]).default("exponential"),
  baseMs: z.int().min(1).max(86400000).default(1000),
  capMs: z.int().min(1).max(86400000).default(3600000),
  jitter: z.number().min(0).max(1).default(0),
  fairEvery: z.int().min(0).max(10000).default(0),
  completed: seconds.default(86400),
  cancelled: seconds.default(86400),
  "dead-lettered": seconds.default(604800),
  history: seconds.default(2592000),
  idempotency: seconds.default(86400),
});
export type Policy = z.output<typeof policy>;
export async function config(q: string) {
  const { db } = await import("./db.js");
  const row = await db.query("SELECT config FROM queues WHERE name=$1", [q]);
  return row.rowCount ? policy.parse(row.rows[0].config) : null;
}
export class Problem extends Error {
  constructor(
    public status: number,
    public code: string,
  ) {
    super(code);
  }
}
export const transitions = {
  pending: ["processing", "cancelled"],
  processing: ["failed", "completed", "cancelled"],
  failed: ["retrying", "dead-lettered"],
  delayed: ["delayed", "pending", "cancelled"],
  retrying: ["pending", "cancelled"],
  completed: [],
  cancelled: [],
  "dead-lettered": ["pending"],
} as const;
