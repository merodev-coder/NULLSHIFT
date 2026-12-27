import pg from "pg";
import { createClient } from "redis";
import { z } from "zod";
export const env = z
  .object({
    DATABASE_URL: z.string().regex(/^postgres(ql)?:\/\//),
    REDIS_URL: z.string().regex(/^rediss?:\/\//),
    BIND: z.enum(["127.0.0.1", "0.0.0.0"]).default("127.0.0.1"),
    BACKLOG: z.coerce.number().int().positive().default(50000),
    MEMORY_MB: z.coerce.number().int().positive().default(512),
    BATCH: z.coerce.number().int().min(1).max(256).default(128),
    PROJECTION_RETRY_MS: z.coerce
      .number()
      .int()
      .min(50)
      .max(60000)
      .default(250),
    WORKER_ID: z
      .string()
      .regex(/^[\w-]{1,64}$/)
      .optional(),
    WORKER_TTL: z.coerce.number().int().min(2).max(600).default(15),
    POOL_SIZE: z.coerce.number().int().min(1).max(100).default(10),
    PORT: z.coerce.number().int().min(1).max(65535).default(3000),
    LEASE_MS: z.coerce.number().int().min(1000).max(300000).default(15000),
    CONCURRENCY: z.coerce.number().int().min(1).max(128).default(4),
    RATE_LIMIT: z.coerce.number().int().positive().default(600),
  })
  .parse(process.env);
export function log(event: string, details: object = {}) {
  console.log(
    JSON.stringify({
      level: event.includes("error") ? "error" : "info",
      time: new Date(),
      event,
      ...details,
    }),
  );
}
export const db = new pg.Pool({
  max: env.POOL_SIZE,
  connectionString: env.DATABASE_URL,
  connectionTimeoutMillis: 3000,
  statement_timeout: 5000,
});
export const redis = createClient({
  url: env.REDIS_URL,
  disableOfflineQueue: true,
  socket: { connectTimeout: 3000 },
});
redis.on("error", () => log("redis_error"));
db.on("error", () => log("postgres_error"));
export async function connect() {
  // Avoid opening a burst of authenticated connections on the first concurrent requests.
  await Promise.all([
    redis.connect(),
    ...Array.from({ length: Math.min(env.POOL_SIZE, 10) }, () =>
      db.query("SELECT 1"),
    ),
  ]);
}
export async function close() {
  if (redis.isOpen) redis.destroy();
  await db.end();
}
