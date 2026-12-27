import pg from "pg";
import { createClient } from "redis";
import { z } from "zod";
export const env = z
  .object({
    DATABASE_URL: z.string().regex(/^postgres(ql)?:\/\//),
    REDIS_URL: z.string().regex(/^rediss?:\/\//),
    PORT: z.coerce.number().int().min(1).max(65535).default(3000),
    LEASE_MS: z.coerce.number().int().min(1000).max(300000).default(15000),
    CONCURRENCY: z.coerce.number().int().min(1).max(128).default(4),
    RATE_LIMIT: z.coerce.number().int().positive().default(600),
  })
  .parse(process.env);
export function log(event: string, details: object = {}) {
  console.log(JSON.stringify({ time: new Date(), event, ...details }));
}
export const db = new pg.Pool({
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
  await Promise.all([redis.connect(), db.query("SELECT 1")]);
}
export async function close() {
  if (redis.isOpen) redis.destroy();
  await db.end();
}
