import { db, redis } from "./db.js";
import { expose, type RecordJob } from "./engine.js";
// Delete only committed stream entries. Concurrent readers may safely replay a batch.
export async function drain() {
  const rows = await redis.xRange("ns:events", "-", "+", { COUNT: 128 });
  if (!rows.length) return 0;
  const events = rows.map(({ message }) => ({
    job: expose(JSON.parse(message.job) as RecordJob),
    reason: message.reason,
  }));
  const client = await db.connect();
  try {
    await client.query("BEGIN");
    await client.query(
      `WITH items AS (SELECT value->'job' AS j FROM jsonb_array_elements($1))
 INSERT INTO jobs(id,queue,snapshot,version)
 SELECT DISTINCT ON (j->>'id') (j->>'id')::uuid,j->>'queue',j,(j->>'version')::bigint FROM items
 ORDER BY j->>'id',(j->>'version')::bigint DESC
 ON CONFLICT (id) DO UPDATE SET snapshot=excluded.snapshot,version=excluded.version WHERE jobs.version<excluded.version`,
      [JSON.stringify(events)],
    );
    await client.query(
      `INSERT INTO history SELECT (value->'job'->>'id')::uuid,(value->'job'->>'version')::bigint,
 jsonb_strip_nulls(jsonb_build_object('state',value->'job'->'state','at',value->'job'->'updatedAt','worker',value->'job'->'worker','attempt',value->'job'->'attempt','reason',value->'reason'))
 FROM jsonb_array_elements($1) ON CONFLICT DO NOTHING`,
      [JSON.stringify(events)],
    );
    await client.query("COMMIT");
  } catch (e) {
    await client.query("ROLLBACK");
    throw e;
  } finally {
    client.release();
  }
  await redis.xDel(
    "ns:events",
    rows.map((r) => r.id),
  );
  return rows.length;
}
