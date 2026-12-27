import { transitions } from "./policy.js";
import { z } from "zod";
import { db, redis, env } from "./db.js";
import { expose, type RecordJob } from "./engine.js";
const eventId = z.uuid();
// Delete only committed stream entries. Concurrent readers may safely replay a batch.
export async function drain(stream = "ns:events") {
  const rows = await redis.xRange(stream, "-", "+", { COUNT: env.BATCH });
  if (!rows.length) return 0;
  const fixes = (
    await db.query(
      "SELECT stream_id,replacement FROM projection_repairs WHERE stream_id=ANY($1::text[])",
      [rows.map((x) => x.id)],
    )
  ).rows;
  const events = rows.map(({ message, id }) => {
    const raw = fixes.find((x) => x.stream_id === id)?.replacement || message;
    const j = JSON.parse(raw.job) as RecordJob;
    eventId.parse(j.id);
    if (
      !Object.hasOwn(transitions, j.state) ||
      !Number.isSafeInteger(j.version) ||
      j.version < 1
    )
      throw Error("invalid projection event");
    return { job: expose(j), reason: raw.reason };
  });
  const client = await db.connect();
  try {
    await client.query("BEGIN");
    await client.query(
      `WITH items AS (SELECT value->'job' AS j FROM jsonb_array_elements($1))
 INSERT INTO jobs(id,queue,snapshot,version)
 SELECT DISTINCT ON (j->>'id') (j->>'id')::uuid,j->>'queue',j,(j->>'version')::bigint FROM items
 ORDER BY j->>'id',(j->>'version')::bigint DESC
 ON CONFLICT (id) DO UPDATE SET snapshot=excluded.snapshot,version=excluded.version,archived=NULL,trimmed=false WHERE jobs.version<excluded.version`,
      [JSON.stringify(events)],
    );
    await client.query(
      `INSERT INTO history SELECT (value->'job'->>'id')::uuid,(value->'job'->>'version')::bigint,
 jsonb_strip_nulls(jsonb_build_object('state',value->'job'->'state','at',value->'job'->'updatedAt','worker',value->'job'->'worker','attempt',value->'job'->'attempt','duration',value->'job'->'duration','waitMs',value->'job'->'waitMs','reason',value->'reason'))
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
    stream,
    rows.map((r) => r.id),
  );
  return rows.length;
}
