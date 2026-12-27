import { db, redis } from "./db.js";
import { get, change } from "./engine.js";
export async function cleanup(apply = false) {
  const ids = await redis.zRangeByScore("ns:archive", 0, Date.now(), {
    LIMIT: { offset: 0, count: 32 },
  });
  const eligible: string[] = [];
  for (const id of ids) {
    const row = (
      await db.query("SELECT version,queue FROM jobs WHERE id=$1", [id])
    ).rows[0];
    const live = await get(id);
    if (!row || !live || Number(row.version) !== live.version) continue;
    eligible.push(id);
    if (apply) await change("archive", id, row.queue, row.version);
  }
  // A crash after Redis removal leaves an acknowledgment to retry.
  if (apply) {
    for (const { value: id, score: version } of await redis.zRangeWithScores(
      "ns:archiving",
      0,
      31,
    )) {
      const result = await db.query(
        "UPDATE jobs SET archived=coalesce(archived,now()) WHERE id=$1 AND version=$2",
        [id, version],
      );
      if (result.rowCount) await redis.zRem("ns:archiving", id);
    }
  }
  const old =
    await db.query(`SELECT id FROM jobs JOIN queues ON queues.name=jobs.queue WHERE archived IS NOT NULL AND NOT trimmed
 AND archived<now()-coalesce((config->>'history')::int,2592000)*interval '1 second' LIMIT 32`);
  if (apply && old.rowCount)
    await db.query(
      "WITH done AS (UPDATE jobs SET trimmed=true WHERE id=ANY($1::uuid[]) RETURNING id) DELETE FROM history USING done WHERE history.job_id=done.id",
      [old.rows.map((x) => x.id)],
    );
  return { apply, eligible, trim: old.rowCount };
}
export async function reconcile() {
  let after = "00000000-0000-0000-0000-000000000000";
  for (;;) {
    const rows = await db.query(
      "SELECT id,version,archived,trimmed,(SELECT count(*) FROM history WHERE job_id=jobs.id) AS events FROM jobs WHERE id>$1 ORDER BY id LIMIT 100",
      [after],
    );
    if (!rows.rowCount) break;
    for (const row of rows.rows) {
      after = row.id;
      const j = await get(row.id);
      if (!j && !row.archived) console.log("missing Redis", after);
      if (j && j.version !== Number(row.version))
        console.log("version mismatch", after);
      if (!row.trimmed && row.events !== row.version)
        console.log("history gap", after);
    }
  }
  for await (const keys of redis.scanIterator({
    MATCH: "ns:j:*",
    COUNT: 100,
  })) {
    for (const key of keys) {
      const id = key.slice(5);
      const j = await get(id);
      if (!j) continue;
      if (!(await db.query("SELECT 1 FROM jobs WHERE id=$1", [id])).rowCount)
        console.log("missing snapshot", id);
      const prefix = "ns:q:" + j.queue + ":";
      for (const [index, expected] of Object.entries({
        ready: j.state === "pending",
        due: ["retrying", "delayed"].includes(j.state),
        leases: j.state === "processing",
        dead: j.state === "dead-lettered",
        all: true,
      })) {
        const score = await redis.zScore(
          prefix + index,
          index === "ready" ? j.member || id : id,
        );
        if ((score !== null) !== expected)
          console.log("wrong index", index, id);
        if (
          index === "leases" &&
          score !== null &&
          (score <= Date.now() || !j.token)
        )
          console.log("abandoned lease", id);
      }
    }
  }
  for await (const keys of redis.scanIterator({ MATCH: "ns:q:*:leases" }))
    for (const k of keys)
      for await (const items of redis.zScanIterator(k))
        for (const item of items)
          if (!(await get(item.value))) console.log("orphan lease", item.value);
}
