import { dropResponse } from "./drop.js";
import { spawn } from "node:child_process";
import { randomBytes, createHash } from "node:crypto";
import { setTimeout as wait } from "node:timers/promises";
import { db, env, close } from "../src/db.js";
import { Nullshift } from "../sdk/index.js";
export async function until(check: () => Promise<boolean>, ms = 10000) {
  const end = Date.now() + ms;
  do {
    if (await check()) return;
    await wait(50);
  } while (Date.now() < end);
  throw Error("Condition timed out: " + check);
}
export async function fixture(
  test: (
    client: Nullshift,
    q: string,
    start: () => ReturnType<typeof spawn>,
    url: string,
    restart: () => Promise<void>,
    interruptResponse: () => Promise<void>,
  ) => Promise<void>,
) {
  const q = "test_" + randomBytes(6).toString("hex");
  const key = randomBytes(32).toString("hex");
  const digest = createHash("sha256").update(key).digest("hex");
  const url = "http://127.0.0.1:" + env.PORT;
  const client = new Nullshift(url, key, {
    transport: process.env.SDK_TRANSPORT === "node" ? "node" : "fetch",
  });
  const samples = new Map<number, { cpuMs: number; rss: number }>();
  let peakBytes = 0;
  const profile = process.env.PROFILE === "1";
  const children: ReturnType<typeof spawn>[] = [];
  function launch(script: string) {
    const p = spawn(
      process.execPath,
      [
        ...(profile ? ["--import", "./dist/tests/sample.js"] : []),
        "dist/src/" + script + ".js",
      ],
      {
        env: {
          ...process.env,
          QUEUE: q,
          LEASE_MS: "1200",
          CONCURRENCY: "2",
          RATE_LIMIT: profile ? "100000" : "5000",
        },
        stdio: profile
          ? ["ignore", "ignore", "inherit", "ipc"]
          : ["ignore", "ignore", "inherit"],
      },
    );
    if (profile)
      p.on("message", (data: { cpuMs: number; rss: number }) => {
        samples.set(p.pid!, data);
        peakBytes = Math.max(
          peakBytes,
          [...samples.values()].reduce((s, x) => s + x.rss, 0),
        );
      });
    children.push(p);
    return p;
  }
  try {
    await db.query(
      "INSERT INTO api_keys(digest,scopes) VALUES ($1,ARRAY['admin'])",
      [digest],
    );
    let api = launch("server");
    await until(async () => {
      if (api.exitCode !== null) throw Error("API exited");
      return fetch(url + "/health")
        .then((r) => r.ok)
        .catch(() => false);
    });
    await client.create(q);

    await test(
      client,
      q,
      () => launch("worker"),
      url,
      async () => {
        const exited = new Promise((resolve) => api.once("exit", resolve));
        api.kill("SIGKILL");
        await exited;
        api = launch("server");
        await until(() =>
          fetch(url + "/ready")
            .then((x) => x.ok)
            .catch(() => false),
        );
      },
      () => dropResponse(url, key, q),
    );
  } finally {
    if (profile)
      console.log({
        peakBytes,
        totalSampledCPUms: [...samples.values()].reduce(
          (s, x) => s + x.cpuMs,
          0,
        ),
      });
    for (const p of children)
      if (p.exitCode === null && !p.killed) p.kill("SIGKILL");
    await db.query("DELETE FROM api_keys WHERE digest=$1", [digest]);
    await close();
  }
}
