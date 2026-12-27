import { fixture, until } from "./harness.js";
import { execFileSync } from "node:child_process";
import assert from "node:assert/strict";
if (
  process.env.GITHUB_ACTIONS !== "true" ||
  process.env.RUNNER_ENVIRONMENT !== "github-hosted"
)
  throw Error("Disposable hosted CI only");
await fixture(async (c, q, start, url) => {
  start();
  for (const service of ["postgres", "redis"]) {
    const job = await c.submit(q, { type: "echo", delayMs: 3000 });
    const compose = (...args: string[]) =>
      execFileSync(
        "docker",
        ["compose", "-f", "compose.test.yaml", ...args, service],
        { timeout: 60000 },
      );
    compose("stop");
    try {
      assert.equal((await fetch(url + "/live")).status, 200);
      assert.equal((await fetch(url + "/ready")).status, 503);
    } finally {
      compose("up", "-d", "--wait");
    }
    await until(() => fetch(url + "/ready").then((r) => r.ok), 30000);
    assert.equal((await c.wait(job.id)).state, "completed");
    await until(
      async () => (await c.history(job.id)).at(-1)?.event.state === "completed",
      30000,
    );
    assert.ok((await c.workers()).some((w) => w.queue === q));
    console.log("PASS restart and projection recovery", service);
  }
});
