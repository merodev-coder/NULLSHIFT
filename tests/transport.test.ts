import { createServer } from "node:http";
import { once } from "node:events";
import assert from "node:assert/strict";
import { test } from "node:test";
import { Nullshift } from "../sdk/index.js";

for (const transport of ["node", "fetch"] as const) {
  test(transport + " refuses redirects and honors cancellation", async () => {
    let forwarded = false;
    const server = createServer((req, res) => {
      if (req.url === "/metrics")
        res.writeHead(307, { location: "/destination" }).end();
      else if (req.url === "/destination") {
        forwarded = true;
        res.end();
      }
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    try {
      const address = server.address();
      assert.ok(address && typeof address !== "string");
      const url = "http://127.0.0.1:" + address.port;
      const client = new Nullshift(url, "test", { transport, timeoutMs: 1000 });
      await assert.rejects(client.metrics());
      assert.equal(forwarded, false);
      const signal = AbortSignal.abort();
      await assert.rejects(
        new Nullshift(url, "test", { transport, signal }).queues(),
        { name: "AbortError" },
      );
      await assert.rejects(
        new Nullshift(url, "test", { transport, timeoutMs: 50 }).queues(),
      );
    } finally {
      server.closeAllConnections();
      server.close();
    }
  });
}
