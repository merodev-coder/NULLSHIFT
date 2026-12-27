import { createServer, request } from "node:http";
import { once } from "node:events";
import { Nullshift } from "../sdk/index.js";
import assert from "node:assert/strict";
// Discard the first successful upstream response, after the API has committed.
export async function dropResponse(url: string, key: string, q: string) {
  let requests = 0;
  const proxy = createServer((incoming, outgoing) => {
    const upstream = request(
      new URL(incoming.url!, url),
      { method: incoming.method, headers: incoming.headers },
      (res) => {
        requests++;
        if (requests === 1 && res.statusCode === 202) {
          res.resume();
          outgoing.destroy();
          return;
        }
        outgoing.writeHead(res.statusCode!, res.headers);
        res.pipe(outgoing);
      },
    );
    upstream.on("error", () => outgoing.destroy());
    incoming.pipe(upstream);
  });
  proxy.listen(0, "127.0.0.1");
  await once(proxy, "listening");
  try {
    const address = proxy.address();
    if (!address || typeof address === "string") throw Error();
    const c = new Nullshift("http://127.0.0.1:" + address.port, key, {
      retries: 1,
      transport: process.env.SDK_TRANSPORT === "node" ? "node" : "fetch",
    });
    const job = await c.submit(q, { type: "echo" });
    assert.equal(requests, 2);
    assert.deepEqual(await c.list(q), [job.id]);
    await c.cancel(job.id);
    console.log(
      "PASS dropped HTTP response, reconnect and exactly one accepted job for the same key",
    );
  } finally {
    proxy.closeAllConnections();
    proxy.close();
  }
}
