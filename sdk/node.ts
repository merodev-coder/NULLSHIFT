import { request as http } from "node:http";
import { request as https } from "node:https";
// The SDK validates the origin before entering this transport. Never follow redirects.
export function nodeRequest(
  url: string,
  init: {
    method: string;
    signal: AbortSignal;
    headers: Record<string, string>;
    body?: string;
  },
) {
  return new Promise<
    Pick<Response, "ok" | "status" | "headers" | "json" | "text">
  >((resolve, reject) => {
    const request = url.startsWith("https:") ? https : http;
    const req = request(
      url,
      { method: init.method, headers: init.headers, signal: init.signal },
      (res) => {
        const status = res.statusCode ?? 0;
        const chunks: Buffer[] = [];
        let size = 0;
        res.on("error", reject);
        res.on("data", (chunk: Buffer) => {
          size += chunk.length;
          if (size > 16 * 1024 * 1024) {
            res.destroy(Error("Response too large"));
            return;
          }
          chunks.push(chunk);
        });
        res.on("end", () => {
          const body = Buffer.concat(chunks).toString("utf8");
          const headers = new Headers();
          for (const name of ["content-type", "x-request-id"]) {
            const value = res.headers[name];
            if (typeof value === "string") headers.set(name, value);
          }
          resolve({
            status,
            ok: status >= 200 && status < 300,
            headers,
            text: async () => body,
            json: async () => JSON.parse(body),
          });
        });
      },
    );
    req.on("error", reject);
    req.end(init.body);
  });
}
