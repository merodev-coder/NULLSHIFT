export interface Submission {
  type: string;
  payload?: Record<string, unknown>;
  priority?: number;
  attempts?: number;
  timeoutMs?: number;
  delayMs?: number;
  runAt?: string;
  everyMs?: number;
}
export interface Job extends Submission {
  id: string;
  state:
    | "pending"
    | "delayed"
    | "processing"
    | "failed"
    | "retrying"
    | "completed"
    | "dead-lettered"
    | "cancelled";
  queue: string;
  attempt: number;
  result?: unknown;
  version: number;
  due: number;
}
export class Nullshift {
  #key: string;
  constructor(
    private url: string,
    key: string,
  ) {
    const u = new URL(url);
    if (
      u.protocol !== "https:" &&
      !(
        u.protocol === "http:" &&
        ["localhost", "127.0.0.1", "[::1]"].includes(u.hostname)
      )
    )
      throw Error("HTTPS required");
    this.#key = key;
  }
  private async request<T>(
    path: string,
    body?: unknown,
    key?: string,
    method = body ? "POST" : "GET",
  ): Promise<T> {
    const r = await fetch(this.url + path, {
      method,
      redirect: "error",
      signal: AbortSignal.timeout(10000),
      headers: {
        authorization: "Bearer " + this.#key,
        "content-type": "application/json",
        ...(key ? { "Idempotency-Key": key } : {}),
      },
      body: JSON.stringify(body),
    });
    if (!r.ok) throw Error("NULLSHIFT HTTP " + r.status);
    return (
      r.headers.get("content-type")?.includes("application/json")
        ? await r.json()
        : await r.text()
    ) as T;
  }
  queues() {
    return this.request<{ name: string; config: { paused?: boolean } }[]>(
      "/queues",
    );
  }
  create(name: string) {
    return this.request<string>("/queues", { name });
  }
  pause(queue: string, paused = true) {
    return this.request<{ paused: boolean }>(
      "/queues/" + segment(queue),
      { paused },
      undefined,
      "PATCH",
    );
  }
  submit(queue: string, job: Submission, key?: string) {
    return this.request<Job>("/queues/" + segment(queue) + "/jobs", job, key);
  }
  list(queue: string, index: "all" | "dead" = "all", offset = 0) {
    return this.request<string[]>(
      "/queues/" +
        segment(queue) +
        "/jobs?index=" +
        index +
        "&offset=" +
        offset,
    );
  }
  get(id: string) {
    return this.request<Job>("/jobs/" + segment(id));
  }
  history(id: string, offset = 0) {
    return this.request<
      {
        version: string;
        event: { state: string; at: number; reason: string };
      }[]
    >("/jobs/" + segment(id) + "/history?offset=" + offset);
  }
  cancel(id: string) {
    return this.request<Job>("/jobs/" + segment(id) + "/cancel", {});
  }
  replay(id: string) {
    return this.request<Job>("/jobs/" + segment(id) + "/replay", {});
  }
  metrics() {
    return this.request<{
      transitions: Record<string, string>;
      historyBacklog: number;
    }>("/metrics");
  }
}
function segment(s: string) {
  if (!/^[\w-]+$/.test(s)) throw Error("Invalid path");
  return s;
}
