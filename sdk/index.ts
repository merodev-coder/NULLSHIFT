let transport: Promise<typeof import("./node.js")> | undefined;
export class NullshiftError extends Error {
  constructor(
    public status: number,
    public code: string,
    public requestId: string | null,
  ) {
    super("NULLSHIFT HTTP " + status + " " + code);
  }
}
export interface Submission<P = Record<string, unknown>> {
  dependsOn?: string;
  onFailure?: "cancel" | "run";
  missed?: "coalesce" | "skip";
  type: string;
  payload?: P;
  priority?: number;
  attempts?: number;
  timeoutMs?: number;
  delayMs?: number;
  runAt?: string;
  everyMs?: number;
}
export interface Job<
  R = unknown,
  P = Record<string, unknown>,
> extends Submission<P> {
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
  result?: R;
  version: number;
  due: number;
}
export class Nullshift {
  #key: string;
  constructor(
    private url: string,
    key: string,
    private options: {
      signal?: AbortSignal;
      transport?: "node" | "fetch";
      timeoutMs?: number;
      retries?: number;
    } = {},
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
    if (u.username || u.password || u.search || u.hash)
      throw Error("Invalid URL");
    this.url = u.href.replace(/\/$/, "");
    this.#key = key;
  }
  private async request<T>(
    path: string,
    body?: unknown,
    key?: string,
    method = body ? "POST" : "GET",
  ): Promise<T> {
    const retries =
      method === "GET" || key ? Math.min(4, this.options.retries ?? 0) : 0;
    for (let i = 0; ; i++) {
      try {
        const timeout = AbortSignal.timeout(this.options.timeoutMs ?? 10000);
        const send =
          this.options.transport === "node"
            ? (await (transport ??= import("./node.js"))).nodeRequest
            : fetch;
        const r = await send(this.url + path, {
          method,
          redirect: "error",
          signal: this.options.signal
            ? AbortSignal.any([timeout, this.options.signal])
            : timeout,
          headers: {
            authorization: "Bearer " + this.#key,
            "content-type": "application/json",
            ...(key ? { "Idempotency-Key": key } : {}),
          },
          body: JSON.stringify(body),
        });
        if (!r.ok)
          throw new NullshiftError(
            r.status,
            (await r.json().catch(() => ({}))).code || "HTTP_ERROR",
            r.headers.get("x-request-id"),
          );
        return (
          r.headers.get("content-type")?.includes("application/json")
            ? await r.json()
            : await r.text()
        ) as T;
      } catch (e) {
        if (
          i >= retries ||
          this.options.signal?.aborted ||
          (e instanceof NullshiftError &&
            ![429, 502, 503, 504].includes(e.status))
        )
          throw e;
        await new Promise((r) => setTimeout(r, 100 * 2 ** i));
      }
    }
  }
  snapshots(
    q: string,
    state?: Job["state"],
    cursor?: string,
    order: "asc" | "desc" = "asc",
  ) {
    const params = new URLSearchParams({ order });
    if (state) params.set("state", state);
    if (cursor) params.set("cursor", cursor);
    return this.request<{ items: Job[]; next: string | null }>(
      "/queues/" + segment(q) + "/snapshots?" + params,
    );
  }
  workers() {
    return this.request<
      { worker: string; active: number; queue: string; status: string }[]
    >("/workers");
  }
  configure(q: string, data: Partial<QueuePolicy>) {
    return this.request<QueuePolicy>(
      "/queues/" + segment(q),
      data,
      undefined,
      "PATCH",
    );
  }
  bulk(q: string, jobs: Submission[], key: string = crypto.randomUUID()) {
    return this.request<Job[]>("/queues/" + segment(q) + "/bulk", jobs, key);
  }
  change(action: "cancel" | "replay", ids: string[]) {
    return this.request<{ id: string; changed: boolean }[]>(
      "/bulk/" + action,
      ids,
    );
  }
  async wait<R = unknown>(id: string, timeoutMs = 30000, interval = 250) {
    const end = Date.now() + timeoutMs;
    while (Date.now() < end) {
      const job = await this.get<R>(id);
      if (["completed", "cancelled", "dead-lettered"].includes(job.state))
        return job;
      await new Promise((r) => setTimeout(r, interval));
    }
    throw Error("Polling timeout");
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
  submit<R = unknown, P = Record<string, unknown>>(
    queue: string,
    job: Submission<P>,
    key: string = crypto.randomUUID(),
  ) {
    return this.request<Job<R, P>>(
      "/queues/" + segment(queue) + "/jobs",
      job,
      key,
    );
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
  get<R = unknown>(id: string) {
    return this.request<Job<R>>("/jobs/" + segment(id));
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
      gauges: Record<string, number>;
      timing: Record<string, string>;
    }>("/metrics");
  }
}
export interface QueuePolicy {
  paused: boolean;
  executionPaused: boolean;
  maxPending: number;
  maxConcurrent: number;
  attempts: number;
  timeoutMs: number;
  backoff: "fixed" | "exponential";
  baseMs: number;
  capMs: number;
  jitter: number;
  fairEvery: number;
  completed: number;
  cancelled: number;
  "dead-lettered": number;
  history: number;
  idempotency: number;
}
function segment(s: string) {
  if (!/^[\w-]+$/.test(s)) throw Error("Invalid path");
  return s;
}
