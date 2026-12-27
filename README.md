# NULLSHIFT

**Background jobs. Built for reliability.**

NULLSHIFT is a backend-only TypeScript job engine. Submit work through Express, return an ID to your caller and let independent Node processes run trusted handlers. Redis Lua scripts coordinate claims and retries. PostgreSQL stores API key digests, queue settings, snapshots and execution history.

In a [local benchmark](docs/operations.md#local-benchmark), a 5.2-second job took **8.76 ms to accept** and 5.67 seconds to observe as complete. Delivery is at least once. Make side effects safe to repeat.

## Quickstart

Use Node 24+ and Docker Compose v2 on a fresh checkout. For existing services, copy .env.example to .env and configure dedicated PostgreSQL and Redis instances instead of running setup and Compose.

```sh
npm ci
node setup.mjs
docker compose up -d --wait
npm test
npm run admin -- migrate
npm run integration
npm run bench
npm run admin -- key
```

Setup generates a random local password and refuses to overwrite .env. Tests and benchmarks start their own API and workers. Use disposable databases and a free PORT. They leave job records for inspection. Save the key printed by the last command securely.

Run `npm start` and `npm run worker` in separate terminals. Check [health](http://127.0.0.1:3000/health). Set API_KEY in your client environment and run `node --env-file=.env dist/examples/client.js`. The example prints a job ID. Use the SDK to fetch its status.

```ts
import { Nullshift } from "./sdk/index.js"
const jobs = new Nullshift("http://127.0.0.1:3000", process.env.API_KEY!)
const job = await jobs.submit("default", {
  type: "echo", payload: { message: "hello" }
}, crypto.randomUUID())
console.log(await jobs.get(job.id))
```

The root package exports the compiled SDK. After building, install the local directory in another TypeScript app with `npm install ../NULLSHIFT` and import from `nullshift`.

## Register work

The default worker supports echo and sleep. For a custom queue, create it via `await jobs.create("reports")`, add a file under examples, then build and run the compiled file with Node and your env file.

```ts
import { run, type Handler } from "../src/worker.js"
const count: Handler = async ({ rows }, { signal }) => {
  signal.throwIfAborted()
  if (!Array.isArray(rows)) throw Error("Expected rows")
  return { count: rows.length }
}
await run(new Map([["count", count]]), "reports")
```

Scale by starting more copies with the same handlers. CONCURRENCY controls slots per process. Keep a worker running for each queue that needs scheduled work or recovery. SIGTERM and SIGINT stop new claims and let running handlers finish.

- [HTTP and SDK inputs](docs/api.md)
- [Architecture walkthrough, security and recovery](docs/operations.md)
- [Live failure and concurrency tests](tests/integration.ts)
