# NULLSHIFT V2

[![V2 tests](https://github.com/merodev-coder/NULLSHIFT/actions/workflows/test.yml/badge.svg?branch=release%2Fnullshift-v2)](https://github.com/merodev-coder/NULLSHIFT/actions/workflows/test.yml?query=branch%3Arelease%2Fnullshift-v2)

**Background jobs. Built for reliability.**

A backend-only TypeScript job engine with a custom Redis scheduler, independent Node workers and PostgreSQL history. Submit a job over HTTP and get its ID while a worker handles the slow part. Delivery is at least once. Use the job ID to deduplicate external effects.

## V2 test results

[GitHub Actions verification](https://github.com/merodev-coder/NULLSHIFT/actions/runs/52034791506) includes real PostgreSQL and Redis restarts, worker termination, API restart, scoped access checks and a container build. Open the workflow artifact for its test log. The benchmarks below ran locally.

| Windows loopback | V1 | V2 |
|---|---:|---:|
| 5.2 s handler, HTTP acceptance | 10.39 ms | 16.65 ms |
| 300 echo jobs, submissions per second | 1,059 | 746 |
| Two workers, Redis commands in 3 idle seconds | 561 | 252 |
| 2,000 mixed jobs, mean time until first claim | 749 ms | 229 ms |

The longer V2 run projected **20,000 terminal jobs in 31.66 seconds** with **13.57 ms p95 HTTP latency**. This includes deliberate failures. V2 used fewer idle Redis commands and more commands under load. Echo submissions slowed by about 30%.

![Selected output from local unit, integration, recovery and mixed load tests](docs/v2-verification.png)

[Full local transcript](docs/v2-verification.txt) · [Methodology and regressions](docs/benchmarks-v2.md) · [V2 tests](tests/v2.ts) · [V1 evidence](docs/verification.txt)

## Architecture

```mermaid
flowchart LR
 Client[SDK or HTTP] --> API[Express]
 API -->|grants and policies| PG[(PostgreSQL)]
 API -->|atomic Lua operations| R[(Redis)]
 R -->|wake hints| W[Worker pool]
 W -->|claims, leases, retries, schedules| R
 R -->|transition stream| P[Projector in API]
 P -->|versioned transaction| PG
```

```mermaid
stateDiagram-v2
 [*] --> delayed
 [*] --> pending
 delayed --> pending
 pending --> processing
 processing --> completed
 processing --> failed
 failed --> retrying
 retrying --> pending
 failed --> dead_lettered
 dead_lettered --> pending: replay
 pending --> cancelled
 processing --> cancelled
 delayed --> cancelled
 retrying --> cancelled
```

## Quickstart

Use Node 24+ and Docker Compose v2 on a fresh checkout. For existing services, copy .env.example to .env and configure dedicated PostgreSQL and Redis instances instead of running setup and Compose.

```sh
git clone --branch release/nullshift-v2 https://github.com/merodev-coder/NULLSHIFT.git
cd NULLSHIFT
npm ci
node setup.mjs
docker compose up -d --wait
npm test
npm run admin -- migrate
npm run integration
npm run v2
npm run bench
npm run load
npm run admin -- key
```

Setup generates a random local password and refuses to overwrite .env. Tests and benchmarks start their own API and workers. Use disposable databases and a free PORT. They leave job records for inspection. Save the key printed by the last command securely.

Run `npm start` and `npm run worker` in separate terminals. Check [health](http://127.0.0.1:3000/health). Set API_KEY in your client environment and run `node --env-file=.env dist/examples/client.js`. The example prints a job ID. Use the SDK to fetch its status.

```ts
import { Nullshift } from "./sdk/index.js"
const jobs = new Nullshift("http://127.0.0.1:3000/api/v2", process.env.API_KEY!, { retries: 2 })
const job = await jobs.submit("default", {
  type: "echo", payload: { message: "hello" }
}, crypto.randomUUID())
console.log(await jobs.wait(job.id))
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

## Learn and operate

- [V2 API, CLI, migration, backups and security](docs/v2.md)
- [OpenAPI route reference](docs/openapi.json) and [base HTTP contract](docs/api.md)
- [Implementation audit](docs/v2-audit.md) and [release notes and limitations](CHANGELOG.md)
- [Contributing](CONTRIBUTING.md)

To run the entire stack with two workers after generating .env, use `docker compose -f compose.yaml -f compose.app.yaml up --build --scale worker=2`. Stop other local API processes first. For isolated tests use `docker compose -f compose.test.yaml up -d --wait` instead of the development stack. These configurations share host ports.
