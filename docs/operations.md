# Operating NULLSHIFT V1

Historical reference only. See [V2 operations](v2.md) for current policies and safeguards.

## Read the implementation in seven steps

1. **Foundation** — Run `npm run admin -- migrate` twice and inspect src/db.ts and the migration. PostgreSQL owns queue configuration and hashed keys. Follow the health probe into both stores before tracing a submission.
2. **Queue** — Read src/engine.ts. Redis serializes a Lua operation on a single primary. A sorted set orders ready work by negative priority, then a padded sequence for FIFO ties. Inspect the priority test in tests/integration.ts. Strict priority can starve low-priority work.
3. **Workers** — Run two copies of `npm run worker`. Each slot claims a job and gets a fresh random token. Renewals and final writes require the current token and an unexpired lease measured with Redis time. Worker presence keys expire independently. Inspect the history for worker IDs.
4. **Recovery** — Run `npm run integration`. The test kills a worker after a claim. A live worker in that queue detects expiration, records failed, then schedules retrying after 1, 2, 4… seconds. Exhaustion moves a job to the dead index. Replay resets attempts. Lost responses can cause repeat requests. Use a stable Idempotency-Key and make external effects idempotent by job ID. A crash after an external call can repeat that call.
5. **Scheduling** — Submit a future runAt. Workers promote due jobs every 250 ms or sooner, in batches of 16. A repeating template stays delayed and produces separate child IDs. Missed periods coalesce into one occurrence. Cancel the template to stop future occurrences. Existing children remain independent.
6. **Integration** — Follow examples/client.ts through sdk/index.ts and src/server.ts. Use a separate queue per handler set. Only trusted code belongs in the handler map. Timeouts abort a signal. Handlers must honor cancellation and avoid blocking the event loop. Isolate CPU-bound or uncooperative work in another process.
7. **Measurement** — Run `npm run bench` on disposable stores. Read tests/bench.ts before comparing results. Measure HTTP submission separately from queue wait and service time.

## Recovery boundaries

Redis owns live reads, schedules, leases and transitions. Each transition adds a snapshot to ns:events in the same script. The API drains up to 128 events per batch. One PostgreSQL transaction advances snapshots monotonically and inserts history keyed by job ID and version. After commit the API deletes those stream entries. A crash between commit and deletion causes harmless replay. If PostgreSQL is down, authenticated submissions fail closed. Already connected workers can continue and the stream grows. Restore PostgreSQL and watch historyBacklog fall. If a malformed event blocks the batch, inspect the oldest stream entry privately and correct the projection before restarting. Never discard uncommitted events.

Use a dedicated Redis instance with AOF and noeviction. Monitor disk, memory, historyBacklog, lease expirations and dead letters. Scripts serialize operations but cannot roll back writes on runtime errors. Stop admission before storage is exhausted. Redis persistence settings determine potential acknowledged loss. Default AOF can lose recent writes. After Redis data loss, stop workers, restore a consistent backup, compare snapshot versions with PostgreSQL and reconcile uncertain effects before resubmitting. There is no automatic rebuild or Redis Cluster support. Jobs, indexes and audit records have no automatic retention policy. Plan archival before sustained use.

## Security review

- The service trusts all key holders equally across queues. Use one deployment per trust boundary. Issue independent random keys and remove compromised keys with `npm run admin -- revoke DIGEST` using the SHA-256 hex digest of the ASCII key. Rotation takes effect on subsequent lookups.
- The development Compose network assumes trusted local users. Keep Redis private. For deployment use authenticated TLS connections, dedicated least-privilege accounts, encrypted storage and a TLS reverse proxy with connection and request limits. The API binds IPv4 loopback and ignores forwarded IP headers. Shared proxies share one IP budget.
- Body limit 32 KiB, JSON nesting limit 32 for payloads, result limit 16 KiB. Do not include secrets in jobs. Redis events and PostgreSQL snapshots contain data in cleartext. Application event logs exclude bodies, keys and raw handler errors.
- Rate limits use fixed 60-second windows per key and a separate IP ceiling of five times that budget. Health is public. Queue pause blocks new submissions only. It does not suspend active handlers or recurring templates.
- Run npm audit regularly. Dependency scans and local tests cannot certify production security. Test backups, failover and capacity on your infrastructure.

## Local benchmark

Windows, Node 26.15, Redis 8.12.2 with AOF, PostgreSQL 19, loopback HTTP, two worker processes with two slots each. One sleep job with a 5,200 ms delay inside the handler returned HTTP 202 in 8.76 ms. Polling observed completion at 5,673 ms including worker startup. Then 10 clients submitted 30 echo jobs each. Throughput was 919 accepted requests/s with p50 5.70 ms, p95 12.66 ms and p99 144.05 ms. The harness verified all 301 completed snapshots. This short run measures submission throughput with test rate limits raised. It is not a sustained capacity estimate or service guarantee.
