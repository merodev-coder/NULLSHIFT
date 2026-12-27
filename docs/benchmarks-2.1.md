# NULLSHIFT 2.1 performance notes

Windows x64 on a Ryzen 5 3600 with Node 26.15, PostgreSQL 19 and Redis 8.12 with AOF. Local HTTP, two independent workers with two slots each, 1200 ms leases. No remote network or TLS overhead. The same stores were reused throughout, so previous records, filesystem activity and OS scheduling can affect results.

## Reproduction

After setup and migration, stop the normal API and workers. Use disposable databases. Run `npm run bench` three times with the default Fetch client. Then set SDK_TRANSPORT=node and repeat. The harness starts the API and workers, accepts a single 5200 ms sleep request and observes completion. It then runs ten clients submitting thirty echo jobs each, one per HTTP call. Throughput covers only the echo submission window. The run also waits for all 301 completed PostgreSQL snapshots. Latencies are client measurements, including the SDK and network. The sleep request is the first submission after queue creation and is sensitive to startup effects.

For bulk traffic run `npm run bulk`. Five clients each submit twenty batches of twenty jobs after worker registration. Each call uses one request quota unit and a separate idempotency key per item derived from the batch key and position. The benchmark verifies 2000 distinct IDs and completed SQL snapshots. A batch can partially succeed, including later items after a rejected item. Retry the identical ordered batch with its original key. Throughput is accepted jobs/s, while p95 measures one whole HTTP batch.

## Baseline

Reran commit 203b5a9 immediately before the changes. These are different samples from the original V2 release table.

| Run | Sleep acceptance ms | Echo jobs/s | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|
| 1 | 23.38 | 574.84 | 11.89 | 18.92 | 115.23 |
| 2 | 16.04 | 661.47 | 11.57 | 18.49 | 113.46 |
| 3 | 16.53 | 694.40 | 10.99 | 17.76 | 119.40 |

[Final 2.1 runs](performance-2.1.txt) include the individual observations and separate bulk tests. Compare medians of three runs per column. These small runs cannot establish a production capacity bound.

## Engineering trade-offs

- A prepared PostgreSQL read joins current grants and policy. Requests for the same key and queue waiting in one event-loop turn can share that read. Remove the pending entry before sending SQL. Later requests always use a new snapshot. No credential or authorization result cache. Each request pays its own quota.
- One Redis script charges the IP and an existing credential bucket. New credential buckets require SQL authentication first. Redundant last-used updates are skipped. A revoked key with an already exhausted bucket can return 429 before authentication.
- Before listening, open up to ten connections within POOL_SIZE and load the Lua script. This trades startup cost and database connection headroom for lower burst latency. The pool may retire idle connections. Worker registration primes the execution policy before claims.
- Fetch remains the default. Node applications can pass `{transport:"node"}` as the third constructor argument. The native transport refuses redirects and limits responses to 16 MiB. Keep the default for larger responses. The SDK remains compatible with existing timeout, abort and idempotency options.
- No changes to durability, projection acknowledgment, validation limits or worker lease fencing. The 2.1 tests cover cold-bucket contention, immediate revocation, aborts, redirects and keyed response loss.
