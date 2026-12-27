# V1 vs V2 measurements

Windows x64, Ryzen 5 3600, Node 26.15, Redis 8.12.2 AOF and PostgreSQL 19 on loopback. Dedicated services retained previous test records between runs. V1 dd7c519 with the load harness added, V2 performance changes through the script caching commit before the worker startup fix. [Raw V2 transcript](v2-verification.txt). One sample per configuration. Variance, growing data sets, OS scheduling and extra monitoring calls affect these numbers.

## Acceptance and processing

Run `npm run bench`. Two independent processes, two slots each, 1200 ms leases. After a single 5200 ms sleep, ten concurrent clients each enqueue 30 echo jobs. Timing includes the SDK and HTTP. Submission throughput excludes draining. The harness waits for all 301 completed snapshots.

| Metric | V1 | V2 |
|---|---:|---:|
| Sleep accepted, ms | 10.39 | 16.65 |
| Completion observed, ms | 5735 | 5640 |
| Submissions/s | 1059 | 746 |
| p50 / p95 / p99, ms | 6.65 / 13.10 / 97.28 | 9.27 / 15.57 / 88.56 |

V2 echo submission throughput fell about 30%. More work happens per request, including automatic idempotency, policy checks, key usage and telemetry. These runs do not isolate each cost. The earlier uncached V2 run achieved 742/s. No clear speedup from caching alone.

## Mixed workload

Run `npm run load` with WORKERS=2 then 1. Twenty clients submit 100 jobs each across four priorities. Every tenth job has an unknown handler, one in ten sleeps 15 ms and every seventh is delayed by 100 ms. One attempt. Terminal throughput counts both successes and expected dead letters and includes projection. The wait and execution means use event timestamps including one warm-up job. Wait includes intentional delays. An idle probe measures one job from pending to processing after three idle seconds.

| Version / workers | Submit s | Drain included s | Terminal/s | p50 / p95 / p99 ms | Mean wait / execution ms | Idle commands | Probe ms | Active commands |
|---|---:|---:|---:|---|---|---:|---:|---:|
| V1 / 2 | 1.20 | 3.05 | 656 | 9.13 / 22.65 / 48.03 | 749 / 3.61 | 561 | 51 | 59619 |
| V2 / 2 | 2.26 | 2.91 | 687 | 12.07 / 19.46 / 28.66 | 229 / 3.09 | 252 | 0 | 128427 |
| V1 / 1 | 1.05 | 5.11 | 391 | 8.42 / 17.24 / 25.74 | 1606 / 3.02 | 291 | 22 | 59616 |
| V2 / 1 | 2.25 | 5.01 | 399 | 11.41 / 20.32 / 34.87 | 1065 / 2.88 | 150 | 1 | 132531 |

Redis INFO counts are server-wide including Lua commands. Pub/Sub reduced idle commands by 55% for two workers. Under load command volume more than doubled. The zero probe value means both events had the same millisecond timestamp. Slower submission also reduces queue buildup. V2 sampled maximum projection lag was 319 ms with two workers and 414 ms with one. The separate SIGKILL recovery test observed completion after 4004 ms including retry delay and a 1700 ms handler.

## Longer V2 run

Set PROFILE=1, ROUNDS=1000 and WORKERS=2 for `npm run load`. This raises the fixture rate limit to 100000. On 20000 mixed jobs submission took 31.31 s, terminal projection took 31.66 s total (632 terminal jobs/s). HTTP p50/95/99 were 6.33/13.57/18.40 ms. Sampled backlog reached 3167 events and lag reached 2300 ms. Redis ended at 31.25 MB including previous runs. API and workers sampled every 250 ms peaked at 432 MB combined RSS and used 26.84 CPU seconds including startup. The load generator and databases are excluded from those process samples. No V1 CPU profile was captured. This is a short load test, not an endurance or production guarantee.
