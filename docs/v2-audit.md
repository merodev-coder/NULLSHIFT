# V2 audit of dd7c519

Verified on Windows with Node 26.15 and dedicated PostgreSQL and Redis. Strict build, three unit tests and the live integration suite passed. 300 echo submissions yielded 1059/s and p50/95/99 of 6.65/13.10/97.28 ms. A 5200 ms sleep returned in 10.39 ms and completed by 5735 ms.

Keep the native clients, lease token comparisons, atomic transitions, idempotent version checks and commit-before-delete stream projection.

1. High. ZPOPMIN precedes record validation. A missing or invalid record can consume a ready entry. Lua errors cannot undo writes. Validate before removal and extract a tested transition model.
2. High. Keys grant unrestricted access. Scope both direct and nested routes and keep legacy keys explicitly administrative during migration.
3. High. No capacity or cleanup bounds. Poison events block projection and memory grows. Add admission gates, repair tooling and snapshot-checked archival.
4. Medium. Polling every 75 ms per slot, strict starvation, cooperative-only cancellation and missing identity reporting. Add wake hints with fallback, fairness, thread execution and lease-aware controls.
5. Medium. Offset listing can shift. SDK lacks cancellation and bounded retries. Add cursor reads, error codes, metrics and tests.

Upgrade in a maintenance window. Do not run mixed worker versions during policy rollout. Keep V1 paths, pause semantics and persisted records. Review final limitations in the release notes.
