# NULLSHIFT v2.1.0

- Reuse request schemas, combine live grant and policy lookups, preconnect the PostgreSQL pool and preload Redis scripts.
- Pipeline bounded bulk admissions. All validated items can be attempted even if another item fails. Retry with the same ordered batch and key.
- Add an optional Node SDK transport and test cancellation, redirects, quotas, revocation and lost responses.
- See the [performance report](docs/benchmarks-2.1.md). No new database migration.

## NULLSHIFT v2.0.0 — review candidate

## Changes since V1

- [x] Audit and baseline. [Results and priorities](docs/v2-audit.md).
- [x] Typed lifecycle, checked Redis claims, cached Lua and bounded fair scheduling.
- [x] Retry configuration, worker registration, Pub/Sub hints, polling fallback and optional thread termination.
- [x] Snapshot-gated archival, projection repair overrides, read-only reconciliation and pressure gates.
- [x] Scoped and expiring keys, audited rotation and route checks.
- [x] Single-parent jobs, recurring missed-period policies and queue controls.
- [x] V2 paths, bulk actions, cursor snapshot queries, typed SDK, administrative CLI, structured metrics and Compose.
- [x] Automated unit, integration and restart tests. [Performance report](docs/benchmarks-v2.md).
- [x] Operator guide, migration and review notes. No npm publication, tag or public release.

## Upgrade impact

Read the [migration guide](docs/v2.md) before deployment. Existing keys retain admin rights. Unknown new database grants default to no scopes. Queue pauses retain their admission semantics. V2 adds a separate execution pause. Errors now include JSON codes. SDK submissions automatically set idempotency keys. Live lookups fall back to archived snapshots. The API and workers should be upgraded together.

## Remaining limitations

Single Redis primary and PostgreSQL instance. No cluster failover or automatic reconstruction of uncertain jobs. Keys and queues share a trust boundary for privileged operators. Worker isolation is for trusted code. Policy propagation is eventually consistent. Bulk operations can partially succeed. Time-based memory checks and per-queue limits do not provide hard global storage quotas. Archived SQL snapshots, audit records and V1 terminal jobs require separate lifecycle management. Reconciliation reports anomalies and cannot prove that all possible corruptions were detected. Scheduling permits one immutable prerequisite per job. Metrics scan queues and worker keys, so use modest scrape rates. The OpenAPI file inventories operations and submission inputs, with detailed response types in the SDK.

Validation covered short local loads, graceful service restarts and forced worker and API termination. Extended soak testing, disk-loss recovery drills, multi-host network partitions and an independent security assessment remain outstanding. The inherited package metadata declares ISC but the repository has no separate license text. Confirm ISC or consider MIT or Apache-2.0 before distributing under a chosen license.
