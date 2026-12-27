# Base HTTP reference

For V2, prefix paths with /api/v2 and see [V2 permissions, errors and extensions](v2.md).

Use JSON and `Authorization: Bearer <key>` except on GET /health. Responses are JSON except for queue creation, which returns HTTP status text. IDs are UUIDs. Queue names, handler names and optional Idempotency-Key headers accept 1–64 ASCII letters, digits, underscores or hyphens.

| Method and path | Behavior |
| --- | --- |
| GET /health | 200 if both stores respond, otherwise 503 |
| GET /queues | Names and configuration |
| POST /queues | Send `{"name":"emails"}` and optional paused boolean. Returns 201 |
| PATCH /queues/:queue | Send `{"paused":true}` to block new submissions |
| POST /queues/:queue/jobs | 202 with current job, including its id |
| GET /queues/:queue/jobs | Up to 100 IDs by descending creation score. Use ?index=dead for dead letters and &offset=100 to page |
| GET /jobs/:id | Live job, state, attempt, version, timing and optional result |
| GET /jobs/:id/history | Up to 100 durable events in version order, eventually consistent. Supports ?offset=100 |
| POST /jobs/:id/cancel | Cancel queued, scheduled, retrying or processing work |
| POST /jobs/:id/replay | Move dead letter back to pending |
| GET /metrics | Cumulative transition counts by destination state and unprojected stream length |

Example submission

```json
{"type":"echo","payload":{"order":123},"priority":5,"attempts":3,"timeoutMs":30000,"delayMs":500}
```

Only type is required. Payload defaults to an empty object. Priority ranges from 0 (default) to 9 (highest), total attempts from 1 to 12 (default 3), timeout from 10 to 3600000 ms (default 30000). Choose delayMs (0–31536000000) or runAt (UTC ISO timestamp ending in Z). Optional everyMs (1000–31536000000) creates a repeating template starting at the requested time or immediately.

Idempotency defaults to 24 hours per queue. Resend the same body with the same key, preserving payload property order. Different content returns 409. Other errors include 400 invalid request, 401 missing or revoked credentials, 404 unknown resource, 409 state conflict or paused queue, 413 oversized body, 415 unsupported encoding, 429 limit and 503 unavailable. Retry ambiguous submissions with the original key.
