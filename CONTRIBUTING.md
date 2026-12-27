# Contributing

Start from release/nullshift-v2 and use a focused topic branch. Use Node 24+, npm ci and a disposable Compose project as described in README. Never run integration or load fixtures against shared stores. They create queues, issue temporary administrator keys, run projection and trigger cleanup.

Before requesting review run npm run format, npm run lint, npm test, npm run admin -- migrate, npm run integration and npm run v2. The hosted restart suite runs only on GitHub-hosted CI. Include an invariant or regression test with scheduler changes. Compare the same workload on the same machine when changing hot paths. Keep keys, payloads, database files and repair inputs out of reports.
