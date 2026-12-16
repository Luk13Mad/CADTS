# PostgreSQL Persistence (`internal/postgres`)

Mirrors [internal/postgres](../../internal/postgres).

## Overview

`internal/postgres` implements the hosted relational metadata store and transactional job queue backing [workbench.APIRepository](../../internal/workbench/repository.go), [workbench.WorkerRepository](../../internal/workbench/repository.go), and [workbench.ImportRepository](../../internal/workbench/repository.go).

- **Versioned SQL migrations** (`migrations/0001_initial.sql`, `migrations/0002_job_leasing_and_idempotency.sql`, `migrations/0003_hosted_auth_and_connections.sql`, tracked in `schema_migrations`, `RequiredSchemaVersion = 3`): creates `users`, `external_identities`, `projects`, `project_memberships`, `provider_connections` (with `recipes_json`), `sessions`, `auth_transactions`, `subject_grants` (AES-256-GCM encrypted tokens), `twins`, `twin_revisions`, `datasets`, `jobs` (including `retry_count`, `next_eligible_at`, `waiting_since`, `idempotency_key`, `request_digest`, and partial unique idempotency index), normalized `job_fit_checkpoints` (`PRIMARY KEY (job_id, request_id)`), and `versions` with project-consistent foreign keys.
- **Startup compatibility check** (`CheckSchema`): ensures deployed `api`, `worker`, and `import` processes fail fast if `cadts migrate` has not applied `RequiredSchemaVersion`.
- **Immutable payload indirection**: stores object references (`*_key`, `*_size_bytes`, `*_sha256`, `*_format_version`) alongside relational query summaries (`versions.targets_json`, `versions.plan_json`, `versions.replicates`, `versions.measured_inputs`) so `ProjectView` serves bounded paginated pages without fetching S3 blobs.
- **Orphan tracking** (`ReferencedPayloadKeys`): lists every active dataset, manifest, and job result object key so retention-window garbage collection (`workbench.CleanupUnreferencedPayloads`) can reap uncommitted uploads safely.
