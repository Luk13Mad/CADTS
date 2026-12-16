# CADTS Operations & Runbook

This runbook documents how to operate, migrate, troubleshoot, back up, and restore local and Kubernetes-hosted CADTS deployments.

See [deploy/README.md](../../deploy/README.md) for container builds, environment variable references, and Kubernetes manifests.

## 1. Profiles & Independent Workloads

* **Local profile (`CADTS_PROFILE=local`):** Single-node workbench (`cadts local -data <dir>`). Stores JSON state under `<dir>/state`, immutable payloads under `<dir>/state/payloads`, and local reference fit artifacts under `<dir>/fits`.
* **Hosted profile (`CADTS_PROFILE=hosted`):** Runs four decoupled workloads from the same binary (`Dockerfile`):
  1. `cadts migrate`: applies additive SQL schema migrations (`0001`–`0003`) via [internal/postgres](../postgres/README.md).
  2. `cadts api`: stateless REST + Angular UI + `/auth/*` + `/openapi.json` + `/llms.txt` + `/healthz`/`/readyz`/`/metrics`.
  3. `cadts worker`: leases queued jobs from PostgreSQL, renews heartbeats (`CADTS_HEARTBEAT_MS`), calls providers via RFC 8693 OBO tokens, and drains cleanly up to `CADTS_DRAIN_TIMEOUT_SEC` on `SIGTERM`. Optional internal `/healthz`, `/readyz`, `/metrics` via `CADTS_WORKER_HEALTH_ADDRESS`.
  4. `cadts reference-provider` (optional): stateless HTTP OLS provider backed by S3 `S3ArtifactStore` conditional `If-None-Match: *` writes so replicas share fit handles seamlessly.

## 2. Monitoring, Probes & Job Operations

* **Liveness (`/healthz`):** Always returns `200 OK` while the process serves HTTP (independent of transient DB/S3 outages).
* **Readiness (`/readyz`):** Bounded timeout (`CADTS_READINESS_TIMEOUT_SEC`, default `2s`). Checks `postgres.CheckSchema` + `s3Store.Ping` on `api`/`worker`, and `S3ArtifactStore.Ping` on `reference-provider`. Flips immediately to `503 Service Unavailable` when draining begins.
* **Metrics (`/metrics`):** Low-cardinality Prometheus metrics (`cadts_jobs_claimed_total`, `cadts_jobs_completed_total`, `cadts_jobs_retries_total`, `cadts_jobs_auth_waits_total`, `cadts_jobs_queue_depth`, `cadts_jobs_queue_age_seconds`, `cadts_active_workers`, `cadts_lease_renewals_total`, `cadts_lease_takeovers_total`, `cadts_job_duration_seconds`, `cadts_provider_calls_total`, `cadts_provider_duration_seconds`, `cadts_audit_events_total`).
* **Cross-service log correlation:** Workers attach `X-CADTS-Job-ID` and `X-CADTS-Attempt-ID` headers on provider RPCs. Both `api`, `worker`, and `reference-provider` emit JSON logs via `slog` carrying `service`, `job_id`, `attempt_id`, `project_id`, `provider`, and `operation` (never credentials or grants).

## 3. Onboarding Providers, Fallback Provenance & Authorization Waits

* **Connecting a provider:** Configure under `providers.<connection_id>` with HTTPS `endpoint`, `audience`, per-operation `scopes`, `namespace` (immutable artifact namespace identifier pinned onto trained `Manifest.Namespaces`), and `authorizedRecipes`. Admins may define convenience aliases (`aliasOf`); new jobs canonicalize to the target connection ID while `Predict` rejects `409 Conflict` if an endpoint's pinned `namespace` diverges from a saved fit's manifest.
* **Measured-fallback provenance:** Run `POST /api/v1/projects/{project}/twins/{twin}/training-preview` before submitting training to review per-edge `EdgeAlignment` (`Forwarded`, `Evaluated`, `Measured`). Non-zero `Measured` / `Manifest.MeasuredInputs > 0` indicates same-batch observed values were frozen into both initial and bootstrap designs due to missing upstream inputs. Surfaces in the UI version badge; interpret uncertainty bounds alongside provenance.
* **Diagnosing `awaiting_authorization`:** Occurs when a user's `SubjectGrant` is missing, expired (without allowed refresh), or rejected with `401` by the upstream provider/IdP (`cadts_jobs_auth_waits_total` increments + security audit logged). Remediation:
  1. Have the initiating user re-authenticate via `/auth/reconsent`.
  2. Resume the queued work with `POST /api/v1/projects/{project}/jobs/{job}/reauthorize`.
  3. Unreauthorized jobs older than `CADTS_WAITING_AUTH_TTL_SEC` are expired cleanly by the worker housekeeping loop.

## 4. Rolling Migrations, Cutover Dry-Run & Rollback Procedure

CADTS uses additive SQL schema migrations (`internal/postgres/migrations/0001_*.sql` through `0003_*.sql`). Both `api` and `worker` verify schema readiness on `/readyz`.

1. **Pre-cutover import dry-run (from local `.cadts-local` to hosted):**
   ```sh
   cadts import -config /etc/cadts/hosted.json -source /path/to/.cadts-local \
     -target-project <project-id> -user-map local-owner=<oidc-sub-id> -dry-run
   ```
   Verify `Ready: true`, `Issues: []`, confirm replay of an existing trained version before routing end-user traffic.
2. **Forward rollout:**
   * Record active container tag and current `SELECT version FROM schema_migrations`.
   * Run `deploy/k8s/migrate-job.yaml` (`cadts migrate`) to completion first.
   * Roll `reference-provider`, `api`, and `worker` deployments cleanly (`terminationGracePeriodSeconds >= CADTS_DRAIN_TIMEOUT_SEC + 15s`). Older queued jobs (`Manifest`/`Job` v1 JSON) remain readable across upgrades.
3. **Rollback:**
   * Because schema changes are additive, roll back `api`/`worker`/`reference-provider` container images to the previously recorded tag without dropping schema columns unless `RequiredSchemaVersion` incompatibility is introduced across major versions (verify via `/readyz`). Published versions remain readable throughout rollback.

## 5. Backup & Restore Drill Checklist

Restore **all three** state planes as a consistent set so trained manifests, fit handles, and datasets match:

1. **PostgreSQL metadata:** `pg_dump` / snapshot covering `projects`, `project_members`, `twins`, `datasets`, `versions`, `jobs`, `job_fit_checkpoints`, and `sessions`/`subject_grants` (note: encrypted with `SessionSecretFile`/`GrantSecretFile` — preserve KMS/secret keys across restore).
2. **S3 workbench payloads:** bucket/prefix containing `datasets`, `manifests`, and `results` (`PayloadRef` objects verified by SHA-256 on read).
3. **Provider artifact namespaces:** S3 `reference-artifacts/` prefix for `reference-provider` (and snapshot coordination with external provider teams).
4. **Verification:** Restore into an isolated target database and object bucket/prefix, run `cadts migrate` / `CheckSchema`, bring up `api` + `worker` + `reference-provider`, wait for `/readyz` (`200 OK`), and execute `scripts/workbench_smoke.py` / a deterministic `Predict` replay against an existing trained `VersionID` to confirm identical numeric output.
