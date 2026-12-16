# `internal/telemetry`

Mirrors [internal/telemetry/telemetry.go](../../internal/telemetry/telemetry.go).

Provides structured JSON logging via `log/slog`, bounded-label Prometheus exposition (`GET /metrics`), and security audit event recording without logging tokens, secrets, or grants.

* **Logs:** Emits service-scoped JSON log lines carrying `project_id`, `job_id`, `attempt_id`, `provider`, and `operation` correlation fields. The `remote.Transport` also forwards `X-CADTS-Job-ID` and `X-CADTS-Attempt-ID` headers to external model providers.
* **Metrics (`GET /metrics`):** Tracks `cadts_jobs_claimed_total`, `cadts_jobs_completed_total`, `cadts_jobs_retries_total`, `cadts_jobs_auth_waits_total`, `cadts_jobs_queue_depth`, `cadts_jobs_queue_age_seconds`, `cadts_active_workers`, `cadts_lease_renewals_total`, `cadts_lease_takeovers_total`, `cadts_job_duration_seconds`, `cadts_provider_calls_total`, `cadts_provider_duration_seconds`, and `cadts_audit_events_total` using only low-cardinality labels (`kind`, `status`, `provider`, `operation`, `outcome`, `action`).
* **Audit Events:** Recorded for membership mutations (`PUT /api/v1/projects/{project}/members/{member}`), job reauthorizations (`POST /api/v1/projects/{project}/jobs/{job}/reauthorize`), and delegated provider denials.
