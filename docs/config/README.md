# `internal/config`

Mirrors [internal/config/config.go](../../internal/config/config.go).

Defines versioned (`v1`) startup configuration loaded from an optional JSON config file (`CADTS_CONFIG` or `-config`), environment variable overrides, and mounted secret files (`ResolveSecret`).

## Profiles & Runtime Roles

* **Profiles:** `local` (default single-node workbench) and `hosted` (Kubernetes deployment requiring external DB, S3-compatible object storage, OIDC, HTTPS `publicOrigin`, and forbidding `local-owner`).
* **Roles:** `local`, `api`, `worker`, `reference-provider`, `migrate`, `import`, plus the HTTP client CLI wrapper `client` (`CADTS_BASE_URL`, `CADTS_TOKEN`).
* **Worker & probe tuning:** `perConnectionLimit` (`CADTS_PER_CONNECTION_LIMIT`, `0..64`, default `4`), `maxRetries` (`CADTS_MAX_RETRIES`, `0..20`, default `3`), `retryBaseDelayMs` (`CADTS_RETRY_BASE_DELAY_MS`), `retryMaxDelayMs` (`CADTS_RETRY_MAX_DELAY_MS`), `drainTimeoutSec` (`CADTS_DRAIN_TIMEOUT_SEC`, default `30` hosted), `healthAddress` (`CADTS_WORKER_HEALTH_ADDRESS`), and `listen.readinessTimeoutSec` (`CADTS_READINESS_TIMEOUT_SEC`, default `2`).

`Config.Validate(role)` enforces role-specific startup invariants, validates `OriginPolicy`, resolves `providers.*.aliasOf` chains (rejecting cycles/unknown targets), and bounds worker concurrency (`1..16`), per-connection limits (`0..64`), and retry budgets (`0..20`).
