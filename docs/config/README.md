# `internal/config`

Mirrors [internal/config/config.go](../../internal/config/config.go).

Defines versioned (`v1`) startup configuration loaded from an optional JSON config file (`CADTS_CONFIG` or `-config`), environment variable overrides, and mounted secret files (`ResolveSecret`).

## Profiles & Runtime Roles

* **Profiles:** `local` (default single-node workbench) and `hosted` (Kubernetes deployment requiring external DB, S3-compatible object storage, OIDC, HTTPS `publicOrigin`, and forbidding `local-owner`).
* **Roles:** `local`, `api`, `worker`, `reference-provider`, `migrate`.

`Config.Validate(role)` enforces role-specific startup invariants, validates `OriginPolicy`, resolves `providers.*.aliasOf` chains (rejecting cycles/unknown targets), and bounds worker concurrency (`1..16`).
