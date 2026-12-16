# CADTS Internal Architecture Documentation

This directory mirrors the Go implementation in [internal/](../internal) for human readers. It documents how CADTS compiles process DAGs, aligns batch cohorts, orchestrates model-based bootstrap training, computes `studentized-bootstrap/v1` prediction intervals, delegates caller credentials, and persists local workbench jobs.

## Package Dependency Map

```mermaid
flowchart LR
    CMD["cmd/cadts\n(local|api|worker|reference-provider|migrate|import)"] --> CFG["internal/config"]
    CMD --> AUTH["internal/auth"]
    CMD --> WB["internal/workbench"]
    CMD --> PG["internal/postgres"]
    CMD --> ST["internal/storage"]
    CMD --> REF["internal/reference"]
    CMD --> REM["internal/remote"]
    CMD --> EX["internal/execution"]
    CMD --> PROC["internal/process"]

    AUTH --> MOD
    AUTH --> REM
    PG --> AUTH
    PG --> WB
    PG --> APP
    PG --> EX
    PG --> MOD
    PG --> PROC
    PG --> REM
    ST --> WB

    CFG --> REM
    CFG --> WB

    WB --> APP["internal/application"]
    WB --> EX
    WB --> REM
    WB --> MOD["internal/model"]
    WB --> DATA["internal/data"]
    WB --> PROC

    APP --> PROC
    EX --> MOD
    EX --> PROC
    EX --> DATA
    REM --> MOD
    REM --> DATA
    REF --> MOD
    REF --> PROC
    REF --> DATA
    MOD --> DATA
```

## Directory Index

| Docs | Mirrored Package | Responsibility |
| --- | --- | --- |
| [application/](application/README.md) | [internal/application](../internal/application) | Project roles (`owner`, `creator`, `consumer`), authorization policies, membership validation, and `CompileTwin` |
| [auth/](auth/README.md) | [internal/auth](../internal/auth) | Pure-stdlib OIDC PKCE login/reconsent, session/CSRF & Bearer JWT auth, AES-256-GCM grant storage, OBO `GrantSource`, and provider `JWTAuthorizer` |
| [process/](process/README.md) | [internal/process](../internal/process) | `DAGSpec` schema, structural validation, topological sorting, catalog binding, SHA-256 plan digest |
| [data/](data/README.md) | [internal/data](../internal/data) | Finite numeric `Batch` tables, batch-ID/column alignment, `Match`, and unit-checked `Dataset.Select` |
| [model/](model/README.md) | [internal/model](../internal/model) | `Binding`, `FitHandle`, `Caller`, `*Provider` / `*Transport` interfaces, caller-bound adapters |
| [execution/](execution/README.md) | [internal/execution](../internal/execution) | Pluggable `Engine` interface, transforms, manifest format, and pruned mean execution |
| [remote/](remote/README.md) | [internal/remote](../internal/remote) | Batched `/v1/{fit,mean,sample,scale}` HTTP client/server and RFC 8693 `TokenExchange` |
| [reference/](reference/README.md) | [internal/reference](../internal/reference) | Built-in catalog, idempotent fit artifact storage, QR-based Gaussian OLS fitting & sampling |
| [config/](config/README.md) | [internal/config](../internal/config) | Versioned `v1` startup configuration, JSON/env/secret-file loading, alias resolution, and role validation (`local`, `api`, `worker`, `reference-provider`, `migrate`, `import`) |
| [postgres/](postgres/README.md) | [internal/postgres](../internal/postgres) | Versioned PostgreSQL migrations, `CheckSchema`, transactional `APIRepository` / `WorkerRepository` / `ImportRepository`, and normalized `job_fit_checkpoints` |
| [operations/](operations/README.md) | [deploy/](../deploy) | Operator runbook for local/hosted runtime, probes & telemetry, fallback provenance, auth waits, rolling migrations, and backup/restore drills |
| [runtime/](runtime/README.md) | [internal/runtime](../internal/runtime) | Liveness (`/healthz`), bounded dependency readiness (`/readyz`), and termination drain state |
| [storage/](storage/README.md) | [internal/storage](../internal/storage) | S3-compatible AWS SigV4 `PayloadStore`, `ListablePayloadStore`, and shared `reference.ArtifactStore` with conditional create and SHA-256 verification |
| [telemetry/](telemetry/README.md) | [internal/telemetry](../internal/telemetry) | Structured JSON `slog` logging, bounded-label Prometheus `/metrics`, and security audit events |
| [workbench/](workbench/README.md) | [internal/workbench](../internal/workbench) | `APIRepository` / `WorkerRepository` / `PayloadStore` contracts, local `Store`, offline workspace importer (`cadts import`), proxy-aware `OriginPolicy`, `/api/v1` HTTP API, `/openapi.json`, `/llms.txt`, leased `Runner` |
