# `internal/runtime`

Mirrors [internal/runtime/probes.go](../../internal/runtime/probes.go).

Provides `ReadinessState` for Kubernetes liveness (`GET /healthz`), dependency-checked readiness (`GET /readyz`), and graceful termination draining (`StartDrain`).

* `/healthz` returns `200 OK` while the process is alive, remaining independent of database or object-store outages.
* `/readyz` enforces a bounded timeout (default `2s`, configurable via `CADTS_READINESS_TIMEOUT_SEC`) across registered `ReadinessCheck` functions and flips immediately to `503 Service Unavailable` during startup or after `StartDrain()` is triggered on `SIGTERM`.
