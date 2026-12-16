# AGENTS.md — CADTS Engineering Guide

This file provides architectural and statistical guardrails for AI coding assistants working in this repository. Keep changes minimal: **prefer deleting over simplifying, simplifying over optimizing, and optimizing over automating.**

## 1. Non-Negotiable Statistical Invariants

- **Model-based bootstrap training** (behind `execution.Engine`, private implementation in gitignored `internal/proprietary/train.go`, ground truth in `toy_example/hpm_fit.py` lines 1–85):
  - Initial fit (`replicate = 0`) fits each model binding in topological order on design `X_0` (external inputs + upstream initial means + frozen same-batch measurement fallbacks).
  - Each bootstrap replicate `b = 1..B` builds design `X_b` from **replicate `b`'s** upstream means (plus frozen external inputs and measurement fallbacks), draws synthetic observed responses from the **initial fit `M_0` evaluated on `X_b`**, and refits `M_b` on `(X_b, Y_b)`.
  - **Never** replace this with non-parametric row resampling or draw synthetic responses on `X_0`.
- **Prediction intervals (`studentized-bootstrap/v1`, gitignored `internal/proprietary/interval.go`)**:
  - Computes **pointwise prediction intervals for one future measured observation** at each requested `(batch, output)` using studentized roots `(y* - m_b) / s_b`, bounds `m_0 + s_0 * q`, and linear-interpolated empirical quantiles.
  - Never relabel or alter these into confidence intervals for the mean or simultaneous bands without an explicit new method version.
- **Engine isolation boundary (`internal/execution/engine.go`)**:
  - Keep `internal/proprietary/`, `calibration/`, `cmd/cadts/engine_proprietary.go`, and `internal/workbench/engine_proprietary_test.go` gitignored and decoupled from public packages. Public builds must always compile and pass `go test -race ./...` with no proprietary files present.
- **Reproducibility**:
  - Preserve `sha256/v1` seed derivation, `CompiledPlan` SHA-256 digest normalization (`internal/process/compile.go`), and deterministic provider sampling.
- **Do not edit `toy_example/`** — it is an untouched orientation reference.

## 2. Architectural Boundaries

- **Opaque models & operations (`internal/process`)**:
  - `DAGSpec.Validate()` checks graph structure only (including rejecting unused stage inputs). Never hardcode recipe names, operation names, or arities in `internal/process`.
- **Single authorization boundary (`internal/application`)**:
  - All project role policy (`Role`, `Action`, `Can`, `Authorize`, `CanViewJob`, `ValidateMembershipChange`, `CompileTwin`) lives in `internal/application/twin.go`. Route all API and worker checks through it.
- **Provider isolation & OIDC/OBO (`internal/model`, `internal/remote`)**:
  - Model providers own fitted parameters and artifact storage; CADTS stores opaque `FitHandle`s and orchestrates calls.
  - Keep `internal/remote/exchange.go` (RFC 8693 OBO adapter) intact.
  - Preserve the per-operation wire payloads (`POST /v1/{fit,mean,sample,scale}`), `RequestID` idempotency (`409` on digest conflict), and typed `ProviderError` / `IsRetryable` contract documented in [docs/remote/provider-contract.md](docs/remote/provider-contract.md).
- **Explicit JSON contracts**:
  - Every persisted or HTTP wire struct must carry explicit `json:"..."` tags matching existing field names (lower-camel-case on `DAGSpec`/`CompiledPlan`/`CatalogSnapshot`, PascalCase on workbench/execution/remote DTOs).
- **Frontend (`web/`)**:
  - Angular 21.2 standalone components with signals and zero runtime charting/graph dependencies (`web/src/dag-graph.ts`, `web/src/prediction-chart.ts`). Keep raw `@` escaped as `&#64;` in Angular templates.

## 3. Documentation Map

Read the targeted doc before making cross-package changes rather than guessing:
- [docs/README.md](docs/README.md) — package dependency map and per-package mirrors (`application`, `process`, `data`, `model`, `execution`, `remote`, `reference`, `workbench`)
- [docs/remote/provider-contract.md](docs/remote/provider-contract.md) — external model provider HTTP/JSON wire specification
- [MVP_REFERENCE.md](MVP_REFERENCE.md) — runtime topology, API routes, state ownership, and calibration baseline
- [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md) — Kubernetes hosting milestones (Milestones 1–6)
- [skills/cadts-experiments/SKILL.md](skills/cadts-experiments/SKILL.md) — workflow skill for AI agents running digital-twin experiments against the CADTS HTTP API

## 4. Verification Commands

Run before finishing any change:
```sh
go test -race -count=1 ./...
go vet ./...
./web/node_modules/.bin/tsc --noEmit -p web/tsconfig.json
npm --prefix web run build
```

For end-to-end persistence/restart verification against a running local server:
```sh
python3 scripts/workbench_smoke.py train --state /tmp/cadts-smoke.json
# restart cmd/cadts against the same -data directory
python3 scripts/workbench_smoke.py verify --state /tmp/cadts-smoke.json
```
