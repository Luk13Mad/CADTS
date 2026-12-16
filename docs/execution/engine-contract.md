# CADTS Execution Engine Contract (`internal/execution/engine.go`)

CADTS separates the **open orchestration platform** (DAG compiler, deterministic transforms, manifest persistence, pruned mean execution, authorization, HTTP API/UI, and remote provider transport) from the **statistical training and uncertainty engine** behind the [`execution.Engine`](../../internal/execution/engine.go) interface.

Without a registered engine, CADTS still compiles DAGs, manages projects/twins/datasets, and evaluates mean predictions on existing manifests (`Manifest.Predict`), while training preview, training, and interval prediction return `execution.ErrEngineUnavailable` (HTTP `501 Not Implemented` on the API).

## 1. Interface Overview

```go
type Engine interface {
    ReviewTraining(ctx context.Context, plan process.CompiledPlan, req TrainingRequest, ops Operations) ([]EdgeAlignment, error)
    Train(ctx context.Context, plan process.CompiledPlan, req TrainingRequest, opts TrainOptions) (Manifest, error)
    PredictInterval(ctx context.Context, manifest Manifest, inputs data.Batch, targets []process.PortRef, opts IntervalOptions) (IntervalPrediction, error)
}
```

## 2. Required Platform Contract (Any Implementation)

Any implementation slotted behind `execution.Engine` — whether the licensed model-based bootstrap reference engine, a mean-only engine, or an alternative uncertainty method (e.g., conformal or Bayesian) — must satisfy these invariants so checkpointing, persistence, authorization, and the Angular workbench operate cleanly:

### `ReviewTraining`
- Verify `plan.VerifyDigest()` and confirm every transform operation in `plan` is registered in `ops`.
- Validate all cohorts (`BatchIDs`), response mappings, external input mappings, and declared units **before** any provider call.
- Return per-edge provenance (`[]EdgeAlignment`) classifying each required downstream batch as `Forwarded` (from upstream fit cohort), `Evaluated` (outside upstream fit cohort, evaluated via upstream fit), or `Measured` (same-batch observation fallback when upstream inputs are missing).
- The provenance returned by `ReviewTraining` must match what `Train` will use.

### `Train`
- Validate `ctx.Err()`, `opts.Provider != nil`, non-blank `req.RunID` and `req.DatasetID`, `req.Replicates >= 0`, and `plan.VerifyDigest()`.
- Produce a [`Manifest`](../../internal/execution/manifest.go) that passes `manifest.Validate()` (`Version: "v1"`, `SeedVersion: "sha256/v1"`, matching `RunID`, `DatasetID`, `RootSeed`, complete `Initial` fits, `Cohorts` covering every compiled binding, `Alignment`, and `len(Bootstrap) == req.Replicates` numbered `1..Replicates`).
- When `req.Replicates == 0`, fit only the initial graph (`len(manifest.Bootstrap) == 0`).
- **Checkpoint & retry idempotency**: Issue unique, deterministic `model.FitRequest.RequestID` values per `(RunID, binding, replicate)`. Re-running `Train` with the same `RunID` after a crash or retry must emit the exact same `RequestID`s so `workbench.Runner`'s JSONL fit checkpoints and provider-side idempotency replay without duplicate fits.
- Enforce unit compatibility on provider responses (`Mean` and `SampleObserved`) and verify every returned `FitHandle.ConnectionID` matches the binding's configured connection.
- Bound replicate concurrency with `opts.ReplicateWorkers` (`<= 1` serial) and abort promptly on `ctx` cancellation.

### `PredictInterval`
- Validate `manifest.Validate()`, `opts.Provider != nil`, `0 < opts.Level < 1`, and sufficient saved replicates (e.g., `len(manifest.Bootstrap) >= 2`).
- Return an `IntervalPrediction` whose `IDs` match `inputs.IDs`, `Outputs` match `targets` in order, `Method` is a non-empty versioned identifier, `Level == opts.Level`, and `Bounds` has one entry per target with finite `Lower[i] <= Upper[i]`.
- When `opts.OnReplicate != nil`, invoke it as replicates complete with counts in `1..Replicates` so the workbench progress bar updates live.
- **Optional half-violin profiles (`Bounds.Distributions`)**: If populated, supply one `Distribution` per batch row with normalized density values in `[0, 1]` over an evenly spaced grid `[Min, Max]` covering `[Lower, Upper]`. If omitted, the UI falls back to point + interval bar rendering.
- Respect `opts.ReplicateWorkers` and `ctx` cancellation.

### Public Building Blocks in `internal/execution`
Implementations can reuse these exported helpers from `internal/execution`:
- `Manifest.Validate()` and `FitIndex([]BindingFit)` ([manifest.go](../../internal/execution/manifest.go))
- `Executor.Mean`, `Executor.MeanWithObserver`, `EvaluateModel`, `EvaluateTransform`, `ResultNames` ([mean.go](../../internal/execution/mean.go))
- `DefaultOperations()` ([transforms.go](../../internal/execution/transforms.go))

## 3. Reference Statistical Specification

The intended reference algorithm for CADTS is the published **model-based replicate-design bootstrap** with **`studentized-bootstrap/v1` pointwise prediction intervals** (for one future measured observation at each `(batch, output)` setting):
- Training design, partial-cohort fallback routing, and replicate-design synthetic sampling: [training.md](training.md)
- Studentized root calculation, quantile inversion, and density profiles: [prediction.md](prediction.md)

The reference implementation of this algorithm is licensed separately and excluded from the public repository.

## 4. Wiring & Conformance Testing

### Wiring an Engine
Register a process-wide default at startup (e.g., from a private package's `init()` imported by a local build file):

```go
package myengine

import "github.com/Luk13Mad/cadts/internal/execution"

func init() {
    execution.RegisterDefaultEngine(MyEngine{})
}
```

Or inject an implementation explicitly into `workbench.API{Engine: myEngine}` and `workbench.Runner{Engine: myEngine}`.

### Verifying Conformance
Every `Engine` implementation should run the public black-box conformance suite from its own test package:

```go
func TestEngineConformance(t *testing.T) {
    execution.VerifyEngineContract(t, MyEngine{})
}
```

`execution.VerifyEngineContract` ([conformance.go](../../internal/execution/conformance.go)) checks fallback alignment provenance, unit and digest validation, `Manifest.Validate()`, deterministic `FitRequest.RequestID`s across retries, zero-replicate training, context cancellation, ordered finite bounds, `OnReplicate` progress bounds, and normalized `Distribution` grids.
