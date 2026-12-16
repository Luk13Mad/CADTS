# Training Pipeline Specification (`execution.Engine`)

Interface & platform contract:
* [engine.go](../../internal/execution/engine.go) — `Engine` (`ReviewTraining`, `Train`), `TrainingRequest`, `TrainingBinding`, `EdgeAlignment`, `TrainOptions`
* [engine-contract.md](engine-contract.md) — required invariants, wiring, and `VerifyEngineContract`

*Note: This document specifies the published reference training algorithm behind `execution.Engine`. The reference implementation is licensed separately and excluded from the public repository.*

## 1. Cohort Binding & Fallback Routing (`ReviewTraining`)

Because different process stages often have observations on different sets of historical batches, `planTraining` resolves every batch in every model's cohort **before any model fit is dispatched**:

1. **Bind cohorts (`bindObservations`):** Validates batch IDs and selects observed responses (`binding.Responses`) per model binding, enforcing declared units and exact binding coverage.
2. **Resolve upstream sources (`modelAvailable` / `resolvePort`):** For each model in topological order and each batch ID in its cohort, `planTraining` indexes required external columns and chooses one of three sources per transform input:
   * **Forwarded:** The batch is in the upstream writer's fit cohort (`cohortRows[id]`), so its fitted mean is forwarded directly.
   * **Evaluated:** The batch is outside the upstream fit cohort, but all upstream predictors exist, so the fitted upstream model can be evaluated for that batch.
   * **Measured:** Upstream predictors are missing (`errUnavailableRow`), so CADTS falls back to an explicitly mapped same-batch observation (`observed[port]`) for that port and batch ID.
   * If neither an evaluable upstream mean nor a same-batch measurement exists, planning fails immediately before any provider call.
3. **Prune unused evaluations (`requireInputs`):** Marks only the transform and upstream model rows actually needed by the chosen routes (`evaluate` maps), avoiding unnecessary evaluations on discarded fallback branches.

```mermaid
flowchart TD
    Batch["Batch ID in downstream cohort"] --> CheckUp{"Upstream model inputs\navailable for batch?"}
    CheckUp -->|"yes"| InCohort{"Batch in upstream\nfit cohort?"}
    InCohort -->|"yes"| Fwd["Source = Forwarded\n(use upstream fitted mean)"]
    InCohort -->|"no"| Eval["Source = Evaluated\n(evaluate upstream fit on batch)"]
    CheckUp -->|"no (errUnavailableRow)"| CheckMeas{"Same-batch observation\nmapped for port?"}
    CheckMeas -->|"yes"| Meas["Source = Measured\n(freeze raw observation across replicates)"]
    CheckMeas -->|"no"| Fail["Fail before provider dispatch\n(identify batch and port)"]
```

## 2. Bootstrap Training (`Train`)

`Trainer.Train` runs two phases:

1. **Initial graph (`replicate == 0`):** Walks `plan.Steps` in topological order. Each `fitBinding` builds `design` ($X_0$) from external inputs, initial upstream means, and frozen measurement fallbacks, calls `Provider.Fit` on `binding.cohort` (real observations), and evaluates `Provider.Mean` for any downstream or outside-cohort `evaluate` batch IDs.
2. **Bootstrap replicates (`replicate == 1..Replicates`):** Runs up to `ReplicateWorkers` goroutines in parallel. In each replicate:
   * Each `fitBinding` builds `design` ($X_b$) using the replicate's forwarded upstream means (plus the same external inputs and frozen measurement fallbacks).
   * Calls `Provider.SampleObserved(ctx, initial, design.Clone(), seed)` — evaluating the **initial** fit handle on the **replicate's** design ($X_b$) to draw synthetic responses.
   * Matches the returned rows/columns to `design.IDs` and expected units, then calls `Provider.Fit` on `design.Clone()` ($X_b$) and those synthetic responses.
   * Evaluates `Provider.Mean` on the newly fitted replicate handle for downstream stages.

### Deterministic Seeds & Idempotent Fit Keys

* `trainingSeed(rootSeed, binding, replicate, purpose)` hashes `["cadts-seed/v1", rootSeed, stage, model, replicate, purpose]` with SHA-256 (`purpose` is `"sample-observed"` or `"fit"`).
* `fitRequestID(runID, binding, replicate)` hashes `["cadts-fit/v1", runID, stage, model, replicate]` so retries/recoveries send the exact same `RequestID` per fit.
