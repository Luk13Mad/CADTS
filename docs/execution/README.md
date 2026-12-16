# `internal/execution`

Mirrors [internal/execution/](../../internal/execution). This package owns deterministic transforms, trained manifest serialization/validation, pruned mean execution, and the pluggable `Engine` interface (`ReviewTraining`, `Train`, `PredictInterval`) implemented by external/proprietary training and uncertainty engines.

## Files in This Package

| Doc | Source Files | Responsibility |
| --- | --- | --- |
| *(this file)* | [engine.go](../../internal/execution/engine.go), [transforms.go](../../internal/execution/transforms.go), [manifest.go](../../internal/execution/manifest.go) | `Engine` interface & registration, shared training/interval DTOs, built-in Go transform operations, and `Manifest` validation/persistence |
| [engine-contract.md](engine-contract.md) | [engine.go](../../internal/execution/engine.go), [conformance.go](../../internal/execution/conformance.go) | Platform contract, wiring guide, and `VerifyEngineContract` conformance suite for slotted-in `Engine` implementations |
| [training.md](training.md) | *(reference specification behind `Engine`)* | Cohort binding, fallback routing (`ReviewTraining`), and replicate-design model-based bootstrap training specification |
| [prediction.md](prediction.md) | [mean.go](../../internal/execution/mean.go) | Pruned mean graph execution (`Executor.Mean`, `MeanWithObserver`) and `studentized-bootstrap/v1` interval specification |

## Deterministic Operations (`transforms.go`)

`DefaultOperations()` registers the Go transform implementations keyed by `OperationVersion{Reference, Version}`:

| Key | Inputs | Outputs | Behavior & Checks |
| --- | --- | --- | --- |
| `{"identity/v1", "1.0.0"}` | 1 column | 1 column | Forwards values and unit unchanged under the requested result name |
| `{"mass_over_volume/v1", "1.0.0"}` | `mass`, `volume` | `concentration` | Enforces `"g"` and `"L"` when units are non-blank, rejects `volume <= 0` and non-finite ratios, returns `"g/L"` |
| `{"sum/v1", "1.0.0"}` | `a`, `b` | `total` | Enforces matching non-blank units (inheriting if one is blank), sums values element-wise, rejects non-finite results |

## Trained Manifest Contract (`manifest.go`)

`Manifest` (`version: "v1"`, `seedVersion: "sha256/v1"`) captures everything required to replay a trained twin even if the workspace catalog or twin definition changes later:
* `Plan` (`process.CompiledPlan` with verified SHA-256 digest)
* `RootSeed`, `DatasetID`, `RunID`
* `Cohorts` (ordered batch IDs per model binding) and `Alignment` (`[]EdgeAlignment` fallback provenance)
* `Initial` (`[]BindingFit` for `replicate == 0`) and `Bootstrap` (`[]BootstrapFit` numbered `1..ReplicateCount`)

```mermaid
flowchart TD
    Read["ReadManifest(reader)"] --> Decode["Decode JSON & ensure EOF\n(no trailing data)"]
    Decode --> Validate["manifest.validate()"]
    Validate --> CheckMeta{"Version == 'v1' AND\nSeedVersion == 'sha256/v1' AND\nPlan.VerifyDigest() ok?"}
    CheckMeta -->|"no"| Err["Return validation error"]
    CheckMeta -->|"yes"| CheckInit{"Initial & Cohorts cover\nexact compiled bindings?"}
    CheckInit -->|"no"| Err
    CheckInit -->|"yes"| CheckBoot{"len(Bootstrap) == ReplicateCount,\nnumbered 1..N, matching ConnectionID?"}
    CheckBoot -->|"no"| Err
    CheckBoot -->|"yes"| Ready["Valid Manifest ready for\nPredict / PredictInterval"]
```
