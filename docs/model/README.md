# `internal/model`

Mirrors:
* [mean.go](../../internal/model/mean.go) — `Binding`, `FitHandle`, `Caller`, `MeanProvider`, `MeanTransport`, `ForCaller`
* [training.go](../../internal/model/training.go) — `Recipe`, `FitRequest`, `TrainingProvider`, `TrainingTransport`, `TrainingForCaller`
* [interval.go](../../internal/model/interval.go) — `IntervalProvider`, `IntervalTransport`, `IntervalsForCaller`

## Design Pattern: Caller-Bound Adapters

The execution engine (`internal/execution`) never handles HTTP URLs, bearer tokens, or `Caller` structs directly. Instead, `internal/model` defines two parallel sets of interfaces:

1. **Execution-facing `*Provider` interfaces** (`MeanProvider`, `TrainingProvider`, `IntervalProvider`): Do **not** take `Caller`.
2. **Transport-facing `*Transport` interfaces** (`MeanTransport`, `TrainingTransport`, `IntervalTransport`): Accept `Caller` (`ProjectID`, `UserID`) so the transport layer can acquire delegated per-user credentials and pass caller identity to remote providers.

`ForCaller`, `TrainingForCaller`, and `IntervalsForCaller` validate the `Caller` and `FitHandle`/`ConnectionID` inputs and bind them together into lightweight adapters (`callerProvider`, `callerTrainer`, `callerIntervals`).

## Interface Hierarchy

```mermaid
flowchart TD
    MP["MeanProvider\nMean(ctx, fit, inputs)"] --> TP["TrainingProvider\n+ Fit(ctx, req)\n+ SampleObserved(ctx, fit, inputs, seed)"]
    MP --> IP["IntervalProvider\n+ SampleObserved(ctx, fit, inputs, seed)\n+ ResidualScales(ctx, fit)"]

    C["Caller {ProjectID, UserID}"] --> Adapters["ForCaller / TrainingForCaller / IntervalsForCaller"]
    Adapters -->|"injects Caller + validates FitHandle"| Transports["MeanTransport / TrainingTransport / IntervalTransport"]
```
