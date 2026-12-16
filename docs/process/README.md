# `internal/process`

Mirrors:
* [spec.go](../../internal/process/spec.go) — Authoring schema (`DAGSpec`, `DAGStage`, `StageModel`, `PortRef`, `Transform`)
* [validate.go](../../internal/process/validate.go) — Structural wiring validation and topological dependency sorting
* [compile.go](../../internal/process/compile.go) — Catalog resolution, signature binding, normalization, and SHA-256 plan digest

## Core Concepts

* **Stages & Model Bindings (`DAGStage`, `StageModel`):** A stage declares named `inputs` and `outputs`. Each model binding inside `stage.models` maps provider argument/result names (left) to stage port names (right). Every declared stage input must be used by at least one model, and every declared stage output must be written by exactly one model result.
* **Opaque References in `Validate`:** Structural validation treats all model and operation references as opaque strings; exact signatures and versions are checked against the catalog during `Compile`.
* **Transforms (`Transform`):** Read declared stage outputs (`sources`) and fan out calculated results (`targets`) to one or more stage inputs. Keeping transforms as explicit graph nodes avoids $O(S \times T)$ edge expansion and ensures shared transforms run once per batch.
* **External Inputs (`ExternalInputs`):** Explicitly declare caller-supplied inputs and their target stage input ports. Every stage input must have **exactly one** producer (either an external input or a transform result).
* **Compilation (`Compile`):** Resolves model and operation references against a `CatalogSnapshot`, pins exact `Version` strings, preserves descriptor `Arguments`/`Results` column order, sorts map keys and target fan-outs canonically, and computes a SHA-256 `Digest` over the normalized JSON with `Digest` omitted.

## Validation and Compilation Pipeline

```mermaid
flowchart TD
    Spec["DAGSpec"] --> Wire["validateWiring()"]
    Wire -->|"checks stage IDs, ports, models,\nused stage inputs, exactly-one input producer,\nexact-one output writer"| Order["dependencyOrder(spec)"]
    Order -->|"sorted DFS on stage + transform nodes"| Cycle{"Cycle detected?"}
    Cycle -->|"yes"| ErrCycle["Error: dependency cycle A -> B -> A"]
    Cycle -->|"no"| Compile["Compile(spec, catalog)"]
    Compile --> Stages["compileStage(): check descriptor\nversion & exact argument/result match"]
    Compile --> Transforms["compileTransform(): check operation\nversion & exact source/target match"]
    Stages --> Norm["Normalize order + compute SHA-256 Digest"]
    Transforms --> Norm
    Norm --> Plan["CompiledPlan (formatVersion: v1)"]
```

## Key Invariants

* `VerifyDigest()` recomputes the SHA-256 digest after clearing `plan.Digest` and rejects tampered or malformed plans before execution.
* Reordering `stages`, `transforms`, or fan-out `targets` in `DAGSpec` produces an identical `CompiledPlan` and `Digest`.
* Updating any catalog `Version` or descriptor signature changes the `Digest`.
